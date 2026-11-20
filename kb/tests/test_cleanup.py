import asyncio
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import psycopg
import pytest
from knowledge.v1 import knowledge_pb2 as pb
from test_ingest import DONE, query, terminal, upload

from kb_service import cleanup
from kb_service.chunks import Chunk
from kb_service.jobs import Jobs

pytestmark = pytest.mark.asyncio


async def test_startup_cleanup_removes_staged_uploads(tmp_path):
    root = tmp_path / "storage"
    cleanup.clean_staged_uploads(root)
    root.mkdir()
    staged = root / ".upload-abandoned"
    stored = root / sha256(b"published").hexdigest()
    other = root / ".keep"
    for path in (staged, stored, other):
        path.touch()

    cleanup.clean_staged_uploads(root)

    assert set(root.iterdir()) == {stored, other}


def blob(settings, text):
    return settings.storage_dir / sha256(text.encode()).hexdigest()


async def age_delete(database_url, path):
    await query(
        database_url,
        "UPDATE kb.documents SET deleted_at = now() - interval '2 days' WHERE path = %s",
        (path,),
    )


async def age_versions(database_url):
    await query(
        database_url,
        """
        UPDATE kb.document_versions SET created_at = now() - interval '2 days',
            ready_at = CASE WHEN ready_at IS NOT NULL THEN now() - interval '2 days' END
        """,
    )


async def published(client, path, text):
    job = await terminal(client, await upload(client, path, text))
    assert job.state == DONE, job.error


async def test_deleted_document_retention_and_same_content_restore(
    client, start_workers, settings, database_url
):
    settings = replace(settings, cleanup_retention_seconds=86400)
    start_workers()
    path = "guide.md"
    uri = f"kb://{path}"
    await published(client, path, "older")
    await published(client, path, "current")
    await age_versions(database_url)

    await client("DeleteDocument", pb.DeleteDocumentRequest(path=path))
    await cleanup.clean_once(settings)
    assert await query(database_url, "SELECT COUNT(*) FROM kb.chunks") == [(2,)]
    assert blob(settings, "older").exists()
    assert blob(settings, "current").exists()

    await published(client, path, "current")
    read = await client("Read", pb.ReadRequest(uri=uri))
    assert [chunk.text for chunk in read.chunks] == ["current"]
    assert await query(
        database_url, "SELECT status FROM kb.document_versions WHERE seq = 3"
    ) == [("skipped",)]

    await client("DeleteDocument", pb.DeleteDocumentRequest(path=path))
    await age_delete(database_url, path)
    await age_versions(database_url)
    await cleanup.clean_once(settings)
    assert await query(database_url, "SELECT COUNT(*) FROM kb.chunks") == [(0,)]
    assert await query(database_url, "SELECT active_version_id FROM kb.documents") == [
        (None,)
    ]
    assert await query(
        database_url,
        "SELECT seq, status, blob_path FROM kb.document_versions ORDER BY seq",
    ) == [(1, "ready", ""), (2, "ready", ""), (3, "skipped", "")]
    assert await query(database_url, "SELECT COUNT(*) FROM kb.ingest_jobs") == [(3,)]
    assert not list(settings.storage_dir.iterdir())

    await published(client, path, "current")
    read = await client("Read", pb.ReadRequest(uri=uri))
    assert [chunk.text for chunk in read.chunks] == ["current"]
    assert await query(
        database_url, "SELECT status FROM kb.document_versions WHERE seq = 4"
    ) == [("ready",)]


async def test_old_version_waits_for_replacement_and_shared_blob_waits_for_last_reference(
    client, start_workers, settings, database_url, monkeypatch
):
    settings = replace(settings, cleanup_retention_seconds=86400)
    monkeypatch.setattr(cleanup, "BATCH_SIZE", 1)
    start_workers()
    await published(client, "first.md", "shared")
    await published(client, "second.md", "shared")
    await age_versions(database_url)
    await published(client, "first.md", "replacement")

    await cleanup.clean_once(settings)
    assert await query(database_url, "SELECT COUNT(*) FROM kb.chunks") == [(3,)]

    await age_versions(database_url)
    await cleanup.clean_once(settings)
    assert await query(database_url, "SELECT text FROM kb.chunks ORDER BY text") == [
        ("replacement",),
        ("shared",),
    ]
    assert blob(settings, "shared").is_file()

    await client("DeleteDocument", pb.DeleteDocumentRequest(path="second.md"))
    await age_delete(database_url, "second.md")
    await cleanup.clean_once(settings)
    assert not blob(settings, "shared").exists()
    assert blob(settings, "replacement").is_file()
    assert await query(database_url, "SELECT text FROM kb.chunks") == [("replacement",)]


async def test_cleanup_skips_pending_retry_and_running_jobs(
    client, settings, database_url
):
    settings = replace(settings, cleanup_retention_seconds=86400)
    path = "guide.md"
    jobs = Jobs(database_url)
    vector = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
    await upload(client, path, "old")
    first = await jobs.claim()
    await jobs.publish(first, [Chunk(0, "", "old", None, None)], [vector], "test")
    new_id = await upload(client, path, "new")
    running = await jobs.claim()
    assert running.id == new_id
    await jobs.fail(running, "retry", retryable=True)
    await client("DeleteDocument", pb.DeleteDocumentRequest(path=path))
    await age_delete(database_url, path)
    await age_versions(database_url)
    await cleanup.clean_once(settings)
    assert await query(database_url, "SELECT COUNT(*) FROM kb.chunks") == [(0,)]
    assert blob(settings, "new").is_file()
    assert not blob(settings, "old").exists()

    await query(database_url, "UPDATE kb.ingest_jobs SET next_run_at = now()")
    running = await jobs.claim()
    assert running.id == new_id
    await cleanup.clean_once(settings)
    assert blob(settings, "new").is_file()


async def test_cleanup_skips_document_while_publish_holds_lock(
    client, settings, database_url
):
    settings = replace(settings, cleanup_retention_seconds=86400)
    path = "race.md"
    older = await upload(client, path, "older")
    previous = await upload(client, path, "previous")
    jobs = Jobs(database_url)
    vector = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
    for job_id, content in [(older, "older"), (previous, "previous")]:
        job = await jobs.claim()
        assert job.id == job_id
        await jobs.publish(job, [Chunk(0, "", content, None, None)], [vector], "test")
    await age_versions(database_url)
    next_id = await upload(client, path, "new")
    running = await jobs.claim()
    assert running.id == next_id

    # Pause the real publisher after it locks the document and starts writing chunks.
    await query(
        database_url,
        """
        CREATE FUNCTION kb.pause_test_publish() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(37821);
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER pause_test_publish BEFORE INSERT ON kb.chunks
        FOR EACH ROW EXECUTE FUNCTION kb.pause_test_publish()
        """,
    )
    try:
        async with await psycopg.AsyncConnection.connect(database_url) as blocker:
            await blocker.execute("SELECT pg_advisory_xact_lock(37821)")
            publish = asyncio.create_task(
                jobs.publish(
                    running, [Chunk(0, "", "new", None, None)], [vector], "test"
                )
            )
            try:
                async with asyncio.timeout(4):
                    while not await query(
                        database_url,
                        "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                    ):
                        await asyncio.sleep(0.02)
                    await cleanup.clean_once(settings)
                assert blob(settings, "new").is_file()
                assert await query(
                    database_url, "SELECT text FROM kb.chunks ORDER BY text"
                ) == [("older",), ("previous",)]
            finally:
                await blocker.rollback()
                await publish
        await cleanup.clean_once(settings)
        read = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
        assert [chunk.text for chunk in read.chunks] == ["new"]
        assert blob(settings, "new").is_file()
    finally:
        await query(
            database_url,
            "DROP TRIGGER pause_test_publish ON kb.chunks; DROP FUNCTION kb.pause_test_publish()",
        )


async def test_cleanup_during_same_digest_upload(settings, database_url, client):
    content = "orphan"
    original = blob(settings, content)
    original.write_text(content)
    # Upload installs the final file before it waits for this document row.
    await upload(client, "existing.md", "other")
    async with await psycopg.AsyncConnection.connect(database_url) as blocker:
        await blocker.execute("SELECT id FROM kb.documents FOR UPDATE")
        uploading = asyncio.create_task(upload(client, "existing.md", content))
        try:
            async with asyncio.timeout(4):
                while not await query(
                    database_url,
                    """
                    SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock'
                      AND query LIKE '%%INSERT INTO kb.documents%%'
                    """,
                ):
                    await asyncio.sleep(0.02)
                await cleanup.clean_once(settings)
            assert original.read_text() == content
        finally:
            await blocker.rollback()
            await uploading
    await cleanup.clean_once(settings)
    assert original.read_text() == content


async def test_cleanup_retries_unlink_failure(settings, monkeypatch, caplog):
    orphan = blob(settings, "orphan")
    orphan.touch()
    unlink = Path.unlink

    def fail_once(path, **kwargs):
        if path == orphan:
            monkeypatch.setattr(Path, "unlink", unlink)
            raise PermissionError("temporary failure")
        return unlink(path, **kwargs)

    monkeypatch.setattr(Path, "unlink", fail_once)
    await cleanup.clean_once(settings)
    assert orphan.exists()
    assert "could not remove blob" in caplog.text
    await cleanup.clean_once(settings)
    assert not orphan.exists()

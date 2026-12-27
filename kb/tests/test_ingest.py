import asyncio
import hashlib
import os
import sys
import time
from contextlib import asynccontextmanager
from dataclasses import replace
from threading import Event

import grpc
import psycopg
import pytest
from knowledge.v1 import knowledge_pb2 as pb

from kb_service import blobs, parsers, worker
from kb_service.chunks import Chunk
from kb_service.jobs import Jobs

DONE = pb.JOB_STATE_DONE
FAILED = pb.JOB_STATE_FAILED


async def upload(
    client,
    path,
    content,
    *,
    parent="parent-upload",
    tags=(),
    consumer=None,
    content_type=None,
):
    data = content.encode() if isinstance(content, str) else content
    metadata = pb.CreateDocumentMetadata(
        path=path,
        tags=tags,
        parent_request_id=parent,
        consumer_id=consumer,
        content_type=content_type,
    )
    response = await client(
        "CreateDocument",
        iter(
            (
                pb.CreateDocumentRequest(metadata=metadata),
                pb.CreateDocumentRequest(data=data[: len(data) // 2]),
                pb.CreateDocumentRequest(data=data[len(data) // 2 :]),
            )
        ),
    )
    return response.job_id


async def job_status(client, job_id):
    return await client("GetJob", pb.GetJobRequest(job_id=job_id))


async def terminal(client, job_id):
    async with asyncio.timeout(10):
        while True:
            job = await job_status(client, job_id)
            if job.state in (DONE, FAILED):
                return job
            await asyncio.sleep(0.03)


async def query(database_url, sql, args=()):
    async with await psycopg.AsyncConnection.connect(database_url) as db:
        cursor = await db.execute(sql, args)
        if cursor.description:
            return await cursor.fetchall()


async def version(database_url, job_id):
    (row,) = await query(
        database_url,
        """
        SELECT v.status, j.tries, v.embedding_model, v.blob_path, v.created_by
        FROM kb.ingest_jobs AS j
        JOIN kb.document_versions AS v ON v.id = j.version_id WHERE j.id = %s
        """,
        (job_id,),
    )
    return row


async def list_path(client, path="notes"):
    return await client("List", pb.ListRequest(prefix=path))


async def test_upload_read_and_list(client, start_workers, gateway, settings):
    start_workers()
    text = "# Redis\n\n缓存 runbook\n\n## 告警\n\n检查使用量\n\n# Postgres\n\n检查锁\n"
    job_id = await upload(
        client, "notes/guide.md", text, tags=["db"], consumer="writer"
    )
    job = await terminal(client, job_id)
    assert job.state == DONE, job.error
    assert job.version_seq == 1
    digest = hashlib.sha256(text.encode()).hexdigest()
    # Multi-tenant delegation binds created_by to the verified token subject ("me"),
    # ignoring the caller-supplied metadata.consumer_id ("writer").
    assert await version(settings.database_url, job_id) == (
        "ready",
        1,
        "BAAI/bge-m3",
        digest,
        "me",
    )
    assert (settings.storage_dir / digest).read_text() == text
    assert list(settings.storage_dir.iterdir()) == [settings.storage_dir / digest]

    uri = "kb://notes/guide.md"
    retrieved = []
    headings = []
    offset = 0
    while True:
        page = await client(
            "Read", pb.ReadRequest(uri=uri, from_chunk=offset, max_chars=10)
        )
        assert len(page.chunks) == 1
        chunk = page.chunks[0]
        retrieved.append(chunk.text)
        headings.append(chunk.heading_path)
        assert chunk.uri == uri
        assert not chunk.HasField("page_start")
        assert not chunk.HasField("page_end")
        if not page.HasField("next_chunk"):
            break
        assert page.next_chunk == offset + 1
        offset = page.next_chunk
    assert "".join(retrieved) == text
    assert headings == ["Redis", "Redis > 告警", "Postgres"]

    assert (await list_path(client, "")).directories == ["notes/"]
    (document,) = (await list_path(client, "notes/")).documents
    assert document.path == "notes/guide.md"
    assert document.tags == ["db"]
    assert document.chunk_count == 3
    assert document.active_version_status == "ready"
    assert document.active_version_seq == document.latest_version_seq == 1
    assert document.latest_job_state == DONE

    ((path, headers, body),) = gateway.requests
    assert path == "/v1/embeddings"
    assert headers["Authorization"] == f"Bearer {settings.service_token}"
    assert headers["X-Parent-Request-Id"] == "parent-upload"
    assert body == {
        "model": "embed-default",
        "input": [
            f"guide\n{heading}\n{chunk}" for heading, chunk in zip(headings, retrieved)
        ],
    }


async def test_same_bytes_with_another_parser_are_reprocessed(
    client, start_workers, gateway, database_url
):
    start_workers()
    path = "notes/page"
    source = "<h1>Title</h1><p>body</p>"
    first = await upload(client, path, source, content_type="text/plain")
    assert (await terminal(client, first)).state == DONE
    second = await upload(client, path, source, content_type="text/html")
    assert (await terminal(client, second)).state == DONE
    assert (await version(database_url, second))[0] == "ready"
    chunk = (await client("Read", pb.ReadRequest(uri=f"kb://{path}"))).chunks[0]
    assert chunk.heading_path == "Title"
    assert "<h1>" not in chunk.text


async def test_duplicate_tags_delete_and_restore(
    client, start_workers, gateway, database_url
):
    start_workers()
    path = "notes/nested/guide.txt"
    uri = "kb://" + path
    text = "缓存排障"
    first = await upload(client, path, text)
    assert (await terminal(client, first)).state == DONE
    (first_id,) = await query(database_url, "SELECT id FROM kb.documents")
    await client("UpdateTags", pb.UpdateTagsRequest(path=path, tags=["new", "db"]))
    assert (await list_path(client)).directories == ["notes/nested/"]
    (doc,) = (
        await client("List", pb.ListRequest(prefix="notes/nested", tags=["db"]))
    ).documents
    assert doc.tags == ["new", "db"]
    await client("UpdateTags", pb.UpdateTagsRequest(path=path))
    assert not (
        await client("List", pb.ListRequest(prefix="notes", tags=["db"]))
    ).directories

    await client("DeleteDocument", pb.DeleteDocumentRequest(path=path))
    assert not (await list_path(client)).directories
    with pytest.raises(grpc.aio.AioRpcError) as missing:
        await client("Read", pb.ReadRequest(uri=uri))
    assert missing.value.code() == grpc.StatusCode.NOT_FOUND

    repeated = await upload(client, path, text, parent="restore")
    status = await terminal(client, repeated)
    assert status.state == DONE
    assert status.version_seq == 2
    assert (await version(database_url, repeated))[:3] == ("skipped", 1, "")
    assert len(gateway.requests) == 1
    assert await query(database_url, "SELECT id FROM kb.documents") == [first_id]
    (doc,) = (await list_path(client, "notes/nested")).documents
    assert doc.active_version_seq == 1
    assert doc.latest_version_seq == 2
    assert doc.latest_job_state == DONE
    assert (await client("Read", pb.ReadRequest(uri=uri))).chunks[0].text == text

    changed = await upload(client, path, "恢复后更新", parent="update")
    assert (await terminal(client, changed)).state == DONE
    (doc,) = (await list_path(client, "notes/nested")).documents
    assert doc.active_version_seq == doc.latest_version_seq == 3
    assert len(gateway.requests) == 2
    assert gateway.requests[1][1]["X-Parent-Request-Id"] == "update"


async def test_changed_embedding_model_rebuilds_index(client, gateway, settings):
    async def stop(task):
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    def changed_model(body):
        status, headers, payload = gateway.success(body)
        payload["model"] = "BAAI/bge-m3-v2"
        return status, headers, payload

    path = "notes/model.md"
    first_workers = asyncio.create_task(worker.run_workers(settings))
    try:
        first = await upload(client, path, "same content", parent="first")
        assert (await terminal(client, first)).state == DONE
    finally:
        await stop(first_workers)
    assert len(gateway.requests) == 1
    assert (await version(settings.database_url, first))[:3] == (
        "ready",
        1,
        "BAAI/bge-m3",
    )

    gateway.respond = changed_model
    switched_settings = replace(settings, embedding_model="BAAI/bge-m3-v2")
    second_workers = asyncio.create_task(worker.run_workers(switched_settings))
    try:
        second = await upload(client, path, "same content", parent="second")
        assert (await terminal(client, second)).state == DONE
    finally:
        await stop(second_workers)

    assert (await version(settings.database_url, second))[:3] == (
        "ready",
        1,
        "BAAI/bge-m3-v2",
    )
    (document,) = (await list_path(client)).documents
    assert document.active_version_seq == document.latest_version_seq == 2
    assert len(gateway.requests) == 2
    page = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
    assert page.chunks[0].text == "same content"

    # Configured model matches the active index: skip_duplicate skips before embedding.
    third_workers = asyncio.create_task(worker.run_workers(switched_settings))
    try:
        third = await upload(client, path, "same content", parent="third")
        assert (await terminal(client, third)).state == DONE
    finally:
        await stop(third_workers)
    assert (await version(settings.database_url, third))[:2] == ("skipped", 1)
    (document,) = (await list_path(client)).documents
    assert document.active_version_seq == 2
    assert document.latest_version_seq == 3
    assert len(gateway.requests) == 2

    # Unconfigured cold start (KB_EMBEDDING_MODEL="") still rebuilds after a
    # gateway model switch because duplicate detection is deferred to publish.
    gateway.respond = gateway.success
    unconfigured_settings = replace(settings, embedding_model="")
    cold_workers = asyncio.create_task(worker.run_workers(unconfigured_settings))
    unc_path = "notes/unconfigured-model.md"
    try:
        cold_first = await upload(
            client, unc_path, "cold same content", parent="cold-1"
        )
        assert (await terminal(client, cold_first)).state == DONE
    finally:
        await stop(cold_workers)
    assert len(gateway.requests) == 3

    gateway.respond = changed_model
    switch_workers = asyncio.create_task(worker.run_workers(unconfigured_settings))
    try:
        cold_second = await upload(
            client, unc_path, "cold same content", parent="cold-2"
        )
        assert (await terminal(client, cold_second)).state == DONE
    finally:
        await stop(switch_workers)
    assert (await version(settings.database_url, cold_second))[:3] == (
        "ready",
        1,
        "BAAI/bge-m3-v2",
    )
    assert len(gateway.requests) == 4
    (doc,) = (
        await client("List", pb.ListRequest(prefix="notes/unconfigured-model"))
    ).documents
    assert doc.active_version_seq == doc.latest_version_seq == 2
    cold_page = await client("Read", pb.ReadRequest(uri=f"kb://{unc_path}"))
    assert cold_page.chunks[0].text == "cold same content"


async def test_failed_embedding_preserves_active_version(
    client, start_workers, gateway, settings
):
    start_workers()
    path = "notes/guide.md"
    first = await upload(client, path, "old content", parent="old")
    assert (await terminal(client, first)).state == DONE
    gateway.respond = lambda _body: (503, {}, {})
    second = await upload(client, path, "new content", parent="new")
    job = await terminal(client, second)
    assert job.state == FAILED
    assert job.error == "embedding HTTP 503"
    assert (await version(settings.database_url, second))[:2] == ("failed", 3)
    (doc,) = (await list_path(client)).documents
    assert doc.active_version_seq == 1
    assert doc.latest_version_seq == 2
    assert doc.latest_job_state == FAILED
    page = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
    assert page.chunks[0].text == "old content"
    assert [h["X-Parent-Request-Id"] for _, h, _ in gateway.requests] == [
        "old",
        "new",
        "new",
        "new",
    ]
    assert all(
        h["Authorization"] == f"Bearer {settings.service_token}"
        for _, h, _ in gateway.requests
    )


@pytest.mark.parametrize(
    ("limit", "content", "expected_error"),
    [
        pytest.param(
            "output", "新" * 400, "parser output exceeds byte limit", id="output"
        ),
        pytest.param(
            "memory",
            "one\n\n" * 120_000,
            "parser memory limit exceeded",
            id="memory",
            marks=pytest.mark.skipif(
                sys.platform != "linux", reason="requires Linux RLIMIT_AS"
            ),
        ),
    ],
)
async def test_parser_limit_preserves_active_version(
    client,
    start_workers,
    gateway,
    database_url,
    monkeypatch,
    limit,
    content,
    expected_error,
):
    start_workers()
    path = "notes/guide.md"
    first = await upload(client, path, "old content")
    assert (await terminal(client, first)).state == DONE

    if limit == "memory":
        monkeypatch.setenv("KB_PARSER_MEMORY_MIB", "64")
    else:
        monkeypatch.setattr(parsers, "PARSER_OUTPUT_LIMIT", 1024)

    second = await upload(client, path, content)
    job = await terminal(client, second)
    assert job.state == FAILED
    assert job.error == expected_error
    assert (await version(database_url, second))[:2] == ("failed", 1)
    assert len(gateway.requests) == 1
    (doc,) = (await list_path(client)).documents
    assert doc.active_version_seq == 1
    page = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
    assert page.chunks[0].text == "old content"


async def test_429_retries_and_wrong_vector_dimension(
    client, start_workers, gateway, database_url
):
    call_times = []

    def respond(body):
        call_times.append(time.monotonic())
        if len(call_times) == 1:
            return 429, {"Retry-After": "1"}, {}
        return gateway.success(body, dimensions=8)

    gateway.respond = respond
    start_workers()
    job_id = await upload(client, "guide.md", "rate limited")
    job = await terminal(client, job_id)
    assert job.state == FAILED
    assert job.error == "embedding dimension mismatch: expected 1024, got 8"
    assert len(call_times) == 2
    assert call_times[1] - call_times[0] >= 1
    assert (await version(database_url, job_id))[:2] == ("failed", 1)
    assert await query(database_url, "SELECT COUNT(*) FROM kb.chunks") == [(0,)]


async def test_429_exhaustion_schedules_three_attempts(
    client, start_workers, gateway, database_url
):
    gateway.respond = lambda _body: (429, {"Retry-After": "0"}, {})
    start_workers()
    job_id = await upload(client, "guide.md", "rate limited")
    job = await terminal(client, job_id)
    assert job.state == FAILED
    assert job.error == "embedding HTTP 429"
    assert len(gateway.requests) == 9
    assert (await version(database_url, job_id))[:2] == ("failed", 3)


async def test_expired_lease_reclaimed_and_old_attempt_fenced(
    client, start_workers, gateway, database_url
):
    job_id = await upload(client, "guide.md", "recover")
    jobs = Jobs(database_url)
    expired = await jobs.claim()
    assert expired.id == job_id
    assert await jobs.renew(expired)
    [(lease_seconds,)] = await query(
        database_url,
        "SELECT EXTRACT(EPOCH FROM lease_until - now()) FROM kb.ingest_jobs WHERE id = %s",
        (job_id,),
    )
    assert 110 < lease_seconds <= 120
    await query(
        database_url,
        "UPDATE kb.ingest_jobs SET lease_until = now() - interval '1s' WHERE id = %s",
        (job_id,),
    )

    @asynccontextmanager
    async def pause_embedding():
        release = Event()

        def respond(body):
            release.wait(8)
            return gateway.success(body)

        gateway.respond = respond
        try:
            yield
        finally:
            release.set()

    async with pause_embedding():
        start_workers()
        async with asyncio.timeout(5):
            while not gateway.requests:
                await asyncio.sleep(0.02)
        assert (await job_status(client, job_id)).state == pb.JOB_STATE_RUNNING
        assert not await jobs.renew(expired)
        await jobs.fail(expired, "stale failure", retryable=False)
        await jobs.publish(
            expired, [Chunk(0, "", "stale", None, None)], ["[1]"], "stale"
        )
        assert await query(database_url, "SELECT COUNT(*) FROM kb.chunks") == [(0,)]
    assert (await terminal(client, job_id)).state == DONE
    assert (await version(database_url, job_id))[:2] == ("ready", 2)


async def test_worker_renews_a_running_lease(
    client, start_workers, gateway, database_url, monkeypatch
):
    monkeypatch.setattr(worker, "RENEW_INTERVAL", 0.1)
    release = Event()

    def respond(body):
        release.wait(8)
        return gateway.success(body)

    gateway.respond = respond
    job_id = await upload(client, "guide.md", "waiting for gateway")
    start_workers()
    try:
        async with asyncio.timeout(5):
            while not gateway.requests:
                await asyncio.sleep(0.03)
            lease_query = "SELECT lease_until FROM kb.ingest_jobs"
            [(initial,)] = await query(database_url, lease_query)
            while True:
                [(current,)] = await query(database_url, lease_query)
                if current > initial:
                    break
                await asyncio.sleep(0.03)
        assert (await job_status(client, job_id)).state == pb.JOB_STATE_RUNNING
    finally:
        release.set()
    assert (await terminal(client, job_id)).state == DONE


async def test_parser_timeout_kills_subprocess(
    client, start_workers, gateway, database_url, tmp_path, monkeypatch
):
    pid_file = tmp_path / "parser.pid"
    script = (
        "import os, time; from pathlib import Path; "
        f"Path({str(pid_file)!r}).write_text(str(os.getpid())); time.sleep(60)"
    )
    monkeypatch.setattr(
        parsers, "parser_command", lambda *_: (sys.executable, "-c", script)
    )
    monkeypatch.setattr(parsers, "PARSE_TIMEOUT", 1)
    start_workers()

    job_id = await upload(client, "guide.md", "blocked parser")
    job = await terminal(client, job_id)
    assert job.state == FAILED
    assert job.error == "parser timed out"
    assert not gateway.requests
    assert (await version(database_url, job_id))[:2] == ("failed", 1)
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_file.read_text()), 0)


async def test_concurrent_uploads_allocate_unique_sequences(client, database_url):
    job_ids = await asyncio.gather(
        *(upload(client, "notes/same.md", f"content {number}") for number in range(10))
    )
    jobs = await asyncio.gather(*(job_status(client, job_id) for job_id in job_ids))
    assert sorted(job.version_seq for job in jobs) == list(range(1, 11))
    assert len(set(job_ids)) == 10
    assert await query(database_url, "SELECT COUNT(*) FROM kb.documents") == [(1,)]
    (doc,) = (await list_path(client)).documents
    assert not doc.HasField("active_version_seq")
    assert doc.latest_version_seq == 10
    assert doc.latest_job_state == pb.JOB_STATE_PENDING


async def test_read_continues_only_in_the_requested_version(
    client, start_workers, gateway
):
    start_workers()
    path = "notes/versioned.md"
    assert (
        await terminal(client, await upload(client, path, "# A\n\nfirst"))
    ).state == DONE
    first = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
    assert first.version_seq == 1
    assert (
        await terminal(client, await upload(client, path, "# B\n\nsecond"))
    ).state == DONE

    with pytest.raises(grpc.aio.AioRpcError) as changed:
        await client("Read", pb.ReadRequest(uri=f"kb://{path}", version_seq=1))
    assert changed.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    current = await client("Read", pb.ReadRequest(uri=f"kb://{path}", version_seq=2))
    assert current.version_seq == 2
    assert "second" in current.chunks[-1].text


async def test_late_older_version_cannot_replace_newer(
    client, start_workers, gateway, database_url
):
    release = Event()

    def respond(body):
        if "slow" in body["input"][0]:
            release.wait(8)
        return gateway.success(body)

    gateway.respond = respond
    start_workers()
    path = "notes/guide.md"
    old = await upload(client, path, "slow", parent="old")
    try:
        async with asyncio.timeout(5):
            while not gateway.requests:
                await asyncio.sleep(0.02)
        new = await upload(client, path, "fast", parent="new")
        new_job = await terminal(client, new)
        assert new_job.state == DONE
        assert new_job.version_seq == 2
        assert (await job_status(client, old)).state == pb.JOB_STATE_RUNNING
    finally:
        release.set()

    assert (await terminal(client, old)).state == DONE
    assert (await version(database_url, old))[0] == "ready"
    (document,) = (await list_path(client)).documents
    assert document.active_version_seq == 2
    assert (await client("Read", pb.ReadRequest(uri=f"kb://{path}"))).chunks[
        0
    ].text == "fast"


async def test_skipped_duplicate_fences_older_running_version(
    client, start_workers, gateway, database_url
):
    release = Event()

    def respond(body):
        if "slow" in body["input"][0]:
            release.wait(8)
        return gateway.success(body)

    gateway.respond = respond
    start_workers()
    path = "notes/guide.md"
    assert (await terminal(client, await upload(client, path, "alpha"))).state == DONE
    middle = await upload(client, path, "slow", parent="middle")
    try:
        async with asyncio.timeout(5):
            while not any(
                "slow" in body["input"][0] for _, _, body in gateway.requests
            ):
                await asyncio.sleep(0.02)
        latest = await upload(client, path, "alpha", parent="latest")
        assert (await terminal(client, latest)).state == DONE
        assert (await version(database_url, latest))[0] == "skipped"
    finally:
        release.set()

    assert (await terminal(client, middle)).state == DONE
    assert (await version(database_url, middle))[0] == "ready"
    (document,) = (await list_path(client)).documents
    assert document.active_version_seq == 1
    assert (await client("Read", pb.ReadRequest(uri=f"kb://{path}"))).chunks[
        0
    ].text == "alpha"


async def test_upload_size_limit_cleans_temporary_file(client, settings, monkeypatch):
    monkeypatch.setattr(blobs, "MAX_UPLOAD_BYTES", 10)
    with pytest.raises(grpc.aio.AioRpcError) as invalid:
        await upload(client, "guide.md", "more than ten bytes")
    assert invalid.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert not list(settings.storage_dir.iterdir())
    assert await query(
        settings.database_url, "SELECT COUNT(*) FROM kb.ingest_jobs"
    ) == [(0,)]


async def test_embedding_batches_have_at_most_64_chunks(client, start_workers, gateway):
    text = "".join(f"# Section {i}\n\nContent {i}\n\n" for i in range(66))
    start_workers()
    job_id = await upload(client, "guide.md", text, parent="multi")
    job = await terminal(client, job_id)
    assert job.state == DONE, job.error
    assert [len(body["input"]) for _, _, body in gateway.requests] == [64, 2]
    assert all(h["X-Parent-Request-Id"] == "multi" for _, h, _ in gateway.requests)


async def test_parser_abnormal_exit(client, start_workers, gateway, monkeypatch):
    monkeypatch.setattr(
        parsers,
        "parser_command",
        lambda *_: (sys.executable, "-c", "raise SystemExit(7)"),
    )
    start_workers()
    job_id = await upload(client, "guide.md", "parser crashes")
    job = await terminal(client, job_id)
    assert job.state == FAILED
    assert job.error == "parser exited with status 7"
    assert not gateway.requests


async def test_pdf_ingest_exposes_pages_and_scan_count(client, start_workers, make_pdf):
    start_workers()
    path = "notes/guide.pdf"
    job_id = await upload(client, path, make_pdf())
    job = await terminal(client, job_id)
    assert job.state == DONE, job.error
    assert job.scanned_page_count == 1
    (doc,) = (await list_path(client)).documents
    assert doc.active_scanned_page_count == 1
    page = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
    assert [(c.heading_path, c.page_start, c.page_end) for c in page.chunks] == [
        ("Runbook", 1, 1),
        ("Runbook > Cache", 1, 1),
        ("Runbook > Recovery", 3, 3),
    ]

    job_id = await upload(client, path, make_pdf(with_scan=False))
    job = await terminal(client, job_id)
    assert job.state == DONE, job.error
    assert job.HasField("scanned_page_count")
    assert job.scanned_page_count == 0


async def test_all_scan_pdf_fails_with_persisted_scan_count(
    client, start_workers, gateway, make_pdf
):
    start_workers()
    job_id = await upload(
        client, "scan", make_pdf(with_text=False), content_type="application/pdf"
    )
    job = await terminal(client, job_id)
    assert job.state == FAILED
    assert job.error == "扫描件需要 OCR，当前不支持"
    assert job.scanned_page_count == 1
    assert not gateway.requests


async def test_corrupt_pdf_update_preserves_active_version(
    client, start_workers, gateway, database_url, make_pdf
):
    start_workers()
    path = "notes/guide.pdf"
    pdf = make_pdf()
    old_id = await upload(client, path, pdf)
    old_job = await terminal(client, old_id)
    assert old_job.state == DONE, old_job.error
    request = pb.ReadRequest(uri=f"kb://{path}")
    old_content = await client("Read", request)

    new_id = await upload(client, path, pdf[:40])
    new_job = await terminal(client, new_id)
    assert new_job.state == FAILED
    assert new_job.error == "invalid PDF"
    assert not new_job.HasField("scanned_page_count")
    assert (await version(database_url, new_id))[:2] == ("failed", 1)
    (doc,) = (await list_path(client)).documents
    assert doc.active_version_seq == 1
    assert doc.latest_version_seq == 2
    assert doc.latest_job_state == FAILED
    assert await client("Read", request) == old_content
    assert len(gateway.requests) == 1


async def test_expired_worker_and_older_job_finishing_late_preserve_fence(
    client, database_url
):
    jobs = Jobs(database_url)
    path = "notes/fence.md"
    first_id = await upload(client, path, "version one content")
    second_id = await upload(client, path, "version two content")

    first = await jobs.claim()
    second = await jobs.claim()
    assert first is not None and second is not None
    assert first.id == first_id and second.id == second_id
    assert second.seq > first.seq

    vec = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
    # Publish the newer job (seq=2) first.
    await jobs.publish(
        second, [Chunk(0, "", "version two content", None, None)], [vec], "test"
    )
    # Now the older job (seq=1) finishes late: its version becomes ready/done,
    # but it MUST NOT roll back active_version_id or published_seq.
    await jobs.publish(
        first, [Chunk(0, "", "version one content", None, None)], [vec], "test"
    )
    assert (await job_status(client, first_id)).state == DONE
    assert (await version(database_url, first_id))[:2] == ("ready", 1)
    (doc,) = (await list_path(client)).documents
    assert doc.active_version_seq == 2

    # Upload a third version, claim it, expire its lease, and verify an expired
    # worker cannot publish, skip_duplicate, or fail the job.
    third_id = await upload(client, path, "version three content")
    third = await jobs.claim()
    assert third is not None and third.id == third_id
    await query(
        database_url,
        "UPDATE kb.ingest_jobs SET lease_until = now() - interval '5 seconds' WHERE id = %s",
        (third_id,),
    )
    assert not await jobs.renew(third)
    await jobs.publish(third, [Chunk(0, "", "stale write", None, None)], [vec], "stale")
    await jobs.fail(third, "stale error", retryable=False)
    assert await jobs.skip_duplicate(third) is True
    # The job and version stay in running/indexing awaiting reclaim, not mutated by expired worker.
    assert (await job_status(client, third_id)).state == pb.JOB_STATE_RUNNING
    assert (await version(database_url, third_id))[:2] == ("indexing", 1)
    (doc,) = (await list_path(client)).documents
    assert doc.active_version_seq == 2

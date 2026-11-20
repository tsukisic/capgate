import asyncio
import hashlib

import grpc
import psycopg
import pytest
from conftest import TOKEN, migrate
from knowledge.v1 import knowledge_pb2 as pb
from psycopg.conninfo import make_conninfo
from test_retrieval import MODEL, VECTOR, search_request, seed_document

from kb_service import overlaps
from kb_service.cleanup import run_cleanup
from kb_service.config import Settings

HEADINGS = "# X\n# X\n"
CROSSING = "乙" + "丙" * 50 + "丁"
SHARED = "甲" * 449 + CROSSING + "\n"


async def publish_legacy(db, storage_dir, path, body, chunks, heading):
    document = await seed_document(db, path)
    version = f"{document}:1"
    content = body.encode()
    digest = hashlib.sha256(content)
    name = digest.hexdigest()
    (storage_dir / name).write_bytes(content)
    await db.execute(
        """
        INSERT INTO kb.document_versions
            (id, document_id, seq, content_sha256, blob_path, embedding_model,
             status, created_by, source_type)
        VALUES (%s, %s, 1, %s, %s, %s, 'ready', 'me', 'markdown')
        """,
        (version, document, digest.digest(), name, MODEL),
    )
    # The 0.4 worker always omits overlap_chars.
    await db.cursor().executemany(
        """
        INSERT INTO kb.chunks (version_id, ord, heading_path, text, embedding)
        VALUES (%s, %s, %s, %s, %s::vector)
        """,
        [(version, i, heading, text, VECTOR) for i, text in enumerate(chunks)],
    )
    await db.execute(
        "UPDATE kb.documents SET active_version_id = %s WHERE id = %s",
        (version, document),
    )
    return version


@pytest.fixture
async def settings(database_url, tmp_path, gateway, request):
    async with await psycopg.AsyncConnection.connect(
        database_url, autocommit=True
    ) as db:
        await db.execute("CREATE DATABASE legacy_overlaps")
    url = make_conninfo(database_url, dbname="legacy_overlaps")
    try:
        migrate(url, "up-to", "3")
        if request.param == "after-rollback":
            migrate(url, "up")
        async with await psycopg.AsyncConnection.connect(url) as db:
            await publish_legacy(
                db, tmp_path, "headings.md", HEADINGS, ["# X\n", "# X\n"], "X"
            )
            await publish_legacy(
                db, tmp_path, "shared.md", SHARED, [SHARED[:500], SHARED[450:]], ""
            )
        if request.param == "upgrade":
            migrate(url, "up")
        yield Settings(url, TOKEN, tmp_path, gateway.url, "127.0.0.1:0")
    finally:
        async with await psycopg.AsyncConnection.connect(
            database_url, autocommit=True
        ) as db:
            await db.execute("DROP DATABASE legacy_overlaps")


async def stored_overlaps(settings, path):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        cursor = await db.execute(
            "SELECT overlap_chars FROM kb.chunks WHERE version_id = %s ORDER BY ord",
            (f"default:{path}:1",),
        )
        return [offset async for (offset,) in cursor]


@pytest.mark.parametrize("settings", ["upgrade", "after-rollback"], indirect=True)
async def test_search_and_grep_restore_verified_legacy_overlaps(client, settings):
    async def grep(path, pattern, *, regex=False):
        response = await client(
            "Grep", pb.GrepRequest(scope=path, pattern=pattern, regex=regex)
        )
        return [(m.line, m.hit_chunk) for m in response.matches]

    for method, query in (
        ("Search", search_request("X", scope="headings.md")),
        ("Grep", pb.GrepRequest(scope="headings.md", pattern="# X")),
    ):
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await client(method, query)
        assert error.value.code() == grpc.StatusCode.UNAVAILABLE

    maintenance = asyncio.create_task(run_cleanup(settings))
    try:
        async with asyncio.timeout(5):
            while await stored_overlaps(settings, "shared.md") != [0, 50]:
                await asyncio.sleep(0.01)
    finally:
        maintenance.cancel()
        with pytest.raises(asyncio.CancelledError):
            await maintenance
    assert await stored_overlaps(settings, "headings.md") == [0, 0]
    for path, query, expected in (
        ("headings.md", "X", HEADINGS),
        ("shared.md", "乙", SHARED),
    ):
        (hit,) = (await client("Search", search_request(query, scope=path))).results
        assert hit.chunk.text == expected
        assert (hit.chunk_start, hit.chunk_end) == (0, 1)
    assert await grep("headings.md", "# x") == [("# X", 0), ("# X", 1)]
    assert await grep("headings.md", "^# X$", regex=True) == [("# X", 0), ("# X", 1)]
    assert await grep("shared.md", CROSSING) == [(SHARED.rstrip("\n"), 0)]
    assert await grep("shared.md", "^甲.*丁$", regex=True) == [(SHARED.rstrip("\n"), 0)]


@pytest.mark.parametrize("settings", ["upgrade"], indirect=True)
async def test_overlap_recovery_rejects_entire_mismatch_and_serializes_retry(
    settings, monkeypatch, caplog
):
    version = "default:headings.md:1"
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        await db.execute(
            "UPDATE kb.chunks SET text = '# Y' WHERE version_id = %s AND ord = 1",
            (version,),
        )
    await overlaps.recover_legacy_overlaps(settings)
    assert "reparsed chunks differ from stored chunks" in caplog.text
    assert await stored_overlaps(settings, "headings.md") == [None, None]
    assert await stored_overlaps(settings, "shared.md") == [0, 50]

    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        await db.execute(
            "UPDATE kb.chunks SET text = %s WHERE version_id = %s AND ord = 1",
            ("# X\n", version),
        )

    parse = overlaps.parse_document
    recover = overlaps.recover_version
    second_recovery = asyncio.Event()
    started = parsed = 0

    async def observe_recovery(*args):
        nonlocal started
        started += 1
        if started == 2:
            second_recovery.set()
        await recover(*args)

    async def observe_parse(*args):
        nonlocal parsed
        parsed += 1
        await asyncio.wait_for(second_recovery.wait(), 5)
        return await parse(*args)

    monkeypatch.setattr(overlaps, "recover_version", observe_recovery)
    monkeypatch.setattr(overlaps, "parse_document", observe_parse)
    await asyncio.gather(
        *(overlaps.recover_legacy_overlaps(settings) for _ in range(2))
    )
    assert await stored_overlaps(settings, "headings.md") == [0, 0]
    assert started == 2
    assert parsed == 1
    await overlaps.recover_legacy_overlaps(settings)
    assert started == 2

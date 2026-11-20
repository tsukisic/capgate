import asyncio
import json
from threading import Event

import grpc
import psycopg
import pytest
from knowledge.v1 import knowledge_pb2 as pb
from test_ingest import DONE, FAILED, terminal, upload

from kb_service import retrieval
from kb_service.embeddings import Embeddings

MODEL = "BAAI/bge-m3"
VECTOR = json.dumps([1] + [0] * 1023)
DISTANT_VECTOR = json.dumps([0, 1] + [0] * 1022)


def search_request(query="redis recovery", **kwargs):
    return pb.SearchRequest(query=query, parent_request_id="parent-search", **kwargs)


async def seed_document(db, path, *, tags=(), project="default", deleted=False):
    await db.execute(
        """
        INSERT INTO kb.documents (id, path, project_id, created_by, tags, deleted_at)
        VALUES (%s, %s, %s, 'me', %s, CASE WHEN %s THEN now() END)
        """,
        (f"{project}:{path}", path, project, list(tags), deleted),
    )
    return f"{project}:{path}"


async def seed_version(db, document, rows, *, seq=1, active=True, model=MODEL):
    version = f"{document}:{seq}"
    await db.execute(
        """
        INSERT INTO kb.document_versions
            (id, document_id, seq, content_sha256, blob_path, embedding_model,
             status, created_by, source_type)
        VALUES (%s, %s, %s, 'sha', 'blob', %s, 'ready', 'me', 'markdown')
        """,
        (version, document, seq, model),
    )
    await db.cursor().executemany(
        """
        INSERT INTO kb.chunks
            (version_id, ord, heading_path, text, embedding, overlap_chars, page_start, page_end)
        VALUES (%s, %s, %s, %s, %s::vector, %s, %s, %s)
        """,
        [
            (version, i, heading, text, vector, overlap, page, page)
            for i, (text, vector, overlap, heading, page) in enumerate(rows)
        ],
    )
    if active:
        await db.execute(
            "UPDATE kb.documents SET active_version_id = %s WHERE id = %s",
            (version, document),
        )
    return version


def block(text, vector=VECTOR, overlap=0, heading="Recovery", page=None):
    return text, vector, overlap, heading, page


async def test_search_limits_each_route_after_visibility(client, settings, gateway):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        outside = await seed_document(db, "opsAB/decoy.md", tags=["blue"])
        await seed_version(db, outside, [block("redis recovery " * 20)] * 80)
        prefix_sibling = await seed_document(db, "ops%_extra/decoy.md", tags=["blue"])
        await seed_version(db, prefix_sibling, [block("redis recovery")])
        same_prefix = await seed_document(db, "ops%_/redis.md.bak", tags=["blue"])
        await seed_version(db, same_prefix, [block("redis recovery")])
        untagged = await seed_document(db, "ops%_/untagged.md")
        await seed_version(db, untagged, [block("redis recovery")])
        deleted = await seed_document(
            db, "ops%_/deleted.md", tags=["red"], deleted=True
        )
        await seed_version(db, deleted, [block("redis recovery")])
        other = await seed_document(
            db, "ops%_/other.md", project="other", tags=["blue"]
        )
        await seed_version(db, other, [block("redis recovery")])
        keyword = await seed_document(db, "ops%_/redis.md", tags=["red"])
        await seed_version(db, keyword, [block("redis recovery keyword")], model="old")
        await seed_version(
            db, keyword, [block("redis recovery stale")], seq=2, active=False
        )
        semantic = await seed_document(db, "ops%_/sub/vector.md", tags=["blue"])
        await seed_version(
            db, semantic, [block("memory exhaustion vector", DISTANT_VECTOR)]
        )
        mismatched = await seed_document(db, "ops%_/mismatch.md", tags=["blue"])
        await seed_version(db, mismatched, [block("unrelated vector")], model="old")

    # The directory also contains the explicit sibling filename. An exact scope
    # below proves that suffix is not included in a file request.
    response = await client(
        "Search", search_request(scope="ops%_/", tags=["red", "blue"])
    )
    assert {r.chunk.uri for r in response.results} == {
        "kb://ops%_/redis.md",
        "kb://ops%_/redis.md.bak",
        "kb://ops%_/sub/vector.md",
    }
    by_uri = {r.chunk.uri: r for r in response.results}
    assert by_uri["kb://ops%_/redis.md"].chunk.text == "redis recovery keyword"
    assert by_uri["kb://ops%_/redis.md"].version_seq == 1
    assert by_uri["kb://ops%_/sub/vector.md"].score == pytest.approx(1 / 62)
    assert not response.reranked
    exact = await client(
        "Search", search_request(scope="ops%_/redis.md", tags=["red", "blue"])
    )
    assert [r.chunk.uri for r in exact.results] == ["kb://ops%_/redis.md"]
    path, headers, body = gateway.requests[0]
    assert path == "/v1/embeddings"
    assert headers["Authorization"] == f"Bearer {settings.service_token}"
    assert headers["X-Parent-Request-Id"] == "parent-search"
    assert body == {"model": "embed-default", "input": ["redis recovery"]}


async def test_search_uses_clean_jieba_terms_and_conjunction(client, settings):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        for i, body in enumerate(
            ("缓存 恢复", "缓存 告警", "some space", "+！", "缓存 恢复！")
        ):
            document = await seed_document(db, f"{i}.md")
            await seed_version(db, document, [block(body)], model="old")
    result = await client("Search", search_request("缓存 +  恢复："))
    assert {r.chunk.uri for r in result.results} == {"kb://0.md", "kb://4.md"}
    result = await client("Search", search_request("：！？"))
    assert not result.results


async def test_failed_upload_keeps_search_and_grep_on_previous_version(
    client, start_workers
):
    start_workers()
    path = "runbooks/redis.md"
    good = await upload(client, path, "# Redis\n\nredis recovery E123\n")
    assert (await terminal(client, good)).state == DONE
    broken = await upload(client, path, b"\xff\xfe")
    assert (await terminal(client, broken)).state == FAILED

    (hit,) = (await client("Search", search_request(scope=path))).results
    (line,) = (await client("Grep", pb.GrepRequest(pattern="E123", scope=path))).matches
    assert hit.version_seq == line.version_seq == 1
    assert line.line == "redis recovery E123"


async def test_search_recall_and_loading_share_snapshot(client, settings, monkeypatch):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        document = await seed_document(db, "redis.md")
        old = await seed_version(
            db, document, [block("redis recovery old"), block("\nold neighbor")]
        )
        new = await seed_version(
            db, document, [block("redis recovery new")], seq=2, active=False
        )

    execute = psycopg.AsyncCursor.execute

    async def publish_then_load(cursor, sql, *args, **kwargs):
        if sql == retrieval.LOAD_CHUNKS:
            async with await psycopg.AsyncConnection.connect(
                settings.database_url
            ) as publisher:
                await publisher.execute(
                    "UPDATE kb.documents SET active_version_id = %s WHERE id = %s",
                    (new, document),
                )
                await publisher.execute(
                    "DELETE FROM kb.chunks WHERE version_id = %s", (old,)
                )
        return await execute(cursor, sql, *args, **kwargs)

    monkeypatch.setattr(psycopg.AsyncCursor, "execute", publish_then_load)
    (hit,) = (await client("Search", search_request())).results
    assert hit.chunk.text == "redis recovery old\nold neighbor"
    assert hit.version_seq == 1
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await client(
            "Read", pb.ReadRequest(uri=hit.chunk.uri, version_seq=hit.version_seq)
        )
    assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION


async def test_load_prefers_hit_then_merges_neighbors_and_truncated_hit_can_be_read(
    client, settings
):
    code = "```text\nredis recovery\n" + "命" * 7300 + "\n```\n"
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        document = await seed_document(db, "near/guide.md")
        await seed_version(
            db,
            document,
            [
                block("前" * 5990, DISTANT_VECTOR, page=1),
                block("redis recovery\nshared\n", page=2),
                block("shared\nafter\n", DISTANT_VECTOR, overlap=7, page=3),
                block("different heading", DISTANT_VECTOR, heading="Other", page=4),
            ],
        )
        document = await seed_document(db, "far/code.md")
        await seed_version(db, document, [block(code)])

    (hit,) = (await client("Search", search_request(scope="near/", top_k=1))).results
    assert hit.chunk.text == "redis recovery\nshared\nafter\n"
    assert (hit.chunk_start, hit.hit_chunk, hit.chunk_end) == (1, 1, 2)
    assert (hit.chunk.page_start, hit.chunk.page_end) == (2, 3)
    assert not hit.truncated

    (hit,) = (await client("Search", search_request(scope="far/"))).results
    assert hit.truncated
    assert len(hit.chunk.text) == 6000
    assert code.startswith(hit.chunk.text)
    read = await client(
        "Read",
        pb.ReadRequest(
            uri=hit.chunk.uri, from_chunk=hit.hit_chunk, version_seq=hit.version_seq
        ),
    )
    assert read.chunks[0].text == code


async def wait_for_request(gateway, parent):
    async with asyncio.timeout(3):
        while not any(
            headers["X-Parent-Request-Id"] == parent
            for _, headers, _ in gateway.requests
        ):
            await asyncio.sleep(0.01)


async def test_search_retries_after_ingest_releases_one_slot(
    knowledge, authorization, client, start_workers, gateway
):
    entered, rejected, release, occupied = Event(), Event(), Event(), Event()

    def respond(body):
        if body["input"] == ["redis recovery"]:
            if occupied.is_set():
                rejected.set()
                return 429, {"Retry-After": "1"}, {}
            return gateway.success(body)
        occupied.set()
        entered.set()
        try:
            assert release.wait(5)
            return gateway.success(body)
        finally:
            occupied.clear()

    gateway.respond = respond
    start_workers()
    job = await upload(client, "guide.md", "redis recovery")
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        call = knowledge.Search(search_request(), metadata=authorization, timeout=4)
        assert await asyncio.to_thread(rejected.wait, 3)
        assert not call.done()
    finally:
        release.set()
    result = await call
    assert len(result.results) == 1
    assert (await terminal(client, job)).state == DONE
    assert [h["X-Parent-Request-Id"] for _, h, _ in gateway.requests] == [
        "parent-upload",
        "parent-search",
        "parent-search",
    ]


async def test_search_deadline_retry_exhaustion_and_cancel(
    knowledge, authorization, gateway, monkeypatch
):
    gateway.respond = lambda _: (429, {"Retry-After": "60"}, {})
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await knowledge.Search(search_request(), metadata=authorization, timeout=0.4)
    assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
    assert len(gateway.requests) == 1

    canceled = asyncio.Event()
    request = Embeddings.request

    async def observe(*args, **kwargs):
        try:
            return await request(*args, **kwargs)
        finally:
            canceled.set()

    monkeypatch.setattr(Embeddings, "request", observe)
    call = knowledge.Search(
        pb.SearchRequest(query="redis", parent_request_id="cancel-search"),
        metadata=authorization,
        timeout=5,
    )
    await wait_for_request(gateway, "cancel-search")
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    await asyncio.wait_for(canceled.wait(), 1)

    gateway.respond = lambda _: (429, {"Retry-After": "0"}, {})
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await knowledge.Search(search_request(), metadata=authorization, timeout=3)
    assert error.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert len(gateway.requests) == 5


async def test_grep_lines_literal_regex_overlap_limit_and_timeout(
    client, knowledge, authorization, settings
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        document = await seed_document(db, "logs/lines.md")
        await seed_version(
            db,
            document,
            [
                block("ignore E7\r\nE7 +\rE8 +\n"),
                block("E8 +\nE9 +\n" + "z" * 1400 + " +\n", overlap=5),
                block("legacy +\n"),
                block("legacy +\nnext\n", overlap=len("legacy +\n")),
                block("legacy +\n"),
            ],
        )
        document = await seed_document(db, "logs/many.md")
        await seed_version(
            db, document, [block("\n".join(f"E{i:02}" for i in range(60)))]
        )
        deleted = await seed_document(db, "logs/deleted.md", deleted=True)
        await seed_version(db, deleted, [block("E77 +")])

    result = await client("Grep", pb.GrepRequest(pattern="+", scope="logs/lines.md"))
    assert [(r.line, r.hit_chunk) for r in result.matches] == [
        ("E7 +", 0),
        ("E8 +", 0),
        ("E9 +", 1),
        ("z" * 998 + " +", 1),
        ("legacy +", 2),
        ("legacy +", 4),
    ]
    result = await client(
        "Grep", pb.GrepRequest(pattern=r"^E[78]", scope="logs/", regex=True)
    )
    assert [r.line for r in result.matches] == [
        "E7 +",
        "E8 +",
    ]
    result = await client(
        "Grep", pb.GrepRequest(pattern="^E", scope="logs/many.md", regex=True)
    )
    assert [r.line for r in result.matches] == [f"E{i:02}" for i in range(50)]
    assert all(r.version_seq == 1 for r in result.matches)

    with pytest.raises(grpc.aio.AioRpcError) as error:
        await client("Grep", pb.GrepRequest(pattern="[", scope="missing", regex=True))
    assert error.value.code() == grpc.StatusCode.INVALID_ARGUMENT

    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        await db.execute("LOCK TABLE kb.chunks IN ACCESS EXCLUSIVE MODE")
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await knowledge.Grep(
                pb.GrepRequest(pattern="E"), metadata=authorization, timeout=0.4
            )
        assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED


async def test_grep_boundary_match_and_long_literal(client, settings):
    overlap = "word " * 25 + "NEEDLE " + "word " * 24
    literal = "a" * 800
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        doc = await seed_document(db, "boundary.md")
        await seed_version(
            db,
            doc,
            [
                block("word " * 450 + overlap),
                block(
                    overlap + "new text\n" + "b" * 1000 + literal + "c" * 1000,
                    overlap=len(overlap),
                ),
            ],
        )

    matches = (await client("Grep", pb.GrepRequest(pattern="NEEDLE"))).matches
    assert [match.hit_chunk for match in matches] == [0]
    matches = (await client("Grep", pb.GrepRequest(pattern=literal))).matches
    assert len(matches) == 1
    assert literal in matches[0].line
    assert len(matches[0].line) == retrieval.GREP_LINE_CHARS


async def test_grep_regex_anchors_use_source_lines(client, settings):
    overlap = "NEEDLE " + "word " * 49
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        doc = await seed_document(db, "anchor.md")
        await seed_version(
            db,
            doc,
            [
                block("prefix " + overlap),
                block(overlap + "suffix\r\nNEEDLE alone\n", overlap=len(overlap)),
            ],
        )

    async def grep(pattern):
        result = await client("Grep", pb.GrepRequest(pattern=pattern, regex=True))
        return [(r.line, r.hit_chunk) for r in result.matches]

    assert await grep("^NEEDLE.*suffix$") == []
    assert await grep("word $") == []
    assert await grep("^prefix .*suffix$") == [("prefix " + overlap + "suffix", 0)]
    assert await grep("^NEEDLE alone$") == [("NEEDLE alone", 1)]


async def test_grep_literal_spans_new_chunks_and_cites_match_start(
    client, start_workers
):
    start_workers()
    path = "cross-boundary.md"
    pattern = "乙" + "丙" * 50 + "丁"
    body = "甲" * 449 + pattern
    job = await upload(client, path, body + "\n")
    assert (await terminal(client, job)).state == DONE

    read = await client("Read", pb.ReadRequest(uri=f"kb://{path}"))
    assert len(read.chunks) == 2
    assert all(pattern not in chunk.text for chunk in read.chunks)

    (hit,) = (await client("Search", search_request("乙", scope=path))).results
    assert hit.chunk.text == body + "\n"
    (match,) = (
        await client("Grep", pb.GrepRequest(pattern=pattern, scope=path))
    ).matches
    assert (match.line, match.hit_chunk, match.version_seq) == (body, 0, 1)
    (short,) = (await client("Grep", pb.GrepRequest(pattern="丁", scope=path))).matches
    assert (short.line, short.hit_chunk) == (body, 1)

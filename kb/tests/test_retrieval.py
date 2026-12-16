import asyncio
import json
import time
from contextlib import closing
from dataclasses import replace
from fractions import Fraction
from threading import Event

import grpc
import httpx
import psycopg
import pytest
from knowledge.v1 import knowledge_pb2 as pb
from knowledge.v1 import knowledge_pb2_grpc
from test_ingest import DONE, FAILED, terminal, upload

from kb_service import retrieval
from kb_service.auth import DELEGATION_METADATA_KEY
from kb_service.config import DEFAULT_SEARCH_MAX_CHARS
from kb_service.embeddings import Embeddings
from kb_service.rerank import Rerank, RerankError, decode_ranking
from kb_service.server import create_server

MODEL = "BAAI/bge-m3"
VECTOR = json.dumps([1] + [0] * 1023)
DISTANT_VECTOR = json.dumps([0, 1] + [0] * 1022)


def search_request(query="redis recovery", **kwargs):
    return pb.SearchRequest(query=query, parent_request_id="parent-search", **kwargs)


async def seed_document(
    db, path, *, tags=(), project="default", deleted=False, title=None
):
    await db.execute(
        """
        INSERT INTO kb.documents (id, path, title, project_id, created_by, tags, deleted_at)
        VALUES (%s, %s, %s, %s, 'me', %s, CASE WHEN %s THEN now() END)
        """,
        (f"{project}:{path}", path, title, project, list(tags), deleted),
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


async def test_search_matches_any_clean_term_instead_of_all(client, settings):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        for i, body in enumerate(
            ("缓存 恢复", "缓存 告警", "some space", "+！", "缓存 恢复！")
        ):
            document = await seed_document(db, f"{i}.md")
            await seed_version(db, document, [block(body)], model="old")
    # Every alphanumeric term is its own alternative: 缓存 alone now recalls
    # the 告警 document instead of zeroing the keyword route.
    result = await client("Search", search_request("缓存 +  恢复："))
    assert {r.chunk.uri for r in result.results} == {
        "kb://0.md",
        "kb://1.md",
        "kb://4.md",
    }
    assert result.diagnostics.bm25_hits == 3
    assert result.diagnostics.vec_hits == 0
    # Punctuation-only queries skip BM25 and never reach the rerank callback.
    result = await client("Search", search_request("：！？"))
    assert not result.results
    assert result.diagnostics == pb.SearchDiagnostics()


async def test_search_filters_stopwords_and_falls_back_when_all_are_noise(
    client, settings
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        noise = await seed_document(db, "noise.md")
        await seed_version(db, noise, [block("什么 是 的 了")], model="old")
        signal = await seed_document(db, "signal.md")
        await seed_version(db, signal, [block("redis recovery")], model="old")

    # 什么/是 are dropped, so the question only recalls the Redis document.
    result = await client("Search", search_request("什么是 redis？"))
    assert [r.chunk.uri for r in result.results] == ["kb://signal.md"]
    assert result.diagnostics.bm25_hits == 1

    # A query made only of stopwords keeps its alphanumeric tokens instead of
    # silently losing the keyword route.
    result = await client("Search", search_request("的 了"))
    assert [r.chunk.uri for r in result.results] == ["kb://noise.md"]
    assert result.diagnostics.bm25_hits == 1


async def test_search_mixed_chinese_english_question_recalls_english_chunk(
    client, settings
):
    gin = (
        "# Gin\n\n## Handlers\n\n"
        "A handler is a function with the signature func(*gin.Context).\n"
        "The standard library handler uses http.ResponseWriter.\n"
    )
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        document = await seed_document(db, "notes/gin.md")
        await seed_version(db, document, [block(gin)], model="old")

    # A natural question mixes keywords with question words; the conjunction
    # operator used to return nothing because of 的/和/有/什么.
    result = await client(
        "Search", search_request("gin 的 handler 接口和标准库有什么区别?")
    )
    assert [r.chunk.uri for r in result.results] == ["kb://notes/gin.md"]
    assert result.diagnostics.bm25_hits == 1


async def test_rerank_reorders_fused_candidates_and_reports_diagnostics(
    client, settings, gateway, authorization
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        first = await seed_document(db, "a.md")
        await seed_version(db, first, [block("redis recovery setex")], model="old")
        second = await seed_document(db, "b.md")
        await seed_version(db, second, [block("redis recovery expire")], model="old")
    gateway.rerank_respond = gateway.ranking(1, 0)

    result = await client("Search", search_request())
    assert [r.chunk.uri for r in result.results] == ["kb://b.md", "kb://a.md"]
    assert result.reranked and result.diagnostics.reranked
    assert result.diagnostics.degrade_reason == ""
    assert (result.diagnostics.bm25_hits, result.diagnostics.vec_hits) == (2, 0)
    assert result.diagnostics.fused_hits == 2
    path, headers, body = gateway.requests[-1]
    assert path == "/v1/rerank"
    assert headers["Authorization"] == f"Bearer {settings.service_token}"
    assert headers["X-Parent-Request-Id"] == "parent-search"
    assert headers["X-On-Behalf-Of"] == dict(authorization)[DELEGATION_METADATA_KEY]
    assert body == {
        "model": "rerank-default",
        "query": "redis recovery",
        "documents": [
            "a.md\nRecovery\nredis recovery setex",
            "b.md\nRecovery\nredis recovery expire",
        ],
    }
    # Reranked results report the active reranker scores in monotonic order.
    assert [r.score for r in result.results] == [pytest.approx(1.0), pytest.approx(0.9)]
    assert [r.chunk_start for r in result.results] == [0, 0]


async def test_rerank_candidate_input_includes_effective_title_and_keeps_acl(
    client, settings, gateway
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        titled = await seed_document(
            db, "docs/titled.md", title="Redis 运维手册", tags=["ops"]
        )
        await seed_version(
            db, titled, [block("redis recovery titled", heading="主从切换")], model="old"
        )
        empty_title = await seed_document(
            db, "docs/empty-title.md", title="", tags=["ops"]
        )
        await seed_version(
            db, empty_title, [block("redis recovery empty", heading="排查")], model="old"
        )
        null_title = await seed_document(
            db, "docs/null-title.md", title=None, tags=["ops"]
        )
        await seed_version(
            db, null_title, [block("redis recovery null", heading="")], model="old"
        )
        # Deleted, cross-tenant, and out-of-scope documents must never enter rerank.
        deleted = await seed_document(
            db, "docs/deleted.md", title="已删除", tags=["ops"], deleted=True
        )
        await seed_version(db, deleted, [block("redis recovery deleted")], model="old")
        other_tenant = await seed_document(
            db, "docs/other.md", title="他租户", project="other", tags=["ops"]
        )
        await seed_version(
            db, other_tenant, [block("redis recovery other")], model="old"
        )
        untagged = await seed_document(db, "docs/untagged.md", title="未授权标签")
        await seed_version(db, untagged, [block("redis recovery untagged")], model="old")

    gateway.rerank_respond = gateway.ranking(0, 1, 2)
    result = await client(
        "Search", search_request(scope="docs/", tags=["ops"], top_k=5)
    )
    assert [r.chunk.uri for r in result.results] == [
        "kb://docs/titled.md",
        "kb://docs/empty-title.md",
        "kb://docs/null-title.md",
    ]
    path, _, body = gateway.requests[-1]
    assert path == "/v1/rerank"
    assert set(body["documents"]) == {
        "Redis 运维手册\n主从切换\nredis recovery titled",
        "docs/empty-title.md\n排查\nredis recovery empty",
        "docs/null-title.md\nredis recovery null",
    }


def test_decode_ranking_keeps_omitted_candidates_monotonic():
    prob = decode_ranking(
        {
            "results": [
                {"index": 2, "relevance_score": 0.4},
                {"index": 0, "relevance_score": 0.01},
            ]
        },
        3,
    )
    assert prob.order == [2, 0, 1]
    assert [prob.scores[i] for i in prob.order] == [0.4, 0.01, 0.0]

    logits = decode_ranking(
        {
            "results": [
                {"index": 1, "relevance_score": -1.5},
                {"index": 2, "relevance_score": -4.2},
            ]
        },
        3,
    )
    assert logits.order == [1, 2, 0]
    assert [logits.scores[i] for i in logits.order] == [-1.5, -4.2, -4.2]


@pytest.mark.parametrize(
    ("respond", "reason"),
    [
        (lambda _: (404, {}, {"error": {"code": "model_not_found"}}), "unconfigured"),
        (lambda _: (500, {}, {"error": {"code": "upstream_error"}}), "upstream_error"),
        (lambda _: (429, {}, {}), "busy"),
        (lambda _: (401, {}, {}), "unauthorized"),
        (lambda _: (403, {}, {}), "forbidden"),
        (lambda _: (200, {}, "not json"), "invalid_response"),
        (
            lambda _: (
                200,
                {},
                {
                    "results": [
                        {"index": 0, "relevance_score": 1},
                        {"index": 0, "relevance_score": 0},
                    ]
                },
            ),
            "invalid_response",
        ),
        (
            lambda _: (200, {}, {"results": [{"index": 5, "relevance_score": 1}]}),
            "invalid_response",
        ),
        (
            lambda _: (200, {}, {"results": [{"index": 0, "relevance_score": None}]}),
            "invalid_response",
        ),
        (
            lambda _: (
                200,
                {},
                {"results": [{"index": 0, "relevance_score": float("nan")}]},
            ),
            "invalid_response",
        ),
        (lambda _: (200, {}, {"results": []}), "invalid_response"),
    ],
)
async def test_rerank_failures_degrade_to_the_fused_order(
    client, settings, gateway, respond, reason
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        first = await seed_document(db, "a.md")
        await seed_version(db, first, [block("redis recovery a")], model="old")
        second = await seed_document(db, "b.md")
        await seed_version(db, second, [block("redis recovery b")], model="old")
    gateway.rerank_respond = respond

    result = await client("Search", search_request())
    assert [r.chunk.uri for r in result.results] == ["kb://a.md", "kb://b.md"]
    assert [r.score for r in result.results] == [
        pytest.approx(1 / 61),
        pytest.approx(1 / 62),
    ]
    assert not result.reranked
    assert not result.diagnostics.reranked
    assert result.diagnostics.degrade_reason == reason
    assert result.diagnostics.fused_hits == 2


async def test_rerank_disabled_skips_the_gateway_callback(
    settings, gateway, authorization
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        document = await seed_document(db, "redis.md")
        await seed_version(db, document, [block("redis recovery")], model="old")
    server = create_server(replace(settings, rerank_enabled=False))
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            stub = knowledge_pb2_grpc.KnowledgeStub(channel)
            result = await stub.Search(
                search_request(),
                metadata=authorization,
                timeout=5,
            )
            empty = await stub.Search(
                search_request("：！？"),
                metadata=authorization,
                timeout=5,
            )
    finally:
        await server.stop(grace=None)

    assert [path for path, _, _ in gateway.requests] == [
        "/v1/embeddings",
        "/v1/embeddings",
    ]
    assert [r.chunk.uri for r in result.results] == ["kb://redis.md"]
    assert not result.reranked
    assert result.diagnostics.degrade_reason == "disabled"
    assert not empty.results
    assert empty.diagnostics.degrade_reason == ""


async def test_rerank_reserves_a_deadline_slice_for_loading(settings, gateway):
    gateway.rerank_respond = lambda _: (
        200,
        {},
        {"results": [{"index": 0, "relevance_score": 1}]},
    )
    async with httpx.AsyncClient(trust_env=False, timeout=None) as client:
        rerank = Rerank(client, settings)
        # Less than the reserved slice remains, so the callback is skipped.
        with pytest.raises(RerankError) as error:
            await rerank.rank(
                "q", ["d"], "parent", asyncio.get_running_loop().time() + 0.2
            )
        assert error.value.reason == "timeout"
        assert not gateway.requests

        def slow(_body):
            time.sleep(0.8)
            return 200, {}, {"results": [{"index": 0, "relevance_score": 1}]}

        gateway.rerank_respond = slow
        with pytest.raises(RerankError) as error:
            await rerank.rank(
                "q", ["d"], "parent", asyncio.get_running_loop().time() + 1.0
            )
        assert error.value.reason == "timeout"


async def test_loading_drops_candidates_made_stale_during_the_rerank_call(
    client, settings, gateway
):
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        switched = await seed_document(db, "a-switched.md")
        await seed_version(db, switched, [block("redis recovery old")], model="old")
        new = await seed_version(
            db,
            switched,
            [block("redis recovery new")],
            seq=2,
            active=False,
            model="old",
        )
        deleted = await seed_document(db, "b-deleted.md")
        await seed_version(db, deleted, [block("redis recovery deleted")], model="old")
        kept = await seed_document(db, "c-kept.md")
        await seed_version(db, kept, [block("redis recovery kept")], model="old")

    def publish(body):
        # Runs between the recall and loading transactions, exactly where the
        # external rerank call sits.
        with closing(psycopg.connect(settings.database_url)) as db:
            db.execute(
                "UPDATE kb.documents SET active_version_id = %s WHERE id = %s",
                (new, switched),
            )
            db.execute(
                "UPDATE kb.documents SET deleted_at = now() WHERE id = %s", (deleted,)
            )
            db.commit()
        return (
            200,
            {},
            {
                "results": [
                    {"index": index, "relevance_score": 1 - 0.1 * index}
                    for index in range(len(body["documents"]))
                ]
            },
        )

    gateway.rerank_respond = publish
    result = await client("Search", search_request(top_k=3))
    assert [r.chunk.uri for r in result.results] == ["kb://c-kept.md"]
    assert result.reranked
    assert result.diagnostics.fused_hits == 3
    assert (
        result.diagnostics.bm25_hits,
        result.diagnostics.vec_hits,
    ) == (3, 0)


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


async def test_load_prefers_hit_then_merges_neighbors_and_truncated_hit_can_be_read(
    client, settings
):
    code = (
        "```text\nredis recovery\n"
        + "命" * (DEFAULT_SEARCH_MAX_CHARS + 1300)
        + "\n```\n"
    )
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        document = await seed_document(db, "near/guide.md")
        await seed_version(
            db,
            document,
            [
                block("前" * (DEFAULT_SEARCH_MAX_CHARS - 10), DISTANT_VECTOR, page=1),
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
    assert len(hit.chunk.text) == DEFAULT_SEARCH_MAX_CHARS
    assert code.startswith(hit.chunk.text)
    read = await client(
        "Read",
        pb.ReadRequest(
            uri=hit.chunk.uri, from_chunk=hit.hit_chunk, version_seq=hit.version_seq
        ),
    )
    assert read.chunks[0].text == code


def _make_chunk(
    id_: int,
    *,
    version_id: str = "v1",
    version_seq: int = 1,
    path: str = "doc.md",
    ord_: int = 0,
    heading_path: str | None = "Section A",
    text: str = "body",
    overlap_chars: int = 0,
) -> retrieval.Chunk:
    return retrieval.Chunk(
        id=id_,
        version_id=version_id,
        version_seq=version_seq,
        path=path,
        ord=ord_,
        heading_path=heading_path,
        text=text,
        page_start=None,
        page_end=None,
        overlap_chars=overlap_chars,
    )


def test_load_passages_does_not_merge_across_different_headings_and_keeps_budget():
    # 1. Adjacent ords in the same version with different headings must emit
    # two separate SearchResults with intact text/citations, and must not deduct
    # overlap_chars across the heading boundary.
    c0 = _make_chunk(1, ord_=0, heading_path="Sec A", text="alpha-body", overlap_chars=0)
    c1 = _make_chunk(2, ord_=1, heading_path="Sec B", text="bravo-body", overlap_chars=4)
    chunks = {c0.key: c0, c1.key: c1}
    scores = {1: 0.9, 2: 0.8}

    # Budget fits len(c0) + len(c1) - overlap_chars (16), but not full len(c0) + len(c1) (20).
    tight = retrieval.load_passages(chunks, [c0, c1], scores, budget=len(c0.text) + len(c1.text) - 1)
    assert len(tight) == 1
    assert (tight[0].chunk.heading_path, tight[0].hit_chunk, tight[0].chunk.text) == (
        "Sec A",
        0,
        "alpha-body",
    )

    # Exact full budget admits both as independent SearchResults.
    full = retrieval.load_passages(chunks, [c0, c1], scores, budget=len(c0.text) + len(c1.text))
    assert len(full) == 2
    assert [
        (r.chunk.heading_path, r.hit_chunk, r.chunk_start, r.chunk_end, r.chunk.text)
        for r in full
    ] == [
        ("Sec A", 0, 0, 0, "alpha-body"),
        ("Sec B", 1, 1, 1, "bravo-body"),
    ]

    # Reverse hit order (following selected before previous) must also not deduct overlap.
    rev_tight = retrieval.load_passages(
        chunks, [c1, c0], {1: 0.8, 2: 0.9}, budget=len(c0.text) + len(c1.text) - 1
    )
    assert len(rev_tight) == 1
    assert rev_tight[0].hit_chunk == 1


def test_load_passages_keeps_different_versions_and_headingless_boundary_separate():
    # 2. Different versions with the same ord and heading never merge.
    v1_c0 = _make_chunk(10, version_id="v1", path="a.md", ord_=0, heading_path="Same", text="from-v1")
    v2_c0 = _make_chunk(11, version_id="v2", path="b.md", ord_=0, heading_path="Same", text="from-v2")
    res_ver = retrieval.load_passages(
        {v1_c0.key: v1_c0, v2_c0.key: v2_c0},
        [v1_c0, v2_c0],
        {10: 0.9, 11: 0.8},
        budget=100,
    )
    assert [(r.chunk.uri, r.hit_chunk, r.chunk.text) for r in res_ver] == [
        ("kb://a.md", 0, "from-v1"),
        ("kb://b.md", 0, "from-v2"),
    ]

    # 3. Headingless long paragraph followed by a short-heading chunk never merges.
    body_only = _make_chunk(20, ord_=0, heading_path="", text="L" * 120)
    short_head = _make_chunk(21, ord_=1, heading_path="Short", text="heading section", overlap_chars=5)
    res_head = retrieval.load_passages(
        {body_only.key: body_only, short_head.key: short_head},
        [body_only, short_head],
        {20: 0.9, 21: 0.8},
        budget=200,
    )
    assert [
        (r.chunk.heading_path, r.hit_chunk, r.chunk_start, r.chunk_end, r.chunk.text)
        for r in res_head
    ] == [
        ("", 0, 0, 0, "L" * 120),
        ("Short", 1, 1, 1, "heading section"),
    ]


def test_bm25_consensus_weight_and_fuse_behaviors():
    # 1. High consensus (overlap >= 0.40) drives weight close to 1.0.
    high_kw = list(range(1, 51))
    high_vec = list(range(1, 21)) + list(range(101, 131))  # overlap_ratio = 0.40
    high_w = retrieval.bm25_consensus_weight(high_kw, high_vec)
    assert isinstance(high_w, Fraction)
    assert float(high_w) >= 0.98

    # 2. Zero consensus large sets (e.g. zh->en cross-lingual 50 vs 50 disjoint)
    # suppress BM25 weight (< 0.05) so Dense top-10 (in fact top-30) stay clean.
    disjoint_kw = list(range(1001, 1051))
    disjoint_vec = list(range(1, 51))
    low_w = retrieval.bm25_consensus_weight(disjoint_kw, disjoint_vec)
    assert isinstance(low_w, Fraction)
    assert float(low_w) < 0.05
    fused_disjoint = retrieval.fuse(disjoint_kw, disjoint_vec)
    assert list(fused_disjoint)[:10] == disjoint_vec[:10]
    assert len(fused_disjoint) == retrieval.FUSION_LIMIT
    assert all(chunk_id in disjoint_vec for chunk_id in fused_disjoint)

    # 3. Sparse exact match (len(keywords) <= 5, disjoint from dense) keeps full weight.
    sparse_kw = [9001, 9002, 9003, 9004, 9005]
    assert retrieval.bm25_consensus_weight(sparse_kw, disjoint_vec) == Fraction(1)
    fused_sparse = retrieval.fuse(sparse_kw, disjoint_vec)
    assert 9001 in list(fused_sparse)[:2]

    # 4. Vector-degraded single-route recall (vectors=[]) keeps full weight;
    # empty keywords yields Fraction(0).
    assert retrieval.bm25_consensus_weight(disjoint_kw, []) == Fraction(1)
    assert retrieval.bm25_consensus_weight([], disjoint_vec) == Fraction(0)
    fused_bm25_only = retrieval.fuse(disjoint_kw, [])
    assert list(fused_bm25_only) == disjoint_kw[: retrieval.FUSION_LIMIT]
    assert fused_bm25_only[1001] == Fraction(1, retrieval.RRF_K + 1)

    # 5. Exact deterministic Fraction scores and tie-breaking by ascending chunk_id.
    tie_fused = retrieval.fuse([200], [100])
    assert list(tie_fused) == [100, 200]
    assert all(isinstance(score, Fraction) for score in tie_fused.values())
    assert tie_fused[100] == tie_fused[200] == Fraction(1, retrieval.RRF_K + 1)


def test_load_passages_default_budget_admits_four_english_chunks():
    assert DEFAULT_SEARCH_MAX_CHARS == 12000
    hits = [
        _make_chunk(
            idx + 1,
            version_id=f"v{idx + 1}",
            path=f"rfc/doc-{idx + 1}.md",
            ord_=0,
            heading_path=f"Section {idx + 1}",
            text=f"passage-{idx + 1} " + ("a" * 2390),
        )
        for idx in range(4)
    ]
    assert all(len(c.text) == 2400 for c in hits)
    chunks = {c.key: c for c in hits}
    scores = {c.id: 1.0 - 0.1 * i for i, c in enumerate(hits)}

    # Under the former 6000-char budget, the 3rd chunk breaks admission (only 2 kept).
    legacy = retrieval.load_passages(chunks, hits, scores, budget=6000)
    assert len(legacy) == 2

    # Under the new 12000-char default budget, all 4 English chunks are admitted.
    admitted = retrieval.load_passages(
        chunks, hits, scores, budget=DEFAULT_SEARCH_MAX_CHARS
    )
    assert [r.chunk.uri for r in admitted] == [
        "kb://rfc/doc-1.md",
        "kb://rfc/doc-2.md",
        "kb://rfc/doc-3.md",
        "kb://rfc/doc-4.md",
    ]
    assert all(not r.truncated for r in admitted)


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
    assert [
        headers["X-Parent-Request-Id"]
        for path, headers, _ in gateway.requests
        if path == "/v1/embeddings"
    ] == ["parent-upload", "parent-search", "parent-search"]
    # The degraded rerank still runs once over the fused candidates.
    assert [
        headers["X-Parent-Request-Id"]
        for path, headers, _ in gateway.requests
        if path == "/v1/rerank"
    ] == ["parent-search"]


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


async def test_read_outline_returns_contiguous_sections_and_checks_version(
    client, knowledge, authorization, settings, monkeypatch
):
    from kb_service import documents as kb_documents

    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        doc = await seed_document(db, "runbooks/redis.md")
        await seed_version(
            db,
            doc,
            [
                block("intro a", heading="Overview", page=1),
                block("intro b", heading="Overview", page=2),
                block("arch", heading="Overview > Memory", page=3),
                block("repeated", heading="Overview", page=4),
                block("tail", heading="", page=None),
            ],
        )

    res = await client(
        "Read", pb.ReadRequest(uri="kb://runbooks/redis.md", outline=True)
    )
    assert res.version_seq == 1
    assert list(res.chunks) == []
    assert not res.HasField("next_chunk")
    assert [
        (
            e.heading_path,
            e.chunk_start,
            e.chunk_end,
            e.page_start if e.HasField("page_start") else None,
            e.page_end if e.HasField("page_end") else None,
        )
        for e in res.outline
    ] == [
        ("Overview", 0, 1, 1, 2),
        ("Overview > Memory", 2, 2, 3, 3),
        ("Overview", 3, 3, 4, 4),
        ("", 4, 4, None, None),
    ]

    # Paginated outline respects MAX_OUTLINE_ENTRIES and resumes cleanly via next_chunk + version_seq.
    monkeypatch.setattr(kb_documents, "MAX_OUTLINE_ENTRIES", 2)
    page1 = await client(
        "Read", pb.ReadRequest(uri="kb://runbooks/redis.md", outline=True)
    )
    assert [(e.heading_path, e.chunk_start) for e in page1.outline] == [
        ("Overview", 0),
        ("Overview > Memory", 2),
    ]
    assert page1.next_chunk == 3
    page2 = await client(
        "Read",
        pb.ReadRequest(
            uri="kb://runbooks/redis.md",
            outline=True,
            from_chunk=page1.next_chunk,
            version_seq=page1.version_seq,
        ),
    )
    assert [(e.heading_path, e.chunk_start) for e in page2.outline] == [
        ("Overview", 3),
        ("", 4),
    ]
    assert not page2.HasField("next_chunk")

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await client(
            "Read",
            pb.ReadRequest(
                uri="kb://runbooks/redis.md", outline=True, version_seq=99
            ),
        )
    assert err.value.code() == grpc.StatusCode.FAILED_PRECONDITION

    # Statement timeout enforces the RPC deadline while a table lock blocks reads.
    async with await psycopg.AsyncConnection.connect(settings.database_url) as db:
        await db.execute("LOCK TABLE kb.chunks IN ACCESS EXCLUSIVE MODE")
        with pytest.raises(grpc.aio.AioRpcError) as timeout_err:
            await knowledge.Read(
                pb.ReadRequest(uri="kb://runbooks/redis.md", outline=True),
                metadata=authorization,
                timeout=0.4,
            )
        assert timeout_err.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED

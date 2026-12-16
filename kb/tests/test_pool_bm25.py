import asyncio
import json
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import grpc
import httpx
import psycopg
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from grpc_health.v1 import health_pb2, health_pb2_grpc
from knowledge.v1 import knowledge_pb2 as pb
from knowledge.v1 import knowledge_pb2_grpc
from psycopg_pool import AsyncConnectionPool

from kb_service.auth import ACL_UNRESTRICTED, ReadACL
from kb_service.chunks import Chunk
from kb_service.config import (
    DEFAULT_BM25_MAX_PARALLEL_WORKERS,
    DEFAULT_POOL_TIMEOUT_SECONDS,
    DEFAULT_SEARCH_POOL_MAX_SIZE,
    DEFAULT_SEARCH_POOL_MIN_SIZE,
    DEFAULT_WORKER_POOL_MAX_SIZE,
    DEFAULT_WORKER_POOL_MIN_SIZE,
    Settings,
)
from kb_service.jobs import Jobs
from kb_service.retrieval import MATCH_ANY, recall
from kb_service.server import SERVICE_NAME, create_server


def _seed_env(monkeypatch, tmp_path: Path) -> None:
    pub = ed25519.Ed25519PrivateKey.generate().public_key()
    pub_pem = pub.public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()
    monkeypatch.setenv(
        "KB_DATABASE_URL", "postgresql://capgate:capgate@127.0.0.1:5432/capgate"
    )
    monkeypatch.setenv("KB_SERVICE_TOKEN", "service-token")
    monkeypatch.setenv("KB_STORAGE_DIR", str(tmp_path))
    monkeypatch.setenv("KB_GATEWAY_URL", "http://127.0.0.1:8080")
    monkeypatch.setenv("KB_DELEGATION_PUBLIC_KEYS", json.dumps({"k1": pub_pem}))


def test_pool_and_bm25_config_defaults_and_overrides(monkeypatch, tmp_path):
    _seed_env(monkeypatch, tmp_path)
    for var in (
        "KB_SEARCH_POOL_MIN_SIZE",
        "KB_SEARCH_POOL_MAX_SIZE",
        "KB_WORKER_POOL_MIN_SIZE",
        "KB_WORKER_POOL_MAX_SIZE",
        "KB_POOL_TIMEOUT_SECONDS",
        "KB_BM25_MAX_PARALLEL_WORKERS",
    ):
        monkeypatch.delenv(var, raising=False)

    defaults = Settings.from_env()
    assert defaults.search_pool_min_size == DEFAULT_SEARCH_POOL_MIN_SIZE == 2
    assert defaults.search_pool_max_size == DEFAULT_SEARCH_POOL_MAX_SIZE == 16
    assert defaults.worker_pool_min_size == DEFAULT_WORKER_POOL_MIN_SIZE == 1
    assert defaults.worker_pool_max_size == DEFAULT_WORKER_POOL_MAX_SIZE == 4
    assert defaults.pool_timeout_seconds == DEFAULT_POOL_TIMEOUT_SECONDS == 2.0
    assert defaults.bm25_max_parallel_workers == DEFAULT_BM25_MAX_PARALLEL_WORKERS == -1

    monkeypatch.setenv("KB_SEARCH_POOL_MIN_SIZE", "3")
    monkeypatch.setenv("KB_SEARCH_POOL_MAX_SIZE", "12")
    monkeypatch.setenv("KB_WORKER_POOL_MIN_SIZE", "2")
    monkeypatch.setenv("KB_WORKER_POOL_MAX_SIZE", "6")
    monkeypatch.setenv("KB_POOL_TIMEOUT_SECONDS", "1.5")
    monkeypatch.setenv("KB_BM25_MAX_PARALLEL_WORKERS", "0")

    overridden = Settings.from_env()
    assert overridden.search_pool_min_size == 3
    assert overridden.search_pool_max_size == 12
    assert overridden.worker_pool_min_size == 2
    assert overridden.worker_pool_max_size == 6
    assert overridden.pool_timeout_seconds == 1.5
    assert overridden.bm25_max_parallel_workers == 0

    monkeypatch.setenv("KB_BM25_MAX_PARALLEL_WORKERS", "32")
    assert Settings.from_env().bm25_max_parallel_workers == 32


@pytest.mark.parametrize("raw", ["-2", "33", "abc", ""])
def test_bm25_max_parallel_workers_env_rejects_invalid(monkeypatch, tmp_path, raw):
    _seed_env(monkeypatch, tmp_path)
    monkeypatch.setenv("KB_BM25_MAX_PARALLEL_WORKERS", raw)
    with pytest.raises(SystemExit, match="KB_BM25_MAX_PARALLEL_WORKERS"):
        Settings.from_env()


@pytest.mark.parametrize("bad_workers", [-2, 33, True])
def test_settings_validates_bm25_and_pool_bounds(tmp_path, bad_workers):
    base = {
        "database_url": "postgresql://capgate:capgate@127.0.0.1:5432/capgate",
        "service_token": "service-token",
        "storage_dir": tmp_path,
        "gateway_url": "http://127.0.0.1:8080",
        "listen": "127.0.0.1:0",
    }
    with pytest.raises(ValueError, match="bm25_max_parallel_workers"):
        Settings(**base, bm25_max_parallel_workers=bad_workers)
    with pytest.raises(ValueError, match="search_pool_min_size"):
        Settings(**base, search_pool_min_size=5, search_pool_max_size=4)
    with pytest.raises(ValueError, match="worker_pool_min_size"):
        Settings(**base, worker_pool_min_size=3, worker_pool_max_size=2)
    with pytest.raises(ValueError, match="pool_timeout_seconds"):
        Settings(**base, pool_timeout_seconds=0.0)


async def _upload_doc(stub, authorization, path: str, body: bytes, tags=()):
    metadata = pb.CreateDocumentMetadata(
        path=path,
        filename=Path(path).name,
        content_type="text/markdown",
        tags=list(tags),
        parent_request_id="req-pool-test",
    )
    return await stub.CreateDocument(
        iter(
            (
                pb.CreateDocumentRequest(metadata=metadata),
                pb.CreateDocumentRequest(data=body),
            )
        ),
        metadata=authorization,
        timeout=5,
    )


async def test_pooled_writes_commit_across_rpc_and_jobs(
    settings, authorization, database_url
):
    server = create_server(settings)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as chan:
            stub = knowledge_pb2_grpc.KnowledgeStub(chan)
            created = await _upload_doc(
                stub,
                authorization,
                "pool/persist.md",
                b"# Pool\nhello commit\n",
                ["v1"],
            )
            assert created.job_id

            # Verify from an independent connection that CreateDocument committed
            # (not silently rolled back when returning the connection to the pool).
            async with await psycopg.AsyncConnection.connect(database_url) as db:
                row = await (
                    await db.execute(
                        "SELECT path, tags, deleted_at FROM kb.documents WHERE path = %s",
                        ("pool/persist.md",),
                    )
                ).fetchone()
                assert row == ("pool/persist.md", ["v1"], None)

            # Verify UpdateTags commits through search_pool.
            await stub.UpdateTags(
                pb.UpdateTagsRequest(path="pool/persist.md", tags=["v2"]),
                metadata=authorization,
                timeout=5,
            )
            async with await psycopg.AsyncConnection.connect(database_url) as db:
                row = await (
                    await db.execute(
                        "SELECT tags FROM kb.documents WHERE path = %s",
                        ("pool/persist.md",),
                    )
                ).fetchone()
                assert row == (["v2"],)

            # Verify Jobs claim + publish commit through worker_pool.
            jobs = Jobs(
                database_url,
                pool=server.worker_pool,
                pool_timeout=settings.pool_timeout_seconds,
            )
            job = await jobs.claim()
            assert job is not None and job.id == created.job_id
            async with await psycopg.AsyncConnection.connect(database_url) as db:
                row = await (
                    await db.execute(
                        "SELECT state, tries FROM kb.ingest_jobs WHERE id = %s",
                        (job.id,),
                    )
                ).fetchone()
                assert row == ("running", 1)

            vector = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
            await jobs.publish(
                job,
                [
                    Chunk(
                        ord=0,
                        heading_path="Pool",
                        text="hello commit",
                        page_start=None,
                        page_end=None,
                    )
                ],
                [vector],
                "BAAI/bge-m3",
            )
            async with await psycopg.AsyncConnection.connect(database_url) as db:
                row = await (
                    await db.execute(
                        "SELECT state FROM kb.ingest_jobs WHERE id = %s",
                        (job.id,),
                    )
                ).fetchone()
                assert row == ("done",)
                count = await (
                    await db.execute(
                        "SELECT COUNT(*) FROM kb.chunks WHERE version_id = %s",
                        (job.version_id,),
                    )
                ).fetchone()
                assert count == (1,)

            # Verify DeleteDocument commits through search_pool.
            await stub.DeleteDocument(
                pb.DeleteDocumentRequest(path="pool/persist.md"),
                metadata=authorization,
                timeout=5,
            )
            async with await psycopg.AsyncConnection.connect(database_url) as db:
                row = await (
                    await db.execute(
                        "SELECT deleted_at IS NOT NULL FROM kb.documents WHERE path = %s",
                        ("pool/persist.md",),
                    )
                ).fetchone()
                assert row == (True,)
    finally:
        await server.stop(grace=None)


async def test_pool_exhaustion_returns_unavailable_instead_of_hanging(
    settings, authorization
):
    tight_settings = replace(
        settings,
        search_pool_min_size=1,
        search_pool_max_size=1,
        pool_timeout_seconds=0.15,
    )
    server = create_server(tight_settings)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as chan:
            stub = knowledge_pb2_grpc.KnowledgeStub(chan)
            health = health_pb2_grpc.HealthStub(chan)

            # Hold the single connection in search_pool to force PoolTimeout.
            async with server.search_pool.connection(timeout=1.0):
                with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                    await stub.List(pb.ListRequest(), metadata=authorization, timeout=3)
                assert exc_info.value.code() == grpc.StatusCode.UNAVAILABLE

                health_resp = await health.Check(
                    health_pb2.HealthCheckRequest(service=SERVICE_NAME),
                    metadata=(authorization[0],),
                    timeout=3,
                )
                assert health_resp.status == health_pb2.HealthCheckResponse.NOT_SERVING

            # After releasing the connection, RPC and Health recover.
            listed = await stub.List(
                pb.ListRequest(), metadata=authorization, timeout=3
            )
            assert list(listed.documents) == []
            health_resp = await health.Check(
                health_pb2.HealthCheckRequest(service=SERVICE_NAME),
                metadata=(authorization[0],),
                timeout=3,
            )
            assert health_resp.status == health_pb2.HealthCheckResponse.SERVING
    finally:
        await server.stop(grace=None)


class _RecordingCursor:
    def __init__(self, rows):
        self._rows = list(rows)

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    def __aiter__(self):
        self._iter = iter(self._rows)
        return self

    async def __anext__(self):
        try:
            return next(self._iter)
        except StopIteration as exc:
            raise StopAsyncIteration from exc


class _RecordingDB:
    def __init__(self):
        self.calls: list[tuple[object, object]] = []

    async def execute(self, query, params=None):
        self.calls.append((query, params))
        if isinstance(query, str) and "pdb.tokenize_jieba" in query:
            return _RecordingCursor([(["redis", "cache"],)])
        return _RecordingCursor([])


async def test_bm25_parallel_workers_switch_unit():
    scope = {"project": "default", "scope": "", "directory": False, "tags": []}
    read_acl = ReadACL(mode=ACL_UNRESTRICTED)
    deadline = asyncio.get_running_loop().time() + 10

    db_default = _RecordingDB()
    await recall(
        db_default,
        scope,
        read_acl,
        "redis cache",
        "BAAI/bge-m3",
        None,
        deadline,
        bm25_max_parallel_workers=-1,
    )
    assert not any(
        isinstance(q, str) and "max_parallel_workers_per_gather" in q
        for q, _ in db_default.calls
    )
    bm25_sql_default = [q for q, _ in db_default.calls if not isinstance(q, str)]
    assert len(bm25_sql_default) == 1
    assert "pdb.score(c.id)" in MATCH_ANY

    db_zero = _RecordingDB()
    await recall(
        db_zero,
        scope,
        read_acl,
        "redis cache",
        "BAAI/bge-m3",
        None,
        deadline,
        bm25_max_parallel_workers=0,
    )
    set_config_indices = [
        i
        for i, (q, p) in enumerate(db_zero.calls)
        if q == "SELECT set_config('max_parallel_workers_per_gather', %s, true)"
        and p == ("0",)
    ]
    bm25_indices = [
        i for i, (q, _) in enumerate(db_zero.calls) if not isinstance(q, str)
    ]
    assert len(set_config_indices) == 1
    assert len(bm25_indices) == 1
    assert set_config_indices[0] < bm25_indices[0]


async def _seed_bm25_corpus(database_url: str) -> None:
    vec = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
    async with await psycopg.AsyncConnection.connect(database_url) as db:
        for path, texts in (
            (
                "docs/redis.md",
                ["Redis cache eviction and memory limit", "Redis sentinel failover"],
            ),
            (
                "docs/pg.md",
                [
                    "PostgreSQL connection pool transaction commit",
                    "ParadeDB BM25 search",
                ],
            ),
            ("docs/zh.md", ["分布式缓存雪崩与击穿防护方案", "数据库连接池与事务隔离"]),
        ):
            doc_id = str(uuid4())
            ver_id = str(uuid4())
            await db.execute(
                """
                INSERT INTO kb.documents (id, project_id, path, title, tags, created_by)
                VALUES (%s, 'default', %s, %s, '{}', 'test')
                """,
                (doc_id, path, Path(path).stem),
            )
            await db.execute(
                """
                INSERT INTO kb.document_versions
                    (id, document_id, seq, content_sha256, blob_path, source_type,
                     embedding_model, status, created_by, ready_at)
                VALUES (%s, %s, 1, %s, %s, 'markdown', 'BAAI/bge-m3', 'ready', 'test', now())
                """,
                (ver_id, doc_id, path.encode(), f"{doc_id}.blob"),
            )
            for idx, text in enumerate(texts):
                await db.execute(
                    """
                    INSERT INTO kb.chunks
                        (version_id, ord, heading_path, text, embedding, overlap_chars)
                    VALUES (%s, %s, '', %s, %s::vector, 0)
                    """,
                    (ver_id, idx, text, vec),
                )
            await db.execute(
                "UPDATE kb.documents SET active_version_id = %s, published_seq = 1 WHERE id = %s",
                (ver_id, doc_id),
            )


async def test_bm25_set_local_zero_leak_and_recall_equivalence(settings, database_url):
    await _seed_bm25_corpus(database_url)
    scope = {"project": "default", "scope": "", "directory": False, "tags": []}
    read_acl = ReadACL(mode=ACL_UNRESTRICTED)

    pool = AsyncConnectionPool(
        conninfo=database_url, min_size=1, max_size=1, open=False
    )
    await pool.open(wait=True)
    try:
        async with pool.connection() as db, db.transaction():
            (default_workers,) = await (
                await db.execute("SHOW max_parallel_workers_per_gather")
            ).fetchone()
            (backend_pid,) = await (
                await db.execute("SELECT pg_backend_pid()")
            ).fetchone()

        deadline = asyncio.get_running_loop().time() + 10
        for query_text in ("Redis cache", "缓存雪崩 连接池"):
            async with pool.connection() as db, db.transaction():
                res_default = await recall(
                    db,
                    scope,
                    read_acl,
                    query_text,
                    "BAAI/bge-m3",
                    None,
                    deadline,
                    bm25_max_parallel_workers=-1,
                )
            async with pool.connection() as db, db.transaction():
                res_zero = await recall(
                    db,
                    scope,
                    read_acl,
                    query_text,
                    "BAAI/bge-m3",
                    None,
                    deadline,
                    bm25_max_parallel_workers=0,
                )
                (during_tx,) = await (
                    await db.execute("SHOW max_parallel_workers_per_gather")
                ).fetchone()
                assert during_tx == "0"

            # Same pooled backend connection must have zero GUC residue after commit.
            async with pool.connection() as db, db.transaction():
                (pid_after,) = await (
                    await db.execute("SELECT pg_backend_pid()")
                ).fetchone()
                (after_tx,) = await (
                    await db.execute("SHOW max_parallel_workers_per_gather")
                ).fetchone()
                assert pid_after == backend_pid
                assert after_tx == default_workers

            assert res_default.keywords > 0
            assert res_zero.keywords == res_default.keywords
            assert [c.id for c in res_zero.candidates] == [
                c.id for c in res_default.candidates
            ]
            assert res_zero.scores == res_default.scores
    finally:
        await pool.close()


async def test_shared_httpx_client_reused_across_searches_and_closed_on_stop(
    settings, authorization, database_url, gateway
):
    await _seed_bm25_corpus(database_url)
    server = create_server(replace(settings, rerank_enabled=False))
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as chan:
            stub = knowledge_pb2_grpc.KnowledgeStub(chan)
            req = pb.SearchRequest(
                query="Redis cache",
                top_k=4,
                parent_request_id="req-httpx-1",
            )
            await stub.Search(req, metadata=authorization, timeout=5)
            first_client = server.knowledge._http_client
            assert isinstance(first_client, httpx.AsyncClient)
            assert not first_client.is_closed

            await stub.Search(
                pb.SearchRequest(
                    query="PostgreSQL pool",
                    top_k=4,
                    parent_request_id="req-httpx-2",
                ),
                metadata=authorization,
                timeout=5,
            )
            assert server.knowledge._http_client is first_client
            assert not first_client.is_closed
            assert len(gateway.requests) == 2
    finally:
        await server.stop(grace=None)

    assert first_client.is_closed
    assert server.knowledge._http_client is None

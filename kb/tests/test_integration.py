import grpc
import psycopg
import pytest
from grpc_health.v1 import health_pb2, health_pb2_grpc
from knowledge.v1 import knowledge_pb2

from kb_service.server import SERVICE_NAME


@pytest.mark.parametrize("metadata", [(), (("authorization", "Bearer wrong"),)])
async def test_authentication_rejects_unary_and_client_streaming(knowledge, metadata):
    with pytest.raises(grpc.aio.AioRpcError) as unary:
        await knowledge.List(knowledge_pb2.ListRequest(), metadata=metadata, timeout=3)
    assert unary.value.code() == grpc.StatusCode.UNAUTHENTICATED

    with pytest.raises(grpc.aio.AioRpcError) as streaming:
        await knowledge.CreateDocument(iter(()), metadata=metadata, timeout=3)
    assert streaming.value.code() == grpc.StatusCode.UNAUTHENTICATED


async def test_empty_list_and_unimplemented_rpc(knowledge, authorization):
    response = await knowledge.List(
        knowledge_pb2.ListRequest(), metadata=authorization, timeout=3
    )
    assert response == knowledge_pb2.ListResponse()

    with pytest.raises(grpc.aio.AioRpcError) as error:
        await knowledge.Search(
            knowledge_pb2.SearchRequest(query="Redis"),
            metadata=authorization,
            timeout=3,
        )
    assert error.value.code() == grpc.StatusCode.UNIMPLEMENTED

    with pytest.raises(grpc.aio.AioRpcError) as streaming:
        await knowledge.CreateDocument(iter(()), metadata=authorization, timeout=3)
    assert streaming.value.code() == grpc.StatusCode.INVALID_ARGUMENT


async def test_health_checks_migrated_database(channel, authorization):
    probe = health_pb2_grpc.HealthStub(channel)
    response = await probe.Check(
        health_pb2.HealthCheckRequest(service=SERVICE_NAME),
        metadata=authorization,
        timeout=3,
    )
    assert response.status == health_pb2.HealthCheckResponse.SERVING


def test_jieba_bm25_and_cosine_indexes(database_url):
    with psycopg.connect(database_url) as db:
        extensions = db.execute("""
            SELECT extname FROM pg_extension
            WHERE extname IN ('pg_search', 'pg_trgm', 'vector')
        """).fetchall()
        assert {row[0] for row in extensions} == {"pg_search", "pg_trgm", "vector"}

        db.execute("""
            INSERT INTO kb.documents (id, project_id, path, created_by)
            VALUES ('d1', 'default', 'redis.md', 'me')
        """)
        db.execute("""
            INSERT INTO kb.document_versions
                (id, document_id, seq, content_sha256, blob_path, embedding_model, status, created_by)
            VALUES ('v1', 'd1', 1, decode('00', 'hex'), 'redis.md', 'embed-default', 'ready', 'me')
        """)
        vector = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
        db.execute(
            """
            INSERT INTO kb.chunks (version_id, ord, text, embedding)
            VALUES ('v1', 0, '缓存耗尽时触发内存告警', %s::vector),
                   ('v1', 1, '检查磁盘容量', %s::vector)
        """,
            (vector, "[" + ",".join(["0", "1"] + ["0"] * 1022) + "]"),
        )

        matches = db.execute(
            """
            SELECT ord, pdb.score(id) FROM kb.chunks
            WHERE text ||| %s::text ORDER BY pdb.score(id) DESC
        """,
            ("内存告警",),
        ).fetchall()
        assert [ord for ord, _ in matches] == [0]
        assert matches[0][1] > 0

        query = "SELECT ord FROM kb.chunks ORDER BY embedding <=> %s::vector LIMIT 1"
        # A two-row fixture would otherwise favor a sequential scan.
        db.execute("SET LOCAL enable_seqscan = off")
        plan = db.execute("EXPLAIN " + query, (vector,)).fetchall()
        assert any("Index Scan using chunks_embedding_idx" in line for (line,) in plan)
        assert db.execute(query, (vector,)).fetchall() == [(0,)]
        db.rollback()

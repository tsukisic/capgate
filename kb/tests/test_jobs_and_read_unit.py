import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace

import grpc
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from knowledge.v1 import knowledge_pb2 as pb

from kb_service import documents as kb_documents
from kb_service import worker as worker_module
from kb_service.auth import ACL, ACL_UNRESTRICTED, AuthContext, ReadACL, WriteACL
from kb_service.chunks import Chunk
from kb_service.config import Settings
from kb_service.documents import Knowledge
from kb_service.embeddings import EmbeddingError
from kb_service.jobs import Job, Jobs, lock_document
from kb_service.worker import Worker

DIGEST = b"digest-v1"


class FakeResult:
    def __init__(self, row=None, rowcount=0):
        self._row = row
        self.rowcount = rowcount

    async def fetchone(self):
        return self._row


class _Connection:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        return self.db

    async def __aexit__(self, *exc):
        return False


class FakePool:
    def __init__(self, db):
        self.db = db

    def connection(self, timeout=None):
        return _Connection(self.db)


class FakeJobCursor:
    def __init__(self, db):
        self.db = db

    async def executemany(self, sql, rows):
        normalized = " ".join(sql.split())
        assert "INSERT INTO kb.chunks" in normalized
        self.db.chunks.extend(rows)


class FakeJobDB:
    def __init__(self):
        self.documents = {}
        self.versions = {}
        self.jobs = {}
        self.chunks = []

    @asynccontextmanager
    async def transaction(self):
        yield self

    def cursor(self, *, row_factory=None):
        return FakeJobCursor(self)

    async def execute(self, sql, params=()):
        normalized = " ".join(sql.split())
        if (
            "FROM kb.ingest_jobs WHERE id = %s AND tries = %s" in normalized
            and "lease_until > clock_timestamp()" in normalized
        ):
            job_id, tries = params
            job = self.jobs.get(job_id)
            matched = (
                job is not None
                and job["state"] == "running"
                and job["tries"] == tries
                and job["lease_valid"]
            )
            return FakeResult((job_id,) if matched else None)
        if "SELECT active_version_id, published_seq FROM kb.documents" in normalized:
            doc = self.documents[params[0]]
            return FakeResult((doc["active_version_id"], doc["published_seq"]))
        if (
            "SELECT content_sha256, source_type, embedding_model "
            "FROM kb.document_versions" in normalized
        ):
            version = self.versions[params[0]]
            return FakeResult(
                (
                    version["content_sha256"],
                    version["source_type"],
                    version["embedding_model"],
                )
            )
        if "UPDATE kb.document_versions SET status = 'skipped'" in normalized:
            self.versions[params[0]]["status"] = "skipped"
            return FakeResult(rowcount=1)
        if (
            "UPDATE kb.document_versions SET status = 'ready', "
            "embedding_model = %s" in normalized
        ):
            model, scanned_page_count, version_id = params
            self.versions[version_id].update(
                status="ready",
                embedding_model=model,
                scanned_page_count=scanned_page_count,
                ready_at=True,
            )
            return FakeResult(rowcount=1)
        if (
            "UPDATE kb.document_versions SET status = %s, error = %s, "
            "scanned_page_count = %s" in normalized
        ):
            status, error, scanned_page_count, version_id = params
            self.versions[version_id].update(
                status=status, error=error, scanned_page_count=scanned_page_count
            )
            return FakeResult(rowcount=1)
        if "UPDATE kb.document_versions SET status = %s, error = %s" in normalized:
            status, error, version_id = params
            self.versions[version_id].update(status=status, error=error)
            return FakeResult(rowcount=1)
        if "UPDATE kb.documents SET active_version_id = COALESCE" in normalized:
            new_active, seq, tags = params[0], params[1], params[2]
            doc = self.documents[params[-1]]
            if seq > doc["published_seq"]:
                doc["published_seq"] = seq
                if new_active is not None:
                    doc["active_version_id"] = new_active
                if tags is not None:
                    doc["tags"] = list(tags)
            return FakeResult(rowcount=1)
        if "UPDATE kb.ingest_jobs SET state = 'done'" in normalized:
            job = self.jobs[params[0]]
            job.update(state="done", lease_valid=False, last_error=None)
            return FakeResult(rowcount=1)
        if "UPDATE kb.ingest_jobs SET state = %s, last_error = %s" in normalized:
            job = self.jobs[params[-1]]
            job.update(state=params[0], last_error=params[1])
            if "lease_until = NULL" in normalized:
                job["lease_valid"] = False
            return FakeResult(rowcount=1)
        raise AssertionError(f"unhandled SQL: {normalized} params={params!r}")


def seed_document(
    db,
    *,
    content_sha256=DIGEST,
    source_type="text",
    embedding_model="model-a",
    published_seq=1,
):
    version_id = "ver-1"
    db.versions[version_id] = {
        "content_sha256": content_sha256,
        "source_type": source_type,
        "embedding_model": embedding_model,
        "status": "ready",
        "error": None,
        "scanned_page_count": None,
        "ready_at": True,
    }
    db.documents["doc-1"] = {
        "active_version_id": version_id,
        "published_seq": published_seq,
        "tags": [],
        "deleted_at": None,
    }
    return "doc-1"


def seed_job(
    db,
    *,
    job_id="job-2",
    version_id="ver-2",
    seq=2,
    document_id="doc-1",
    content_sha256=DIGEST,
    source_type="text",
    blob_path="blob",
    tries=1,
    lease_valid=True,
    state="running",
    pending_tags=None,
):
    db.versions[version_id] = {
        "content_sha256": content_sha256,
        "source_type": source_type,
        "embedding_model": "",
        "status": "indexing",
        "error": None,
        "scanned_page_count": None,
        "ready_at": False,
    }
    db.jobs[job_id] = {
        "state": state,
        "tries": tries,
        "lease_valid": lease_valid,
        "last_error": None,
    }
    return Job(
        id=job_id,
        version_id=version_id,
        tries=tries,
        parent_request_id="parent-test",
        document_id=document_id,
        seq=seq,
        content_sha256=content_sha256,
        blob_path=blob_path,
        source_type=source_type,
        title="Guide",
        path="notes/guide.md",
        pending_tags=pending_tags,
        version_created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


def make_settings(tmp_path, *, embedding_model=""):
    return Settings(
        database_url="postgresql://unused",
        service_token="token",
        storage_dir=tmp_path,
        gateway_url="http://unused",
        listen="127.0.0.1:0",
        embedding_model=embedding_model,
    )


class FakeEmbeddings:
    def __init__(self, *, model="model-a", error=None):
        self.model = model
        self.error = error
        self.calls = []

    async def embed(self, chunks, title, parent_request_id, *, delegation_token=None):
        self.calls.append(
            {
                "chunks": chunks,
                "title": title,
                "parent_request_id": parent_request_id,
                "delegation_token": delegation_token,
            }
        )
        if self.error is not None:
            raise self.error
        return self.model, ["[1,0]"] * len(chunks)


def seed_empty_document(db, document_id="doc-1"):
    db.documents[document_id] = {
        "active_version_id": None,
        "published_seq": 0,
        "tags": [],
        "deleted_at": None,
    }
    return document_id


def test_settings_from_env_reads_and_strips_embedding_model(monkeypatch, tmp_path):
    public_key = ed25519.Ed25519PrivateKey.generate().public_key()
    pem = public_key.public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()
    monkeypatch.setenv("KB_DATABASE_URL", "postgresql://unused")
    monkeypatch.setenv("KB_SERVICE_TOKEN", "token")
    monkeypatch.setenv("KB_STORAGE_DIR", str(tmp_path))
    monkeypatch.setenv("KB_GATEWAY_URL", "http://unused")
    monkeypatch.setenv("KB_DELEGATION_PUBLIC_KEYS", json.dumps({"k1": pem}))
    monkeypatch.delenv("KB_EMBEDDING_MODEL", raising=False)
    assert Settings.from_env().embedding_model == ""
    monkeypatch.setenv("KB_EMBEDDING_MODEL", "  BAAI/bge-m3  ")
    assert Settings.from_env().embedding_model == "BAAI/bge-m3"


async def test_lock_document_returns_digest_source_type_and_embedding_model():
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a", published_seq=4)
    assert await lock_document(db, "doc-1") == (4, (DIGEST, "text", "model-a"))

    empty = FakeJobDB()
    empty.documents["doc-1"] = {
        "active_version_id": None,
        "published_seq": 2,
        "tags": [],
        "deleted_at": None,
    }
    assert await lock_document(empty, "doc-1") == (2, None)


async def test_skip_duplicate_matches_full_triple_and_defers_unknown_model():
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a")
    jobs = Jobs("unused", pool=FakePool(db))

    same_model = seed_job(db, job_id="same-model", version_id="ver-same", seq=2)
    assert await jobs.skip_duplicate(same_model, embedding_model="model-a") is True
    assert db.versions["ver-same"]["status"] == "skipped"
    assert db.jobs["same-model"]["state"] == "done"

    switched = seed_job(db, job_id="new-model", version_id="ver-new", seq=3)
    assert await jobs.skip_duplicate(switched, embedding_model="model-b") is False
    assert db.versions["ver-new"]["status"] == "indexing"
    assert db.jobs["new-model"]["state"] == "running"

    unknown_none = seed_job(db, job_id="unknown-none", version_id="ver-none", seq=4)
    assert await jobs.skip_duplicate(unknown_none) is False
    assert db.versions["ver-none"]["status"] == "indexing"
    assert db.jobs["unknown-none"]["state"] == "running"

    unknown_empty = seed_job(db, job_id="unknown-empty", version_id="ver-empty", seq=5)
    assert await jobs.skip_duplicate(unknown_empty, embedding_model="") is False
    assert db.versions["ver-empty"]["status"] == "indexing"
    assert db.jobs["unknown-empty"]["state"] == "running"

    expired = seed_job(
        db, job_id="expired", version_id="ver-expired", seq=6, lease_valid=False
    )
    assert await jobs.skip_duplicate(expired) is True
    assert await jobs.skip_duplicate(expired, embedding_model="model-b") is True
    assert db.versions["ver-expired"]["status"] == "indexing"
    assert db.jobs["expired"]["state"] == "running"


async def test_publish_compares_digest_source_and_model_triple():
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a")
    jobs = Jobs("unused", pool=FakePool(db))

    chunk = Chunk(0, "Heading", "hello", 1, 2)
    reembed = seed_job(db, job_id="reembed", version_id="ver-reembed", seq=2)
    await jobs.publish(reembed, [chunk], ["[1,0]"], "model-b")
    assert db.versions["ver-reembed"]["status"] == "ready"
    assert db.versions["ver-reembed"]["embedding_model"] == "model-b"
    assert db.documents["doc-1"]["active_version_id"] == "ver-reembed"
    assert db.documents["doc-1"]["published_seq"] == 2
    assert db.jobs["reembed"]["state"] == "done"
    assert len(db.chunks) == 1
    assert db.chunks[0][0] == "ver-reembed"
    assert db.chunks[0][1] == 0
    assert db.chunks[0][6] == "[1,0]"

    duplicate = seed_job(db, job_id="duplicate", version_id="ver-duplicate", seq=3)
    await jobs.publish(duplicate, [chunk], ["[1,0]"], "model-b")
    assert db.versions["ver-duplicate"]["status"] == "skipped"
    assert db.documents["doc-1"]["active_version_id"] == "ver-reembed"
    assert len(db.chunks) == 1
    assert db.jobs["duplicate"]["state"] == "done"

    another = seed_job(db, job_id="another", version_id="ver-another", seq=4)
    await jobs.publish(another, [chunk], ["[1,0]"], "model-c")
    assert db.versions["ver-another"]["status"] == "ready"
    assert db.versions["ver-another"]["embedding_model"] == "model-c"
    assert db.documents["doc-1"]["active_version_id"] == "ver-another"
    assert db.documents["doc-1"]["published_seq"] == 4
    assert len(db.chunks) == 2


async def test_worker_unconfigured_same_model_reupload_skips_in_publish(
    monkeypatch, tmp_path
):
    db = FakeJobDB()
    seed_empty_document(db)
    first = seed_job(db, job_id="first", version_id="ver-1", seq=1)
    chunk = Chunk(0, "", "same body", None, None)

    async def fake_parse_document(kind, blob):
        return SimpleNamespace(chunks=[chunk], scanned_page_count=None)

    monkeypatch.setattr(worker_module, "parse_document", fake_parse_document)
    embeddings = FakeEmbeddings(model="model-a")
    worker = Worker(make_settings(tmp_path), embeddings, pool=FakePool(db))

    await worker.ingest(first)
    assert len(embeddings.calls) == 1
    assert not hasattr(worker, "_last_embedding_model")
    assert db.versions["ver-1"]["status"] == "ready"
    assert db.documents["doc-1"]["active_version_id"] == "ver-1"

    duplicate = seed_job(db, job_id="duplicate", version_id="ver-2", seq=2)
    await worker.ingest(duplicate)
    assert len(embeddings.calls) == 2
    assert db.versions["ver-2"]["status"] == "skipped"
    assert db.documents["doc-1"]["active_version_id"] == "ver-1"
    assert len(db.chunks) == 1


async def test_worker_configured_model_switch_rebuilds_index(monkeypatch, tmp_path):
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a")
    job = seed_job(db, job_id="switch", version_id="ver-2", seq=2)
    chunk = Chunk(0, "Heading", "same body", None, None)

    async def fake_parse_document(kind, blob):
        return SimpleNamespace(chunks=[chunk], scanned_page_count=3)

    monkeypatch.setattr(worker_module, "parse_document", fake_parse_document)
    embeddings = FakeEmbeddings(model="model-b")
    worker = Worker(
        make_settings(tmp_path, embedding_model="model-b"),
        embeddings,
        pool=FakePool(db),
    )

    await worker.ingest(job)
    assert len(embeddings.calls) == 1
    assert embeddings.calls[0]["chunks"] == [chunk]
    assert not hasattr(worker, "_last_embedding_model")
    assert db.versions["ver-2"]["status"] == "ready"
    assert db.versions["ver-2"]["embedding_model"] == "model-b"
    assert db.versions["ver-2"]["scanned_page_count"] == 3
    assert db.documents["doc-1"]["active_version_id"] == "ver-2"
    assert db.documents["doc-1"]["published_seq"] == 2
    assert len(db.chunks) == 1


async def test_worker_unconfigured_cold_start_model_switch_rebuilds(
    monkeypatch, tmp_path
):
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a")
    job = seed_job(db, job_id="unconfigured-switch", version_id="ver-2", seq=2)
    chunk = Chunk(0, "Heading", "same body", None, None)

    async def fake_parse_document(kind, blob):
        return SimpleNamespace(chunks=[chunk], scanned_page_count=None)

    monkeypatch.setattr(worker_module, "parse_document", fake_parse_document)
    embeddings = FakeEmbeddings(model="model-b")
    worker = Worker(make_settings(tmp_path), embeddings, pool=FakePool(db))

    await worker.ingest(job)
    assert len(embeddings.calls) == 1
    assert db.versions["ver-2"]["status"] == "ready"
    assert db.versions["ver-2"]["embedding_model"] == "model-b"
    assert db.documents["doc-1"]["active_version_id"] == "ver-2"
    assert len(db.chunks) == 1


async def test_worker_configured_matching_model_skips_without_embedding(
    monkeypatch, tmp_path
):
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a")
    job = seed_job(db, job_id="configured-skip", version_id="ver-2", seq=2)
    embeddings = FakeEmbeddings(model="model-a")
    worker = Worker(
        make_settings(tmp_path, embedding_model="model-a"),
        embeddings,
        pool=FakePool(db),
    )

    async def fail_if_parsed(*args):
        raise AssertionError("configured matching model must skip before parsing")

    monkeypatch.setattr(worker_module, "parse_document", fail_if_parsed)
    await worker.ingest(job)
    assert embeddings.calls == []
    assert db.versions["ver-2"]["status"] == "skipped"
    assert db.jobs["configured-skip"]["state"] == "done"
    assert db.documents["doc-1"]["active_version_id"] == "ver-1"


async def test_worker_concurrent_ingests_do_not_share_embedding_model(
    monkeypatch, tmp_path
):
    db = FakeJobDB()
    seed_empty_document(db, "doc-1")
    seed_empty_document(db, "doc-2")
    first = seed_job(
        db,
        job_id="parallel-1",
        version_id="ver-p1",
        document_id="doc-1",
        blob_path="body-1",
        seq=1,
    )
    second = seed_job(
        db,
        job_id="parallel-2",
        version_id="ver-p2",
        document_id="doc-2",
        blob_path="body-2",
        seq=1,
    )

    async def fake_parse_document(kind, blob):
        return SimpleNamespace(
            chunks=[Chunk(0, "", blob.name, None, None)], scanned_page_count=None
        )

    class PerDocumentEmbeddings(FakeEmbeddings):
        async def embed(
            self, chunks, title, parent_request_id, *, delegation_token=None
        ):
            self.calls.append({"chunks": chunks, "title": title})
            await asyncio.sleep(0)
            model = {"body-1": "model-1", "body-2": "model-2"}[chunks[0].text]
            return model, ["[1,0]"] * len(chunks)

    monkeypatch.setattr(worker_module, "parse_document", fake_parse_document)
    embeddings = PerDocumentEmbeddings()
    worker = Worker(make_settings(tmp_path), embeddings, pool=FakePool(db))

    await asyncio.gather(worker.ingest(first), worker.ingest(second))
    assert not hasattr(worker, "_last_embedding_model")
    assert len(embeddings.calls) == 2
    assert db.versions["ver-p1"]["embedding_model"] == "model-1"
    assert db.versions["ver-p2"]["embedding_model"] == "model-2"
    assert db.documents["doc-1"]["active_version_id"] == "ver-p1"
    assert db.documents["doc-2"]["active_version_id"] == "ver-p2"
    assert len(db.chunks) == 2


async def test_worker_embedding_error_preserves_active_version(monkeypatch, tmp_path):
    db = FakeJobDB()
    seed_document(db, embedding_model="model-a")
    db.chunks.append(("ver-1", 0, "", "old body", None, None, "[1,0]", 0))
    job = seed_job(db, job_id="failing", version_id="ver-2", seq=2)
    chunk = Chunk(0, "", "same body", None, None)

    async def fake_parse_document(kind, blob):
        return SimpleNamespace(chunks=[chunk], scanned_page_count=None)

    monkeypatch.setattr(worker_module, "parse_document", fake_parse_document)
    embeddings = FakeEmbeddings(
        model="model-b",
        error=EmbeddingError("embedding HTTP 503", retryable=False),
    )
    worker = Worker(
        make_settings(tmp_path, embedding_model="model-b"),
        embeddings,
        pool=FakePool(db),
    )

    await worker.ingest(job)
    assert len(embeddings.calls) == 1
    assert db.jobs["failing"]["state"] == "failed"
    assert db.jobs["failing"]["last_error"] == "embedding HTTP 503"
    assert db.versions["ver-2"]["status"] == "failed"
    assert db.documents["doc-1"]["active_version_id"] == "ver-1"
    assert db.versions["ver-1"]["status"] == "ready"
    assert db.versions["ver-1"]["embedding_model"] == "model-a"
    assert db.chunks == [("ver-1", 0, "", "old body", None, None, "[1,0]", 0)]


class FakeReadCursor:
    def __init__(self, db, name):
        self.db = db
        self.name = name
        self.itersize = None
        self._rows = []

    async def __aenter__(self):
        self.db.events.append(("cursor_open", self.name))
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params=()):
        self.db.events.append(("cursor_execute", " ".join(sql.split())))
        from_chunk, _project_id, _path = params
        self._rows = [row for row in self.db.rows if row[2] >= from_chunk]
        return self

    def __aiter__(self):
        async def rows():
            for row in self._rows:
                yield row

        return rows()


class FakeReadDB:
    def __init__(self, rows):
        self.rows = rows
        self.events = []

    @asynccontextmanager
    async def transaction(self):
        yield

    def cursor(self, *, name=None, row_factory=None):
        return FakeReadCursor(self, name)

    async def execute(self, sql, params=()):
        normalized = " ".join(sql.split())
        self.events.append(("execute", normalized, params))
        assert "set_config('statement_timeout', %s, true)" in normalized
        return FakeResult()


class FakeAbort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.code = code
        self.details = details


class FakeContext:
    async def abort(self, code, details=None):
        raise FakeAbort(code, details)


def unrestricted_auth():
    return AuthContext(
        project_id="default",
        consumer_id="me",
        acl=ACL(
            read=ReadACL(ACL_UNRESTRICTED),
            write=WriteACL(ACL_UNRESTRICTED),
        ),
    )


async def test_read_non_outline_uses_retrieval_deadline_and_statement_timeout(
    monkeypatch, tmp_path
):
    db = FakeReadDB(
        [
            (["db"], 3, 0, "Overview", "alpha", 1, 2),
            (["db"], 3, 1, "Overview", "beta", 2, 3),
            (["db"], 3, 2, "Detail", "gamma", None, None),
        ]
    )
    deadline = asyncio.get_running_loop().time() + 5

    @asynccontextmanager
    async def fake_retrieval_deadline(context):
        db.events.append(("deadline_enter",))
        try:
            yield deadline
        finally:
            db.events.append(("deadline_exit",))

    real_set_statement_timeout = kb_documents.set_statement_timeout
    recorded_timeouts = []

    async def recording_set_statement_timeout(database, value):
        recorded_timeouts.append((database, value))
        db.events.append(("set_statement_timeout", value))
        await real_set_statement_timeout(database, value)

    monkeypatch.setattr(kb_documents, "current_auth", unrestricted_auth)
    monkeypatch.setattr(kb_documents, "retrieval_deadline", fake_retrieval_deadline)
    monkeypatch.setattr(
        kb_documents,
        "set_statement_timeout",
        recording_set_statement_timeout,
    )
    knowledge = Knowledge(make_settings(tmp_path), pool=FakePool(db))

    first = await knowledge.Read(
        pb.ReadRequest(uri="kb://docs/guide.md", max_chars=5),
        FakeContext(),
    )
    assert first.version_seq == 3
    assert [chunk.text for chunk in first.chunks] == ["alpha"]
    assert first.HasField("next_chunk") and first.next_chunk == 1

    event_names = [event[0] for event in db.events]
    assert event_names[:5] == [
        "deadline_enter",
        "set_statement_timeout",
        "execute",
        "cursor_open",
        "cursor_execute",
    ]
    assert event_names.index("deadline_enter") < event_names.index(
        "set_statement_timeout"
    )
    assert event_names.index("set_statement_timeout") < event_names.index("cursor_open")
    assert event_names.index("cursor_open") < event_names.index("cursor_execute")
    assert recorded_timeouts == [(db, deadline)]
    set_config = next(event for event in db.events if event[0] == "execute")
    assert 0 < int(set_config[2][0]) <= 5000

    db.events.clear()
    second = await knowledge.Read(
        pb.ReadRequest(
            uri="kb://docs/guide.md",
            from_chunk=1,
            max_chars=1000,
            version_seq=3,
        ),
        FakeContext(),
    )
    assert second.version_seq == 3
    assert [chunk.text for chunk in second.chunks] == ["beta", "gamma"]
    assert not second.HasField("next_chunk")
    assert recorded_timeouts == [(db, deadline), (db, deadline)]
    assert [event[0] for event in db.events][:5] == [
        "deadline_enter",
        "set_statement_timeout",
        "execute",
        "cursor_open",
        "cursor_execute",
    ]

    db.events.clear()
    with pytest.raises(FakeAbort) as aborted:
        await knowledge.Read(
            pb.ReadRequest(uri="kb://docs/guide.md", version_seq=2),
            FakeContext(),
        )
    assert aborted.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert [event[0] for event in db.events][:5] == [
        "deadline_enter",
        "set_statement_timeout",
        "execute",
        "cursor_open",
        "cursor_execute",
    ]

import base64
import json
import time
from contextlib import closing
from dataclasses import replace

import grpc
import httpx
import jwt
import psycopg
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, rsa
from grpc_health.v1 import health_pb2, health_pb2_grpc
from knowledge.v1 import knowledge_pb2 as pb
from knowledge.v1 import knowledge_pb2_grpc
from test_ingest import DONE, FAILED, query, version
from test_retrieval import block, seed_document, seed_version

from kb_service.auth import (
    ACL_DENY_ALL,
    ACL_EXPLICIT,
    ACL_UNRESTRICTED,
    AUTH_MODE_API_KEY,
    AUTH_MODE_SINGLE_USER,
    DELEGATION_METADATA_KEY,
    DelegationVerifier,
    InvalidDelegationToken,
    parse_public_key,
    parse_public_key_map,
)
from kb_service.config import Settings
from kb_service.embeddings import Embeddings
from kb_service.server import SERVICE_NAME, create_server
from kb_service.worker import Worker


def generate_ed25519():
    priv = ed25519.Ed25519PrivateKey.generate()
    return priv, priv.public_key()


def mint_token(
    priv: ed25519.Ed25519PrivateKey,
    *,
    kid: str = "k1",
    iss: str = "capgate",
    aud: object = "svc:kb",
    sub: str = "alice",
    pid: str = "alpha",
    rid: str = "req-1",
    tid: str = "trace-1",
    acl: dict | None = None,
    caps: object = None,
    perm_ver: object = None,
    exp: float | None = None,
    headers: dict | None = None,
    algorithm: str = "EdDSA",
) -> str:
    if acl is None:
        acl = {
            "read": {"mode": ACL_UNRESTRICTED},
            "write": {"mode": ACL_UNRESTRICTED},
        }
    if caps is None:
        caps = ["embed-default", "rerank-default"]
    if perm_ver is None:
        perm_ver = {"consumer": 1, "plan": 1}
    if exp is None:
        exp = int(time.time()) + 300
    payload = {
        "iss": iss,
        "aud": aud,
        "sub": sub,
        "pid": pid,
        "rid": rid,
        "tid": tid,
        "acl": acl,
        "caps": caps,
        "perm_ver": perm_ver,
        "exp": exp,
    }
    hdr = {"typ": "JWT", "kid": kid}
    if headers is not None:
        hdr = headers
    return jwt.encode(payload, priv, algorithm=algorithm, headers=hdr)


def make_metadata(service_token: str, delegation: str | None = None):
    items = [("authorization", f"Bearer {service_token}")]
    if delegation is not None:
        items.append((DELEGATION_METADATA_KEY, delegation))
    return tuple(items)


async def upload_stream(
    stub,
    metadata,
    path: str,
    content: str | bytes,
    *,
    tags=(),
    parent: str = "parent-upload",
    consumer: str | None = None,
):
    data = content.encode() if isinstance(content, str) else content
    meta = pb.CreateDocumentMetadata(
        path=path,
        tags=tags,
        parent_request_id=parent,
        consumer_id=consumer,
    )
    return await stub.CreateDocument(
        iter(
            (
                pb.CreateDocumentRequest(metadata=meta),
                pb.CreateDocumentRequest(data=data),
            )
        ),
        metadata=metadata,
        timeout=5,
    )


def test_public_key_parsing_and_settings_validation(monkeypatch):
    _, pub = generate_ed25519()
    raw_bytes = pub.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    pem_text = pub.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")
    pem_escaped = pem_text.replace("\n", "\\n")

    for encoded in (
        pem_text,
        pem_escaped,
        base64.b64encode(raw_bytes).decode("ascii"),
        base64.b64encode(raw_bytes).decode("ascii").rstrip("="),
        base64.urlsafe_b64encode(raw_bytes).decode("ascii"),
        base64.urlsafe_b64encode(raw_bytes).decode("ascii").rstrip("="),
    ):
        parsed = parse_public_key(encoded)
        assert (
            parsed.public_bytes(
                serialization.Encoding.Raw, serialization.PublicFormat.Raw
            )
            == raw_bytes
        )

    rsa_pub = (
        rsa.generate_private_key(public_exponent=65537, key_size=2048)
        .public_key()
        .public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )
    for bad in (
        "",
        "   ",
        "not-valid-base64!!!",
        base64.b64encode(b"short").decode("ascii"),
        pem_text + "\nextra-garbage",
        rsa_pub,
    ):
        with pytest.raises(ValueError) as exc:
            parse_public_key(bad)
        if bad.strip():
            assert bad.strip() not in str(exc.value)

    key_map = parse_public_key_map(
        json.dumps({"k1": pem_text, "k0": base64.b64encode(raw_bytes).decode("ascii")})
    )
    assert set(key_map) == {"k0", "k1"}

    for bad_map in ("[]", "{}", '{" k1 ": "' + pem_text + '"}', "{invalid"):
        if bad_map == "{}":
            assert parse_public_key_map(bad_map) == {}
        else:
            with pytest.raises((TypeError, ValueError)):
                parse_public_key_map(bad_map)

    monkeypatch.setenv("KB_DATABASE_URL", "postgresql://capgate:capgate@127.0.0.1:5432/gw")
    monkeypatch.setenv("KB_SERVICE_TOKEN", "svc-token")
    monkeypatch.setenv("KB_STORAGE_DIR", "/tmp")
    monkeypatch.setenv("KB_GATEWAY_URL", "http://127.0.0.1:8080")
    monkeypatch.delenv("KB_AUTH_MODE", raising=False)
    monkeypatch.delenv("KB_DELEGATION_PUBLIC_KEYS", raising=False)
    default_settings = Settings.from_env()
    assert default_settings.auth_mode == AUTH_MODE_SINGLE_USER
    assert default_settings.delegation_public_keys == {}

    monkeypatch.setenv("KB_AUTH_MODE", AUTH_MODE_API_KEY)
    with pytest.raises(SystemExit):
        Settings.from_env()

    monkeypatch.setenv("KB_DELEGATION_PUBLIC_KEYS", "{}")
    with pytest.raises(SystemExit):
        Settings.from_env()

    monkeypatch.setenv("KB_DELEGATION_PUBLIC_KEYS", json.dumps({"k1": pem_text}))
    api_settings = Settings.from_env()
    assert api_settings.auth_mode == AUTH_MODE_API_KEY
    assert set(api_settings.delegation_public_keys) == {"k1"}

    monkeypatch.setenv("KB_AUTH_MODE", "invalid_mode")
    with pytest.raises(SystemExit):
        Settings.from_env()


def test_delegation_verifier_strict_checks_and_rotation():
    old_priv, old_pub = generate_ed25519()
    cur_priv, cur_pub = generate_ed25519()
    unknown_priv, _ = generate_ed25519()
    verifier = DelegationVerifier({"k1": cur_pub, "k0": old_pub})

    tok_cur = mint_token(cur_priv, kid="k1", sub="alice", pid="alpha", rid="r1")
    ctx = verifier.verify(tok_cur)
    assert ctx.project_id == "alpha"
    assert ctx.consumer_id == "alice"
    assert ctx.request_id == "r1"
    assert ctx.raw_token == tok_cur
    assert tok_cur not in repr(ctx)

    # Rotation window: old kid passes.
    tok_old = mint_token(old_priv, kid="k0", sub="bob", pid="beta", rid="r2")
    old_ctx = verifier.verify(tok_old)
    assert old_ctx.project_id == "beta"
    assert old_ctx.consumer_id == "bob"

    parts = tok_cur.split(".")
    tampered_payload = base64.urlsafe_b64encode(
        json.dumps(
            {
                "iss": "capgate",
                "aud": "svc:kb",
                "sub": "admin",
                "pid": "beta",
                "rid": "r1",
                "acl": {
                    "read": {"mode": ACL_UNRESTRICTED},
                    "write": {"mode": ACL_UNRESTRICTED},
                },
                "caps": [],
                "perm_ver": {"consumer": 1, "plan": 1},
                "exp": int(time.time()) + 300,
            }
        ).encode()
    ).rstrip(b"=").decode("ascii")
    tampered = f"{parts[0]}.{tampered_payload}.{parts[2]}"
    alg_none = (
        base64.urlsafe_b64encode(
            json.dumps({"alg": "none", "typ": "JWT", "kid": "k1"}).encode()
        )
        .rstrip(b"=")
        .decode("ascii")
        + f".{parts[1]}."
    )
    pub_bytes = cur_pub.public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    hs256_tok = jwt.encode(
        {
            "iss": "capgate",
            "aud": "svc:kb",
            "sub": "alice",
            "pid": "alpha",
            "rid": "r1",
            "acl": {
                "read": {"mode": ACL_UNRESTRICTED},
                "write": {"mode": ACL_UNRESTRICTED},
            },
            "caps": [],
            "perm_ver": {"consumer": 1, "plan": 1},
            "exp": int(time.time()) + 300,
        },
        pub_bytes,
        algorithm="HS256",
        headers={"typ": "JWT", "kid": "k1"},
    )

    invalid_tokens = [
        "",
        "   ",
        f" {tok_cur} ",
        "not.a.jwt",
        tampered,
        alg_none,
        hs256_tok,
        mint_token(unknown_priv, kid="k-unknown"),
        mint_token(cur_priv, headers={"typ": "JWT"}),
        mint_token(cur_priv, headers={"typ": "JWS", "kid": "k1"}),
        mint_token(cur_priv, iss="other"),
        mint_token(cur_priv, aud="svc:other"),
        mint_token(cur_priv, aud=["svc:kb"]),
        mint_token(cur_priv, exp=int(time.time()) - 5),
        mint_token(cur_priv, sub=""),
        mint_token(cur_priv, pid=""),
        mint_token(cur_priv, rid=""),
        mint_token(cur_priv, perm_ver={"consumer": 0, "plan": 1}),
        mint_token(cur_priv, perm_ver={"consumer": 1, "plan": 0}),
        mint_token(cur_priv, perm_ver={"consumer": True, "plan": 1}),
        mint_token(cur_priv, caps="embed-default"),
        mint_token(cur_priv, caps=[123]),
        mint_token(
            cur_priv,
            acl={
                "read": {"mode": ACL_EXPLICIT, "rules": []},
                "write": {"mode": ACL_DENY_ALL},
            },
        ),
        mint_token(
            cur_priv,
            acl={
                "read": {"mode": ACL_EXPLICIT, "rules": [{"prefix": "", "tags": []}]},
                "write": {"mode": ACL_DENY_ALL},
            },
        ),
        mint_token(
            cur_priv,
            acl={
                "read": {"mode": ACL_UNRESTRICTED, "rules": [{"prefix": "docs/"}]},
                "write": {"mode": ACL_DENY_ALL},
            },
        ),
        mint_token(
            cur_priv,
            acl={
                "read": {"mode": ACL_DENY_ALL},
                "write": {"mode": ACL_EXPLICIT, "prefixes": []},
            },
        ),
        mint_token(
            cur_priv,
            acl={
                "read": {"mode": ACL_DENY_ALL},
                "write": {"mode": ACL_EXPLICIT, "prefixes": [""]},
            },
        ),
        mint_token(
            cur_priv,
            acl={
                "read": {"mode": "bogus"},
                "write": {"mode": ACL_DENY_ALL},
            },
        ),
    ]
    for bad in invalid_tokens:
        with pytest.raises(InvalidDelegationToken) as exc:
            verifier.verify(bad)
        if bad.strip():
            assert bad.strip() not in str(exc.value)


@pytest.fixture
async def api_key_env(settings, gateway):
    old_priv, old_pub = generate_ed25519()
    cur_priv, cur_pub = generate_ed25519()
    api_settings = replace(
        settings,
        auth_mode=AUTH_MODE_API_KEY,
        delegation_public_keys={"k1": cur_pub, "k0": old_pub},
    )
    server = create_server(api_settings)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as chan:
            yield {
                "settings": api_settings,
                "channel": chan,
                "stub": knowledge_pb2_grpc.KnowledgeStub(chan),
                "health": health_pb2_grpc.HealthStub(chan),
                "cur_priv": cur_priv,
                "old_priv": old_priv,
                "gateway": gateway,
            }
    finally:
        await server.stop(grace=None)


async def test_api_key_mode_health_and_delegation_enforcement(api_key_env):
    stub = api_key_env["stub"]
    health = api_key_env["health"]
    svc_token = api_key_env["settings"].service_token
    cur_priv = api_key_env["cur_priv"]
    old_priv = api_key_env["old_priv"]

    # Health/Check succeeds with service token only (no x-delegation).
    resp = await health.Check(
        health_pb2.HealthCheckRequest(service=SERVICE_NAME),
        metadata=make_metadata(svc_token),
        timeout=3,
    )
    assert resp.status == health_pb2.HealthCheckResponse.SERVING

    # Missing or invalid x-delegation rejected on both unary and streaming RPCs.
    expired = mint_token(cur_priv, exp=int(time.time()) - 10)
    for bad_token in (None, "forged.token.here", expired):
        meta = make_metadata(svc_token, bad_token)
        with pytest.raises(grpc.aio.AioRpcError) as err:
            await stub.List(pb.ListRequest(), metadata=meta, timeout=3)
        assert err.value.code() == grpc.StatusCode.UNAUTHENTICATED
        if bad_token:
            assert bad_token not in (err.value.details() or "")

        with pytest.raises(grpc.aio.AioRpcError) as stream_err:
            await upload_stream(stub, meta, "notes/a.md", "hello")
        assert stream_err.value.code() == grpc.StatusCode.UNAUTHENTICATED

    # Old rotated kid works on unary and streaming RPCs, and forged metadata.consumer_id is ignored.
    old_tok = mint_token(old_priv, kid="k0", sub="verified-alice", pid="alpha")
    old_meta = make_metadata(svc_token, old_tok)
    assert await stub.List(pb.ListRequest(), metadata=old_meta, timeout=3) == pb.ListResponse()
    up = await upload_stream(
        stub, old_meta, "notes/a.md", "hello", consumer="forged-attacker"
    )
    rows = await query(
        api_key_env["settings"].database_url,
        """
        SELECT d.project_id, d.created_by, v.created_by, j.delegation
        FROM kb.ingest_jobs AS j
        JOIN kb.document_versions AS v ON v.id = j.version_id
        JOIN kb.documents AS d ON d.id = v.document_id
        WHERE j.id = %s
        """,
        (up.job_id,),
    )
    assert rows == [("alpha", "verified-alice", "verified-alice", old_tok)]


async def test_two_projects_same_path_all_rpcs_isolated(api_key_env):
    stub = api_key_env["stub"]
    svc_token = api_key_env["settings"].service_token
    cur_priv = api_key_env["cur_priv"]
    db_url = api_key_env["settings"].database_url
    storage_dir = api_key_env["settings"].storage_dir

    async with await psycopg.AsyncConnection.connect(db_url) as db:
        a_doc = await seed_document(db, "docs/shared.md", tags=["ops"], project="alpha")
        a_ver = await seed_version(db, a_doc, [block("alpha secret redis E101")])
        await db.execute(
            """
            INSERT INTO kb.ingest_jobs (id, version_id, state, parent_request_id)
            VALUES ('job-alpha', %s, 'done', 'p-alpha')
            """,
            (a_ver,),
        )
        b_doc = await seed_document(db, "docs/shared.md", tags=["ops"], project="beta")
        b_ver = await seed_version(db, b_doc, [block("beta secret redis E202")])
        await db.execute(
            """
            INSERT INTO kb.ingest_jobs (id, version_id, state, parent_request_id)
            VALUES ('job-beta', %s, 'done', 'p-beta')
            """,
            (b_ver,),
        )
        b_only = await seed_document(db, "docs/beta-only.md", tags=["ops"], project="beta")
        await seed_version(db, b_only, [block("beta only content E303")])

    alpha_full = make_metadata(
        svc_token, mint_token(cur_priv, sub="alice", pid="alpha")
    )
    alpha_no_write = make_metadata(
        svc_token,
        mint_token(
            cur_priv,
            sub="alice-ro",
            pid="alpha",
            acl={
                "read": {"mode": ACL_EXPLICIT, "rules": [{"prefix": "docs/"}]},
                "write": {"mode": ACL_DENY_ALL},
            },
        ),
    )
    alpha_no_read = make_metadata(
        svc_token,
        mint_token(
            cur_priv,
            sub="alice-wo",
            pid="alpha",
            acl={
                "read": {"mode": ACL_DENY_ALL},
                "write": {"mode": ACL_EXPLICIT, "prefixes": ["notes/"]},
            },
        ),
    )

    # Search & Grep & List & Read for alpha see ONLY alpha's document.
    sr = await stub.Search(
        pb.SearchRequest(query="redis", parent_request_id="p-s1"),
        metadata=alpha_full,
        timeout=5,
    )
    assert [(r.chunk.uri, r.chunk.text) for r in sr.results] == [
        ("kb://docs/shared.md", "alpha secret redis E101")
    ]
    gr = await stub.Grep(pb.GrepRequest(pattern="E"), metadata=alpha_full, timeout=5)
    assert [(m.uri, m.line) for m in gr.matches] == [
        ("kb://docs/shared.md", "alpha secret redis E101")
    ]
    lr = await stub.List(pb.ListRequest(prefix="docs/"), metadata=alpha_full, timeout=5)
    assert [d.path for d in lr.documents] == ["docs/shared.md"]
    rr = await stub.Read(
        pb.ReadRequest(uri="kb://docs/shared.md"), metadata=alpha_full, timeout=5
    )
    assert [c.text for c in rr.chunks] == ["alpha secret redis E101"]
    jr = await stub.GetJob(
        pb.GetJobRequest(job_id="job-alpha"), metadata=alpha_full, timeout=5
    )
    assert jr.job_id == "job-alpha"

    # Cross-project Read / GetJob / UpdateTags / DeleteDocument return NOT_FOUND (never leak beta).
    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.Read(
            pb.ReadRequest(uri="kb://docs/beta-only.md"),
            metadata=alpha_full,
            timeout=5,
        )
    assert err.value.code() == grpc.StatusCode.NOT_FOUND

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.GetJob(
            pb.GetJobRequest(job_id="job-beta"), metadata=alpha_full, timeout=5
        )
    assert err.value.code() == grpc.StatusCode.NOT_FOUND

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.UpdateTags(
            pb.UpdateTagsRequest(path="docs/beta-only.md", tags=["hacked"]),
            metadata=alpha_full,
            timeout=5,
        )
    assert err.value.code() == grpc.StatusCode.NOT_FOUND

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.DeleteDocument(
            pb.DeleteDocumentRequest(path="docs/beta-only.md"),
            metadata=alpha_full,
            timeout=5,
        )
    assert err.value.code() == grpc.StatusCode.NOT_FOUND

    # Same-project unauthorized Read (even with wrong version_seq!) & GetJob return PERMISSION_DENIED.
    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.Read(
            pb.ReadRequest(uri="kb://docs/shared.md", version_seq=999),
            metadata=alpha_no_read,
            timeout=5,
        )
    assert err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.GetJob(
            pb.GetJobRequest(job_id="job-alpha"), metadata=alpha_no_read, timeout=5
        )
    assert err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    # Unauthorized write RPCs fail with PERMISSION_DENIED and leave disk & DB untouched.
    before_files = set(storage_dir.iterdir())
    with pytest.raises(grpc.aio.AioRpcError) as err:
        await upload_stream(stub, alpha_no_write, "docs/shared.md", "overwritten")
    assert err.value.code() == grpc.StatusCode.PERMISSION_DENIED
    assert set(storage_dir.iterdir()) == before_files

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.UpdateTags(
            pb.UpdateTagsRequest(path="docs/shared.md", tags=["hacked"]),
            metadata=alpha_no_write,
            timeout=5,
        )
    assert err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.DeleteDocument(
            pb.DeleteDocumentRequest(path="docs/shared.md"),
            metadata=alpha_no_write,
            timeout=5,
        )
    assert err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    # Mutating alpha's shared.md must NOT affect beta's shared.md!
    await stub.UpdateTags(
        pb.UpdateTagsRequest(path="docs/shared.md", tags=["alpha-updated"]),
        metadata=alpha_full,
        timeout=5,
    )
    await stub.DeleteDocument(
        pb.DeleteDocumentRequest(path="docs/shared.md"),
        metadata=alpha_full,
        timeout=5,
    )
    beta_rows = await query(
        db_url,
        "SELECT path, tags, deleted_at FROM kb.documents WHERE project_id = 'beta' ORDER BY path",
    )
    assert beta_rows == [
        ("docs/beta-only.md", ["ops"], None),
        ("docs/shared.md", ["ops"], None),
    ]


async def test_explicit_acl_paired_rules_empty_intersection_and_no_directory_leak(
    api_key_env,
):
    stub = api_key_env["stub"]
    svc_token = api_key_env["settings"].service_token
    cur_priv = api_key_env["cur_priv"]
    db_url = api_key_env["settings"].database_url
    gateway = api_key_env["gateway"]

    async with await psycopg.AsyncConnection.connect(db_url) as db:
        fixtures = [
            ("docs/a.md", ["ops"], "redis token alpha"),
            ("docs/b.md", ["sre"], "redis token cross-pair-1"),
            ("runbooks/c.md", ["sre"], "redis token runbook"),
            ("runbooks/d.md", ["ops"], "redis token cross-pair-2"),
            ("docs-secret/e.md", ["ops"], "redis token prefix-traversal"),
            ("docs/hidden/secret.md", ["private"], "redis token hidden-dir"),
            ("docs/visible/ok.md", ["ops"], "redis token visible-dir"),
            ("exact", ["ops"], "redis token exact-file"),
            ("exact-sibling", ["ops"], "redis token exact-sibling"),
            ("exact/child.md", ["ops"], "redis token exact-child"),
        ]
        for path, tags, body in fixtures:
            doc = await seed_document(db, path, tags=tags, project="alpha")
            await seed_version(db, doc, [block(body)])

    paired_meta = make_metadata(
        svc_token,
        mint_token(
            cur_priv,
            sub="alice",
            pid="alpha",
            acl={
                "read": {
                    "mode": ACL_EXPLICIT,
                    "rules": [
                        {"prefix": "docs/", "tags": ["ops"]},
                        {"prefix": "runbooks/", "tags": ["sre"]},
                    ],
                },
                "write": {"mode": ACL_EXPLICIT, "prefixes": ["notes/", "single.md"]},
            },
        ),
    )

    # Search returns ONLY docs/* with ops OR runbooks/* with sre; no cross-pairing, no prefix traversal.
    sr = await stub.Search(
        pb.SearchRequest(query="redis", parent_request_id="p-paired"),
        metadata=paired_meta,
        timeout=5,
    )
    assert {r.chunk.uri for r in sr.results} == {
        "kb://docs/a.md",
        "kb://docs/visible/ok.md",
        "kb://runbooks/c.md",
    }

    # Empty intersection between grant tags ({ops, sre}) and requested tags ({finance}) MUST return empty!
    sr_empty = await stub.Search(
        pb.SearchRequest(query="redis", tags=["finance"], parent_request_id="p-empty"),
        metadata=paired_meta,
        timeout=5,
    )
    assert list(sr_empty.results) == []
    lr_empty = await stub.List(
        pb.ListRequest(tags=["finance"]), metadata=paired_meta, timeout=5
    )
    assert list(lr_empty.directories) == []
    assert list(lr_empty.documents) == []

    # List must NOT leak invisible subdirectory names (docs-secret/ or docs/hidden/).
    root_list = await stub.List(pb.ListRequest(), metadata=paired_meta, timeout=5)
    assert list(root_list.directories) == ["docs/", "runbooks/"]
    docs_list = await stub.List(
        pb.ListRequest(prefix="docs/"), metadata=paired_meta, timeout=5
    )
    assert list(docs_list.directories) == ["docs/visible/"]
    assert [d.path for d in docs_list.documents] == ["docs/a.md"]

    # Grep respects the same explicit paired ACL.
    gr = await stub.Grep(
        pb.GrepRequest(pattern="redis token"), metadata=paired_meta, timeout=5
    )
    assert {m.uri for m in gr.matches} == {
        "kb://docs/a.md",
        "kb://docs/visible/ok.md",
        "kb://runbooks/c.md",
    }

    # Exact prefix (without trailing "/") matches ONLY exact path, not sibling or child.
    exact_meta = make_metadata(
        svc_token,
        mint_token(
            cur_priv,
            sub="alice",
            pid="alpha",
            acl={
                "read": {"mode": ACL_EXPLICIT, "rules": [{"prefix": "exact"}]},
                "write": {"mode": ACL_EXPLICIT, "prefixes": ["single.md"]},
            },
        ),
    )
    exact_grep = await stub.Grep(
        pb.GrepRequest(pattern="redis token"), metadata=exact_meta, timeout=5
    )
    assert [m.uri for m in exact_grep.matches] == ["kb://exact"]

    # Write prefix boundary checks: "notes/" allows "notes/a.md", rejects "notes-secret/a.md";
    # "single.md" allows "single.md", rejects "single.md.bak" and "single.md/x.md".
    for forbidden in ("notes-secret/a.md", "single.md.bak", "single.md/x.md"):
        with pytest.raises(grpc.aio.AioRpcError) as err:
            await upload_stream(stub, paired_meta, forbidden, "nope")
        assert err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    ok_dir = await upload_stream(stub, paired_meta, "notes/allowed.md", "yes")
    ok_exact = await upload_stream(stub, paired_meta, "single.md", "yes")
    # Write-only caller can GetJob for their written path even without read ACL.
    assert (
        await stub.GetJob(
            pb.GetJobRequest(job_id=ok_dir.job_id), metadata=paired_meta, timeout=5
        )
    ).job_id == ok_dir.job_id
    assert (
        await stub.GetJob(
            pb.GetJobRequest(job_id=ok_exact.job_id), metadata=paired_meta, timeout=5
        )
    ).job_id == ok_exact.job_id

    # deny_all Search returns empty WITHOUT calling embedding callback!
    before_embed_calls = len(gateway.requests)
    deny_meta = make_metadata(
        svc_token,
        mint_token(
            cur_priv,
            sub="denied",
            pid="alpha",
            acl={
                "read": {"mode": ACL_DENY_ALL},
                "write": {"mode": ACL_DENY_ALL},
            },
        ),
    )
    sr_deny = await stub.Search(
        pb.SearchRequest(query="redis", parent_request_id="p-deny"),
        metadata=deny_meta,
        timeout=5,
    )
    assert list(sr_deny.results) == []
    assert len(gateway.requests) == before_embed_calls
    assert await stub.List(pb.ListRequest(), metadata=deny_meta, timeout=5) == pb.ListResponse()
    assert (
        await stub.Grep(pb.GrepRequest(pattern="redis"), metadata=deny_meta, timeout=5)
        == pb.GrepResponse()
    )


async def test_overwrite_pending_preserves_active_tags_and_deleted_at(
    settings, client, database_url
):
    path = "notes/isolated.md"
    uri = f"kb://{path}"

    async def do_upload(body: bytes | str, tags=(), parent="p"):
        data = body.encode() if isinstance(body, str) else body
        resp = await client(
            "CreateDocument",
            iter(
                (
                    pb.CreateDocumentRequest(
                        metadata=pb.CreateDocumentMetadata(
                            path=path, tags=tags, parent_request_id=parent
                        )
                    ),
                    pb.CreateDocumentRequest(data=data),
                )
            ),
        )
        return resp.job_id

    async def run_one_job():
        async with httpx.AsyncClient(trust_env=False) as http_client:
            w = Worker(settings, Embeddings(http_client, settings))
            job = await w.jobs.claim()
            assert job is not None
            await w.ingest(job)
            return job

    j1 = await do_upload("first content", tags=["v1"], parent="p1")
    await run_one_job()
    assert (await client("GetJob", pb.GetJobRequest(job_id=j1))).state == DONE

    # Overwrite v2 with tags=["v2"] — BEFORE worker processes it (pending!).
    j2 = await do_upload(b"\xff\xfe", tags=["v2"], parent="p2")
    (doc,) = (await client("List", pb.ListRequest(prefix="notes/"))).documents
    assert list(doc.tags) == ["v1"]
    assert doc.active_version_seq == 1
    assert doc.latest_version_seq == 2
    assert (
        await client("Read", pb.ReadRequest(uri=uri))
    ).chunks[0].text == "first content"
    # Even after v2 FAILS, active tags MUST remain ["v1"]!
    await run_one_job()
    assert (await client("GetJob", pb.GetJobRequest(job_id=j2))).state == FAILED
    (doc,) = (await client("List", pb.ListRequest(prefix="notes/"))).documents
    assert list(doc.tags) == ["v1"]

    # Overwrite v3 with new tags=["v3"]: stays ["v1"] while pending, switches to ["v3"] on publish!
    j3 = await do_upload("third content", tags=["v3"], parent="p3")
    (doc,) = (await client("List", pb.ListRequest(prefix="notes/"))).documents
    assert list(doc.tags) == ["v1"]
    await run_one_job()
    assert (await client("GetJob", pb.GetJobRequest(job_id=j3))).state == DONE
    (doc,) = (await client("List", pb.ListRequest(prefix="notes/"))).documents
    assert list(doc.tags) == ["v3"]
    assert doc.active_version_seq == 3
    assert (
        await client("Read", pb.ReadRequest(uri=uri))
    ).chunks[0].text == "third content"

    # Overwrite v4 with EMPTY tags=[]: preserves old tags=["v3"] on publish!
    j4 = await do_upload("fourth content", tags=[], parent="p4")
    await run_one_job()
    assert (await client("GetJob", pb.GetJobRequest(job_id=j4))).state == DONE
    (doc,) = (await client("List", pb.ListRequest(prefix="notes/"))).documents
    assert list(doc.tags) == ["v3"]
    assert doc.active_version_seq == 4

    # Soft-delete, then re-upload corrupted v5 (pending -> failed): stays soft-deleted throughout!
    await client("DeleteDocument", pb.DeleteDocumentRequest(path=path))
    j5 = await do_upload(b"\xff\xfe", tags=["should-not-apply"], parent="p5")
    assert list((await client("List", pb.ListRequest(prefix="notes/"))).documents) == []
    with pytest.raises(grpc.aio.AioRpcError) as err:
        await client("Read", pb.ReadRequest(uri=uri))
    assert err.value.code() == grpc.StatusCode.NOT_FOUND
    await run_one_job()
    assert (await client("GetJob", pb.GetJobRequest(job_id=j5))).state == FAILED
    assert list((await client("List", pb.ListRequest(prefix="notes/"))).documents) == []
    assert await query(
        database_url,
        "SELECT tags, deleted_at IS NOT NULL FROM kb.documents WHERE path = %s",
        (path,),
    ) == [(["v3"], True)]

    # Re-upload SAME content as active v4 with empty tags: stays deleted while pending,
    # then atomically restores with old tags=["v3"] via skip_duplicate!
    j6 = await do_upload("fourth content", tags=[], parent="p6")
    assert list((await client("List", pb.ListRequest(prefix="notes/"))).documents) == []
    await run_one_job()
    assert (await client("GetJob", pb.GetJobRequest(job_id=j6))).state == DONE
    assert (await version(database_url, j6))[0] == "skipped"
    (doc,) = (await client("List", pb.ListRequest(prefix="notes/"))).documents
    assert list(doc.tags) == ["v3"]
    assert (
        await client("Read", pb.ReadRequest(uri=uri))
    ).chunks[0].text == "fourth content"


@pytest.mark.parametrize(
    ("http_status", "expected_search_code"),
    [
        (401, grpc.StatusCode.UNAUTHENTICATED),
        (403, grpc.StatusCode.PERMISSION_DENIED),
    ],
)
async def test_delegated_callback_401_403_terminates_immediately_without_retry(
    api_key_env, http_status, expected_search_code
):
    stub = api_key_env["stub"]
    api_settings = api_key_env["settings"]
    cur_priv = api_key_env["cur_priv"]
    gateway = api_key_env["gateway"]

    tok = mint_token(
        cur_priv,
        sub="alice",
        pid="alpha",
        rid="p-cb",
        caps=["embed-default"],
    )
    meta = make_metadata(api_settings.service_token, tok)

    # 1. Search callback sends X-On-Behalf-Of and maps 401/403 immediately.
    gateway.respond = lambda _body: (http_status, {}, {"error": {"code": "rejected"}})
    with pytest.raises(grpc.aio.AioRpcError) as err:
        await stub.Search(
            pb.SearchRequest(query="redis", parent_request_id="p-cb"),
            metadata=meta,
            timeout=5,
        )
    assert err.value.code() == expected_search_code
    assert len(gateway.requests) == 1
    assert gateway.requests[0][1]["X-On-Behalf-Of"] == tok
    assert tok not in (err.value.details() or "")

    # 2. Worker ingest callback sends X-On-Behalf-Of and marks job failed on tries=1 (no retry).
    up = await upload_stream(stub, meta, "notes/revoked.md", "some text", parent="p-cb")
    async with httpx.AsyncClient(trust_env=False) as http_client:
        w = Worker(api_settings, Embeddings(http_client, api_settings))
        job = await w.jobs.claim()
        assert job is not None
        assert job.delegation == tok
        assert tok not in repr(job)
        await w.ingest(job)
        # No second claim (job is already terminal failed, not re-queued for retry).
        assert await w.jobs.claim() is None

    status = await stub.GetJob(
        pb.GetJobRequest(job_id=up.job_id), metadata=meta, timeout=5
    )
    assert status.state == FAILED
    assert "resubmit" in status.error.lower()
    assert str(http_status) in status.error
    assert tok not in status.error
    assert (await version(api_settings.database_url, up.job_id))[:2] == ("failed", 1)
    assert len(gateway.requests) == 2
    assert gateway.requests[1][1]["X-On-Behalf-Of"] == tok


async def test_rerank_window_acl_narrowing_drops_candidates(api_key_env):
    stub = api_key_env["stub"]
    api_settings = api_key_env["settings"]
    cur_priv = api_key_env["cur_priv"]
    gateway = api_key_env["gateway"]

    async with await psycopg.AsyncConnection.connect(api_settings.database_url) as db:
        document = await seed_document(db, "docs/a.md", tags=["ops"], project="alpha")
        await seed_version(db, document, [block("redis recovery")], model="old")

    tok = mint_token(
        cur_priv,
        sub="alice",
        pid="alpha",
        rid="p-acl",
        acl={
            "read": {
                "mode": ACL_EXPLICIT,
                "rules": [{"prefix": "docs/", "tags": ["ops"]}],
            },
            "write": {"mode": ACL_EXPLICIT, "prefixes": ["notes/"]},
        },
    )
    meta = make_metadata(api_settings.service_token, tok)

    def narrow_tags(body):
        # Retagging between the two short transactions removes the read grant.
        with closing(psycopg.connect(api_settings.database_url)) as db:
            db.execute(
                "UPDATE kb.documents SET tags = ARRAY['archived'] WHERE id = %s",
                (document,),
            )
            db.commit()
        return gateway.ranking(0)(body)

    gateway.rerank_respond = narrow_tags
    result = await stub.Search(
        pb.SearchRequest(query="redis recovery", parent_request_id="p-acl"),
        metadata=meta,
        timeout=5,
    )
    assert list(result.results) == []
    assert result.reranked and result.diagnostics.reranked
    assert result.diagnostics.fused_hits == 1
    path, headers, body = gateway.requests[-1]
    assert path == "/v1/rerank"
    assert headers["X-Parent-Request-Id"] == "p-acl"
    assert headers["X-On-Behalf-Of"] == tok
    assert body["documents"] == ["Recovery\nredis recovery"]


async def test_read_outline_enforces_acl_and_project_isolation(api_key_env):
    stub = api_key_env["stub"]
    api_settings = api_key_env["settings"]
    cur_priv = api_key_env["cur_priv"]

    async with await psycopg.AsyncConnection.connect(api_settings.database_url) as db:
        alpha_doc = await seed_document(
            db, "docs/guide.md", tags=["ops"], project="alpha"
        )
        await seed_version(
            db,
            alpha_doc,
            [
                block("a", heading="Section A"),
                block("b", heading="Section B"),
            ],
        )

    allowed_tok = mint_token(
        cur_priv,
        sub="alice",
        pid="alpha",
        rid="p-outline-ok",
        acl={
            "read": {
                "mode": ACL_EXPLICIT,
                "rules": [{"prefix": "docs/", "tags": ["ops"]}],
            },
            "write": {"mode": ACL_DENY_ALL},
        },
    )
    ok_res = await stub.Read(
        pb.ReadRequest(uri="kb://docs/guide.md", outline=True),
        metadata=make_metadata(api_settings.service_token, allowed_tok),
        timeout=5,
    )
    assert [(e.heading_path, e.chunk_start, e.chunk_end) for e in ok_res.outline] == [
        ("Section A", 0, 0),
        ("Section B", 1, 1),
    ]

    denied_tok = mint_token(
        cur_priv,
        sub="bob",
        pid="alpha",
        rid="p-outline-deny",
        acl={
            "read": {
                "mode": ACL_EXPLICIT,
                "rules": [{"prefix": "docs/", "tags": ["finance"]}],
            },
            "write": {"mode": ACL_DENY_ALL},
        },
    )
    with pytest.raises(grpc.aio.AioRpcError) as denied_err:
        await stub.Read(
            pb.ReadRequest(uri="kb://docs/guide.md", outline=True),
            metadata=make_metadata(api_settings.service_token, denied_tok),
            timeout=5,
        )
    assert denied_err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    other_proj_tok = mint_token(
        cur_priv,
        sub="carol",
        pid="beta",
        rid="p-outline-beta",
        acl={"read": {"mode": ACL_UNRESTRICTED}, "write": {"mode": ACL_DENY_ALL}},
    )
    with pytest.raises(grpc.aio.AioRpcError) as other_err:
        await stub.Read(
            pb.ReadRequest(uri="kb://docs/guide.md", outline=True),
            metadata=make_metadata(api_settings.service_token, other_proj_tok),
            timeout=5,
        )
    assert other_err.value.code() == grpc.StatusCode.NOT_FOUND

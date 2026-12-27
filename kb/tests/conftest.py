import asyncio
import json
import os
import subprocess
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import grpc
import jwt
import psycopg
import pymupdf
import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519
from knowledge.v1 import knowledge_pb2_grpc

from kb_service.auth import ACL_UNRESTRICTED, DELEGATION_METADATA_KEY
from kb_service.config import Settings
from kb_service.server import create_server
from kb_service.worker import run_workers

KB_ROOT = Path(__file__).resolve().parents[1]
POSTGRES_IMAGE = "paradedb/paradedb:v0.26.0-pg17"
TOKEN = "kb-integration-test"


@pytest.fixture
def make_pdf():
    def generate(*, with_text=True, with_scan=True):
        with pymupdf.open() as pdf:
            if with_text:
                page = pdf.new_page()
                page.insert_text((72, 72), "Runbook", fontsize=24)
                page.insert_text((72, 110), "Cache", fontsize=16)
                page.insert_text((72, 140), "Watch memory usage.")
                for y in (158, 180, 202):
                    page.draw_line((72, y), (248, y))
                for x in (72, 160, 248):
                    page.draw_line((x, 158), (x, 202))
                for x, y, text in (
                    (78, 173, "Metric"),
                    (166, 173, "Value"),
                    (78, 195, "Memory"),
                    (166, 195, "80%"),
                ):
                    page.insert_text((x, y), text)
            if with_scan:
                page = pdf.new_page()
                image = pymupdf.Pixmap(
                    pymupdf.csGRAY, pymupdf.IRect(0, 0, 32, 32), False
                )
                image.clear_with(120)
                page.insert_image(pymupdf.Rect(72, 72, 300, 300), pixmap=image)
            if with_text:
                page = pdf.new_page()
                page.insert_text((72, 72), "Recovery", fontsize=16)
                page.insert_text((72, 102), "Run the diagnostic first.")
                page.insert_text((72, 130), "redis-cli info", fontname="cour")
            return pdf.tobytes()

    return generate


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def migrate(url, *command):
    subprocess.run(
        [
            "goose",
            "-dir",
            str(KB_ROOT / "migrations"),
            "-table",
            "public.goose_version_kb",
            "postgres",
            *command,
        ],
        env={**os.environ, "GOOSE_DBSTRING": url},
        check=True,
    )


@pytest.fixture(scope="session")
def database_url():
    container = docker(
        "run",
        "--detach",
        "--rm",
        "--publish",
        "127.0.0.1::5432",
        "--env",
        "POSTGRES_USER=capgate",
        "--env",
        "POSTGRES_PASSWORD=capgate",
        "--env",
        "POSTGRES_DB=capgate",
        POSTGRES_IMAGE,
        "postgres",
        "-c",
        "fsync=off",
        "-c",
        "synchronous_commit=off",
        "-c",
        "full_page_writes=off",
    )
    try:
        address = docker("port", container, "5432/tcp")
        url = f"postgresql://capgate:capgate@{address}/capgate?sslmode=disable"
        deadline = time.monotonic() + 60
        while True:
            try:
                with closing(psycopg.connect(url, connect_timeout=2)):
                    break
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    pytest.fail(f"ParadeDB did not start:\n{docker('logs', container)}")
                time.sleep(0.25)

        migrate(url, "up")
        yield url
    finally:
        docker("stop", container)


class FakeGateway:
    """Embedding and rerank callbacks served from one test HTTP server.

    ``respond`` keeps answering /v1/embeddings and ``rerank_respond`` answers
    /v1/rerank, which defaults to the 404 a gateway without the capability
    returns, so searches degrade to the fused order unless a test opts in.
    """

    def __init__(self):
        self.requests = []
        self.respond = self.success
        self.rerank_respond = self.unconfigured

    @staticmethod
    def success(body, dimensions=1024):
        return (
            200,
            {},
            {
                "model": "BAAI/bge-m3",
                "data": [
                    {"index": index, "embedding": [1] + [0] * (dimensions - 1)}
                    for index in reversed(range(len(body["input"])))
                ],
            },
        )

    @staticmethod
    def unconfigured(_body):
        return 404, {}, {"error": {"code": "model_not_found"}}

    @staticmethod
    def ranking(*indexes):
        """Answer /v1/rerank with descending scores in the given order."""

        def respond(body):
            return (
                200,
                {},
                {
                    "results": [
                        {"index": index, "relevance_score": 1 - 0.1 * rank}
                        for rank, index in enumerate(indexes)
                    ]
                },
            )

        return respond


@pytest.fixture
def gateway():
    gateway = FakeGateway()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            gateway.requests.append((self.path, self.headers, body))
            respond = (
                gateway.rerank_respond if self.path == "/v1/rerank" else gateway.respond
            )
            status, headers, result = respond(body)
            data = (
                result.encode()
                if isinstance(result, str)
                else result
                if isinstance(result, bytes)
                else json.dumps(result).encode()
            )
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        gateway.url = f"http://127.0.0.1:{http.server_port}"
        thread = Thread(target=http.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield gateway
        finally:
            http.shutdown()
            thread.join()


@pytest.fixture(scope="session")
def delegation_keypair():
    priv = ed25519.Ed25519PrivateKey.generate()
    return priv, priv.public_key()


@pytest.fixture
async def settings(database_url, tmp_path, gateway, delegation_keypair):
    _, pub = delegation_keypair
    async with await psycopg.AsyncConnection.connect(database_url) as db:
        await db.execute(
            "TRUNCATE kb.chunks, kb.ingest_jobs, kb.document_versions, kb.documents"
        )
    return Settings(
        database_url,
        TOKEN,
        tmp_path,
        gateway.url,
        "127.0.0.1:0",
        delegation_public_keys={"k1": pub},
        embedding_model="BAAI/bge-m3",
    )


@pytest.fixture
async def start_workers(settings):
    tasks = []

    def start():
        tasks.append(asyncio.create_task(run_workers(settings)))

    yield start
    for task in tasks:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


@pytest.fixture
async def channel(settings):
    server = create_server(settings)
    port = server.add_insecure_port(settings.listen)
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as connection:
            yield connection
    finally:
        await server.stop(grace=None)


@pytest.fixture
def knowledge(channel):
    return knowledge_pb2_grpc.KnowledgeStub(channel)


@pytest.fixture
def authorization(delegation_keypair):
    priv, _ = delegation_keypair
    token = jwt.encode(
        {
            "iss": "capgate",
            "aud": "svc:kb",
            "sub": "me",
            "pid": "default",
            "rid": "req-test",
            "tid": "trace-test",
            "acl": {
                "read": {"mode": ACL_UNRESTRICTED},
                "write": {"mode": ACL_UNRESTRICTED},
            },
            "caps": ["embed-default", "rerank-default"],
            "perm_ver": {"consumer": 1, "plan": 1},
            "exp": int(time.time()) + 3600,
        },
        priv,
        algorithm="EdDSA",
        headers={"typ": "JWT", "kid": "k1"},
    )
    return (
        ("authorization", f"Bearer {TOKEN}"),
        (DELEGATION_METADATA_KEY, token),
    )


@pytest.fixture
def client(knowledge, authorization):
    async def call(method, request):
        return await getattr(knowledge, method)(
            request, metadata=authorization, timeout=5
        )

    return call

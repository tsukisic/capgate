import os
import subprocess
import time
from contextlib import closing
from pathlib import Path

import grpc
import psycopg
import pytest
from knowledge.v1 import knowledge_pb2_grpc

from kb_service.config import Settings
from kb_service.server import create_server

KB_ROOT = Path(__file__).resolve().parents[1]
POSTGRES_IMAGE = "paradedb/paradedb:v0.26.0-pg17"
TOKEN = "kb-integration-test"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


@pytest.fixture(scope="session")
def database_url():
    container = docker(
        "run",
        "--detach",
        "--rm",
        "--publish",
        "127.0.0.1::5432",
        "--env",
        "POSTGRES_USER=gw",
        "--env",
        "POSTGRES_PASSWORD=gw",
        "--env",
        "POSTGRES_DB=gw",
        POSTGRES_IMAGE,
    )
    try:
        address = docker("port", container, "5432/tcp")
        url = f"postgresql://gw:gw@{address}/gw?sslmode=disable"
        deadline = time.monotonic() + 60
        while True:
            try:
                with closing(psycopg.connect(url, connect_timeout=2)):
                    break
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    pytest.fail(f"ParadeDB did not start:\n{docker('logs', container)}")
                time.sleep(0.25)

        subprocess.run(
            [
                "goose",
                "-dir",
                str(KB_ROOT / "migrations"),
                "-table",
                "public.goose_version_kb",
                "postgres",
                "up",
            ],
            env={**os.environ, "GOOSE_DBSTRING": url},
            check=True,
        )
        yield url
    finally:
        docker("stop", container)


@pytest.fixture
async def channel(database_url, tmp_path):
    settings = Settings(
        database_url, TOKEN, tmp_path, "http://127.0.0.1:8080", "127.0.0.1:0"
    )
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
def authorization():
    return (("authorization", f"Bearer {TOKEN}"),)

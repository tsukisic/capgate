import json
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from kb_service.chunks import Chunk
from kb_service.config import DEFAULT_EMBED_MAX_BATCH, Settings
from kb_service.embeddings import DIMENSIONS, EmbeddingError, Embeddings, batches


def _seed_env(monkeypatch, tmp_path: Path) -> None:
    pub = ed25519.Ed25519PrivateKey.generate().public_key()
    pub_pem = pub.public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()
    monkeypatch.setenv("KB_DATABASE_URL", "postgresql://capgate:capgate@127.0.0.1:5432/capgate")
    monkeypatch.setenv("KB_SERVICE_TOKEN", "service-token")
    monkeypatch.setenv("KB_STORAGE_DIR", str(tmp_path))
    monkeypatch.setenv("KB_GATEWAY_URL", "http://127.0.0.1:8080")
    monkeypatch.setenv("KB_DELEGATION_PUBLIC_KEYS", json.dumps({"k1": pub_pem}))


def test_embed_max_batch_env_default_and_override(monkeypatch, tmp_path):
    _seed_env(monkeypatch, tmp_path)
    monkeypatch.delenv("KB_EMBED_MAX_BATCH", raising=False)
    assert Settings.from_env().embed_max_batch == DEFAULT_EMBED_MAX_BATCH == 64

    monkeypatch.setenv("KB_EMBED_MAX_BATCH", "8")
    assert Settings.from_env().embed_max_batch == 8


@pytest.mark.parametrize("raw", ["0", "-1", "abc", ""])
def test_embed_max_batch_env_rejects_invalid_values(monkeypatch, tmp_path, raw):
    _seed_env(monkeypatch, tmp_path)
    monkeypatch.setenv("KB_EMBED_MAX_BATCH", raw)
    with pytest.raises(SystemExit, match="KB_EMBED_MAX_BATCH"):
        Settings.from_env()


def test_batches_respects_custom_max_batch_and_validates():
    chunks = [
        Chunk(ord=i, heading_path="", text=f"chunk {i}", page_start=None, page_end=None)
        for i in range(10)
    ]
    counts = [count for _, count in batches(chunks, "doc", max_batch=4)]
    assert counts == [4, 4, 2]

    with pytest.raises(ValueError, match="max_batch"):
        list(batches(chunks, "doc", max_batch=0))


async def test_embeddings_embed_uses_settings_embed_max_batch(tmp_path):
    seen_batch_sizes: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        count = len(payload["input"])
        seen_batch_sizes.append(count)
        return httpx.Response(
            200,
            json={
                "model": "baai/bge-m3",
                "data": [
                    {"index": i, "embedding": [1.0] + [0.0] * (DIMENSIONS - 1)}
                    for i in range(count)
                ],
            },
        )

    settings = Settings(
        database_url="postgresql://capgate:capgate@127.0.0.1:5432/capgate",
        service_token="service-token",
        storage_dir=tmp_path,
        gateway_url="http://gateway.test",
        listen="127.0.0.1:0",
        embed_max_batch=3,
    )
    chunks = [
        Chunk(ord=i, heading_path="", text=f"chunk {i}", page_start=None, page_end=None)
        for i in range(7)
    ]
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        model, vectors = await Embeddings(client, settings).embed(
            chunks, "doc", "parent-1"
        )
    assert model == "baai/bge-m3"
    assert len(vectors) == 7
    assert seen_batch_sizes == [3, 3, 1]


async def test_embeddings_canonical_model_header_pins_aliases_and_detects_drift(
    tmp_path,
):
    settings = Settings(
        database_url="postgresql://capgate:capgate@127.0.0.1:5432/capgate",
        service_token="service-token",
        storage_dir=tmp_path,
        gateway_url="http://gateway.test",
        listen="127.0.0.1:0",
        embed_max_batch=1,
    )
    chunks = [
        Chunk(ord=i, heading_path="", text=f"c{i}", page_start=None, page_end=None)
        for i in range(2)
    ]

    def transport(pairs: list[tuple[str, str]]) -> httpx.MockTransport:
        it = iter(pairs)

        def handler(_: httpx.Request) -> httpx.Response:
            body_model, header_model = next(it)
            vec = [1.0] + [0.0] * (DIMENSIONS - 1)
            return httpx.Response(
                200,
                headers={"X-CapGate-Upstream-Model": header_model},
                json={"model": body_model, "data": [{"index": 0, "embedding": vec}]},
            )

        return httpx.MockTransport(handler)

    same = [("parasail-bge-m3", "baai/bge-m3"), ("BAAI/bge-m3", "baai/bge-m3")]
    async with httpx.AsyncClient(transport=transport(same)) as client:
        model, vectors = await Embeddings(client, settings).embed(chunks, "d", "p1")
    assert model == "baai/bge-m3" and len(vectors) == 2

    drift = [
        ("parasail-bge-m3", "baai/bge-m3"),
        ("BAAI/bge-m3", "intfloat/multilingual-e5-large"),
    ]
    async with httpx.AsyncClient(transport=transport(drift)) as client:
        with pytest.raises(
            EmbeddingError, match="embedding model changed between batches"
        ):
            await Embeddings(client, settings).embed(chunks, "d", "p2")

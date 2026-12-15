import asyncio
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx

from .chunks import Chunk
from .config import DEFAULT_EMBED_MAX_BATCH, Settings, authorization

DIMENSIONS = 1024
MAX_BATCH = DEFAULT_EMBED_MAX_BATCH
MAX_BODY_BYTES = 2 * 1024 * 1024
MAX_429_RETRIES = 2
MAX_INLINE_DELAY = 30
MAX_FLOAT32 = 3.4028234663852886e38
BODY_PREFIX = b'{"model":"embed-default","input":['
BODY_SUFFIX = b"]}"


class EmbeddingError(Exception):
    def __init__(
        self,
        message: str,
        *,
        retryable: bool = False,
        retry_after: float = 0,
        busy: bool = False,
        status_code: int | None = None,
    ):
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after
        self.busy = busy
        self.status_code = status_code


class QueryTooLarge(EmbeddingError):
    pass


def batches(
    chunks: list[Chunk], title: str, max_batch: int = MAX_BATCH
) -> Iterator[tuple[bytes, int]]:
    if max_batch < 1:
        raise ValueError("max_batch must be >= 1")
    encoded: list[bytes] = []
    base_size = len(BODY_PREFIX) + len(BODY_SUFFIX)
    size = base_size
    for chunk in chunks:
        item = json.dumps(chunk.embedding_input(title), ensure_ascii=False).encode()
        if base_size + len(item) > MAX_BODY_BYTES:
            raise EmbeddingError(
                f"chunk {chunk.ord} exceeds the embedding request limit"
            )
        if (
            len(encoded) == max_batch
            or size + len(item) + bool(encoded) > MAX_BODY_BYTES
        ):
            yield BODY_PREFIX + b",".join(encoded) + BODY_SUFFIX, len(encoded)
            encoded = []
            size = base_size
        size += len(item) + bool(encoded)
        encoded.append(item)
    if encoded:
        yield BODY_PREFIX + b",".join(encoded) + BODY_SUFFIX, len(encoded)


def retry_delay(value: str, attempt: int) -> float:
    try:
        delay = int(value)
    except ValueError:
        try:
            when = parsedate_to_datetime(value)
            if when.tzinfo is None:
                when = when.replace(tzinfo=UTC)
            delay = (when - datetime.now(UTC)).total_seconds()
        except (ValueError, OverflowError):
            return 2**attempt
    return max(0, min(delay, 86400))


def decode_response(
    response: httpx.Response, count: int
) -> tuple[str, list[list[float]]]:
    try:
        payload = response.json()
        model = payload["model"]
        data = payload["data"]
        if not isinstance(model, str) or not model.strip() or "\0" in model:
            raise ValueError
        if not isinstance(data, list) or len(data) != count:
            raise ValueError
        by_index = {}
        for item in data:
            index, vector = item["index"], item["embedding"]
            if type(index) is not int or not 0 <= index < count or index in by_index:
                raise ValueError
            if not isinstance(vector, list):
                raise TypeError
            if len(vector) != DIMENSIONS:
                raise EmbeddingError(
                    f"embedding dimension mismatch: expected {DIMENSIONS}, got {len(vector)}"
                )
            if any(
                type(number) not in (int, float)
                or not -MAX_FLOAT32 <= number <= MAX_FLOAT32
                for number in vector
            ):
                raise ValueError
            by_index[index] = vector
    except (KeyError, TypeError, ValueError) as error:
        raise EmbeddingError("invalid embedding response") from error
    canonical = response.headers.get("X-CapGate-Upstream-Model", "").strip()
    if canonical and "\0" not in canonical:
        model = canonical
    return model, [by_index[index] for index in range(count)]


class Embeddings:
    def __init__(self, client: httpx.AsyncClient, settings: Settings):
        if settings.embed_max_batch < 1:
            raise ValueError("embed_max_batch must be >= 1")
        self.client = client
        self.url = settings.gateway_url.rstrip("/") + "/v1/embeddings"
        self.auth = authorization(settings.service_token)
        self.max_batch = settings.embed_max_batch

    async def request(
        self,
        body: bytes,
        parent_request_id: str,
        *,
        deadline: float | None = None,
        delegation_token: str | None = None,
    ) -> httpx.Response:
        headers = {
            "Authorization": self.auth,
            "Content-Type": "application/json",
            "X-Parent-Request-Id": parent_request_id,
        }
        if delegation_token:
            headers["X-On-Behalf-Of"] = delegation_token
        for attempt in range(MAX_429_RETRIES + 1):
            try:
                # Search owns the absolute timeout, including backoff and SQL.
                # Worker batches retain an independent HTTP timeout per attempt.
                async with asyncio.timeout(30 if deadline is None else None):
                    response = await self.client.post(
                        self.url, content=body, headers=headers
                    )
            except (httpx.RequestError, TimeoutError) as error:
                raise EmbeddingError(
                    "embedding request failed", retryable=True
                ) from error
            status = response.status_code
            if status in (401, 403):
                raise EmbeddingError(
                    f"delegated embedding rejected (HTTP {status}); resubmit the document after restoring permissions",
                    retryable=False,
                    status_code=status,
                )
            if status != 429:
                if not response.is_success:
                    raise EmbeddingError(
                        f"embedding HTTP {status}",
                        retryable=status >= 500,
                        status_code=status,
                    )
                return response
            delay = retry_delay(response.headers.get("Retry-After", ""), attempt)
            if attempt == MAX_429_RETRIES or (
                deadline is None and delay > MAX_INLINE_DELAY
            ):
                raise EmbeddingError(
                    "embedding HTTP 429",
                    retryable=True,
                    retry_after=delay,
                    busy=True,
                    status_code=429,
                )
            await asyncio.sleep(delay)
        raise AssertionError("429 retry budget exhausted")

    async def query(
        self,
        text: str,
        parent_request_id: str,
        deadline: float,
        *,
        delegation_token: str | None = None,
    ) -> tuple[str, str | None]:
        body = BODY_PREFIX + json.dumps(text, ensure_ascii=False).encode() + BODY_SUFFIX
        if len(body) > MAX_BODY_BYTES:
            raise QueryTooLarge("query exceeds the embedding request limit")
        response = await self.request(
            body,
            parent_request_id,
            deadline=deadline,
            delegation_token=delegation_token,
        )
        model, (vector,) = decode_response(response, 1)
        if not any(vector):
            return model, None
        return model, json.dumps(vector, separators=(",", ":"))

    async def embed(
        self,
        chunks: list[Chunk],
        title: str,
        parent_request_id: str,
        *,
        delegation_token: str | None = None,
    ) -> tuple[str, list[str]]:
        model = ""
        vectors: list[str] = []
        for body, count in batches(chunks, title, max_batch=self.max_batch):
            response = await self.request(
                body, parent_request_id, delegation_token=delegation_token
            )
            batch_model, batch_vectors = decode_response(response, count)
            if model and model != batch_model:
                raise EmbeddingError("embedding model changed between batches")
            model = batch_model
            vectors.extend(
                json.dumps(vector, separators=(",", ":")) for vector in batch_vectors
            )
        return model, vectors

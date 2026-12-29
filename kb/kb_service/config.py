import math
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .auth import parse_public_key_map

DEFAULT_CLEANUP_RETENTION_SECONDS = 7 * 24 * 60 * 60
DEFAULT_CLEANUP_INTERVAL_SECONDS = 60 * 60
DEFAULT_SEARCH_MAX_CHARS = 12000
DEFAULT_RERANK_MODEL = "rerank-default"
DEFAULT_EMBED_MAX_BATCH = 64
DEFAULT_SEARCH_POOL_MIN_SIZE = 2
DEFAULT_SEARCH_POOL_MAX_SIZE = 16
DEFAULT_WORKER_POOL_MIN_SIZE = 1
DEFAULT_WORKER_POOL_MAX_SIZE = 4
DEFAULT_POOL_TIMEOUT_SECONDS = 2.0
DEFAULT_BM25_MAX_PARALLEL_WORKERS = -1
MAX_BM25_PARALLEL_WORKERS = 32


def parser_memory_limit_bytes() -> int:
    name = "KB_PARSER_MEMORY_MIB"
    try:
        limit = int(os.getenv(name, "512")) * 1024 * 1024
    except ValueError as error:
        raise ValueError(f"invalid {name}") from error
    if not 0 < limit <= sys.maxsize:
        raise ValueError(f"invalid {name}")
    return limit


def parse_timeout_seconds() -> int:
    name = "KB_PARSE_TIMEOUT_SECONDS"
    try:
        seconds = int(os.getenv(name, "120"))
    except ValueError as error:
        raise ValueError(f"invalid {name}") from error
    if seconds <= 0:
        raise ValueError(f"invalid {name}")
    return seconds


def parser_output_limit_bytes() -> int:
    mib = 1024 * 1024
    return positive_integer("KB_PARSER_OUTPUT_MIB", 32, sys.maxsize // mib) * mib


def required_env(name: str) -> str:
    value = os.getenv(name, "")
    if not value.strip():
        raise SystemExit(f"set {name}")
    return value


def authorization(token: str) -> str:
    if not all(0x21 <= ord(char) <= 0x7E for char in token):
        raise SystemExit("KB_SERVICE_TOKEN must contain printable ASCII without spaces")
    return f"Bearer {token}"


def positive_integer(name: str, default: int, maximum: int = 2**31 - 1) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except ValueError:
        value = 0
    if not 0 < value <= maximum:
        raise SystemExit(f"{name} must be an integer from 1 to {maximum}")
    return value


def boolean_env(name: str, default: bool) -> bool:
    value = os.getenv(name, "").strip().lower()
    if not value:
        return default
    if value in ("1", "true", "yes"):
        return True
    if value in ("0", "false", "no"):
        return False
    raise SystemExit(f"{name} must be true or false")


def positive_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError as error:
        raise ValueError(f"{name} must be a positive number") from error
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive number")
    return value


def bm25_max_parallel_workers_env() -> int:
    name = "KB_BM25_MAX_PARALLEL_WORKERS"
    raw = os.getenv(name)
    if raw is None:
        return DEFAULT_BM25_MAX_PARALLEL_WORKERS
    try:
        value = int(raw)
    except ValueError as error:
        raise ValueError(
            f"{name} must be -1 or an integer from 0 to {MAX_BM25_PARALLEL_WORKERS}"
        ) from error
    if not -1 <= value <= MAX_BM25_PARALLEL_WORKERS:
        raise ValueError(
            f"{name} must be -1 or an integer from 0 to {MAX_BM25_PARALLEL_WORKERS}"
        )
    return value


@dataclass(frozen=True)
class Settings:
    database_url: str
    service_token: str
    storage_dir: Path
    gateway_url: str
    listen: str
    cleanup_retention_seconds: int = DEFAULT_CLEANUP_RETENTION_SECONDS
    cleanup_interval_seconds: int = DEFAULT_CLEANUP_INTERVAL_SECONDS
    search_max_chars: int = DEFAULT_SEARCH_MAX_CHARS
    delegation_public_keys: dict[str, Ed25519PublicKey] = field(default_factory=dict)
    # Reranking is best effort; a missing gateway capability only degrades the
    # order of the fused candidates and never fails the search.
    rerank_model: str = DEFAULT_RERANK_MODEL
    rerank_enabled: bool = True
    embed_max_batch: int = DEFAULT_EMBED_MAX_BATCH
    # Expected embedding model for duplicate pre-check; empty defers duplicate
    # detection until the gateway returns the authoritative model in publish.
    embedding_model: str = ""
    search_pool_min_size: int = DEFAULT_SEARCH_POOL_MIN_SIZE
    search_pool_max_size: int = DEFAULT_SEARCH_POOL_MAX_SIZE
    worker_pool_min_size: int = DEFAULT_WORKER_POOL_MIN_SIZE
    worker_pool_max_size: int = DEFAULT_WORKER_POOL_MAX_SIZE
    pool_timeout_seconds: float = DEFAULT_POOL_TIMEOUT_SECONDS
    bm25_max_parallel_workers: int = DEFAULT_BM25_MAX_PARALLEL_WORKERS

    def __post_init__(self) -> None:
        if (
            isinstance(self.bm25_max_parallel_workers, bool)
            or not isinstance(self.bm25_max_parallel_workers, int)
            or not -1 <= self.bm25_max_parallel_workers <= MAX_BM25_PARALLEL_WORKERS
        ):
            raise ValueError(
                "bm25_max_parallel_workers must be -1 or an integer from 0 to "
                f"{MAX_BM25_PARALLEL_WORKERS}"
            )
        if (
            self.search_pool_min_size < 1
            or self.search_pool_max_size < self.search_pool_min_size
        ):
            raise ValueError(
                "search_pool_min_size must be >= 1 and <= search_pool_max_size"
            )
        if (
            self.worker_pool_min_size < 1
            or self.worker_pool_max_size < self.worker_pool_min_size
        ):
            raise ValueError(
                "worker_pool_min_size must be >= 1 and <= worker_pool_max_size"
            )
        if (
            not math.isfinite(self.pool_timeout_seconds)
            or self.pool_timeout_seconds <= 0
        ):
            raise ValueError("pool_timeout_seconds must be a positive finite number")

    def validate_auth(self) -> None:
        if not self.delegation_public_keys:
            raise ValueError(
                "KB_DELEGATION_PUBLIC_KEYS must contain at least one Ed25519 public key"
            )
        for kid, key in self.delegation_public_keys.items():
            if not isinstance(kid, str) or not kid or kid.strip() != kid:
                raise ValueError(
                    "delegation key ID must be non-empty without surrounding whitespace"
                )
            if not isinstance(key, Ed25519PublicKey):
                raise TypeError(f"kid {kid!r}: public key must be Ed25519")

    @classmethod
    def from_env(cls) -> "Settings":
        try:
            raw_keys = os.getenv("KB_DELEGATION_PUBLIC_KEYS", "")
            public_keys = parse_public_key_map(raw_keys) if raw_keys.strip() else {}
            settings = cls(
                database_url=required_env("KB_DATABASE_URL"),
                service_token=required_env("KB_SERVICE_TOKEN"),
                storage_dir=Path(required_env("KB_STORAGE_DIR")),
                gateway_url=required_env("KB_GATEWAY_URL"),
                listen=os.getenv("KB_LISTEN", "127.0.0.1:50051"),
                cleanup_retention_seconds=positive_integer(
                    "KB_CLEANUP_RETENTION_SECONDS", DEFAULT_CLEANUP_RETENTION_SECONDS
                ),
                cleanup_interval_seconds=positive_integer(
                    "KB_CLEANUP_INTERVAL_SECONDS", DEFAULT_CLEANUP_INTERVAL_SECONDS
                ),
                search_max_chars=positive_integer(
                    "KB_SEARCH_MAX_CHARS", DEFAULT_SEARCH_MAX_CHARS, 200_000
                ),
                delegation_public_keys=public_keys,
                rerank_model=os.getenv("KB_RERANK_MODEL", "").strip()
                or DEFAULT_RERANK_MODEL,
                rerank_enabled=boolean_env("KB_RERANK_ENABLED", True),
                embed_max_batch=positive_integer(
                    "KB_EMBED_MAX_BATCH", DEFAULT_EMBED_MAX_BATCH
                ),
                embedding_model=os.getenv("KB_EMBEDDING_MODEL", "").strip(),
                search_pool_min_size=positive_integer(
                    "KB_SEARCH_POOL_MIN_SIZE", DEFAULT_SEARCH_POOL_MIN_SIZE
                ),
                search_pool_max_size=positive_integer(
                    "KB_SEARCH_POOL_MAX_SIZE", DEFAULT_SEARCH_POOL_MAX_SIZE
                ),
                worker_pool_min_size=positive_integer(
                    "KB_WORKER_POOL_MIN_SIZE", DEFAULT_WORKER_POOL_MIN_SIZE
                ),
                worker_pool_max_size=positive_integer(
                    "KB_WORKER_POOL_MAX_SIZE", DEFAULT_WORKER_POOL_MAX_SIZE
                ),
                pool_timeout_seconds=positive_float(
                    "KB_POOL_TIMEOUT_SECONDS", DEFAULT_POOL_TIMEOUT_SECONDS
                ),
                bm25_max_parallel_workers=bm25_max_parallel_workers_env(),
            )
            settings.validate_auth()
            return settings
        except (TypeError, ValueError) as error:
            raise SystemExit(str(error)) from error

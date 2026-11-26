import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .auth import AUTH_MODE_API_KEY, AUTH_MODE_SINGLE_USER, parse_public_key_map

DEFAULT_CLEANUP_RETENTION_SECONDS = 7 * 24 * 60 * 60
DEFAULT_CLEANUP_INTERVAL_SECONDS = 60 * 60
DEFAULT_SEARCH_MAX_CHARS = 6000
DEFAULT_RERANK_MODEL = "rerank-default"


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


def parse_auth_mode(raw: str) -> str:
    mode = raw.strip() or AUTH_MODE_SINGLE_USER
    if mode not in (AUTH_MODE_SINGLE_USER, AUTH_MODE_API_KEY):
        raise ValueError("KB_AUTH_MODE must be single_user or api_key")
    return mode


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
    auth_mode: str = AUTH_MODE_SINGLE_USER
    delegation_public_keys: dict[str, Ed25519PublicKey] = field(default_factory=dict)
    # Reranking is best effort; a missing gateway capability only degrades the
    # order of the fused candidates and never fails the search.
    rerank_model: str = DEFAULT_RERANK_MODEL
    rerank_enabled: bool = True

    def validate_auth(self) -> None:
        if self.auth_mode not in (AUTH_MODE_SINGLE_USER, AUTH_MODE_API_KEY):
            raise ValueError("KB_AUTH_MODE must be single_user or api_key")
        if self.auth_mode == AUTH_MODE_API_KEY and not self.delegation_public_keys:
            raise ValueError(
                "KB_DELEGATION_PUBLIC_KEYS must contain at least one Ed25519 public key in api_key mode"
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
            auth_mode = parse_auth_mode(os.getenv("KB_AUTH_MODE", ""))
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
                auth_mode=auth_mode,
                delegation_public_keys=public_keys,
                rerank_model=os.getenv("KB_RERANK_MODEL", "").strip()
                or DEFAULT_RERANK_MODEL,
                rerank_enabled=boolean_env("KB_RERANK_ENABLED", True),
            )
            settings.validate_auth()
            return settings
        except (TypeError, ValueError) as error:
            raise SystemExit(str(error)) from error

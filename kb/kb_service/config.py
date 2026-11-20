import os
import sys
from dataclasses import dataclass
from pathlib import Path

DEFAULT_CLEANUP_RETENTION_SECONDS = 7 * 24 * 60 * 60
DEFAULT_CLEANUP_INTERVAL_SECONDS = 60 * 60
DEFAULT_SEARCH_MAX_CHARS = 6000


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

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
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
        )

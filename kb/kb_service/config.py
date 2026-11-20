import os
from dataclasses import dataclass
from pathlib import Path


def required_env(name: str) -> str:
    value = os.getenv(name, "")
    if not value.strip():
        raise SystemExit(f"set {name}")
    return value


def authorization(token: str) -> str:
    if not all(0x21 <= ord(char) <= 0x7E for char in token):
        raise SystemExit("KB_SERVICE_TOKEN must contain printable ASCII without spaces")
    return f"Bearer {token}"


@dataclass(frozen=True)
class Settings:
    database_url: str
    service_token: str
    storage_dir: Path
    gateway_url: str
    listen: str

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=required_env("KB_DATABASE_URL"),
            service_token=required_env("KB_SERVICE_TOKEN"),
            storage_dir=Path(required_env("KB_STORAGE_DIR")),
            gateway_url=required_env("KB_GATEWAY_URL"),
            listen=os.getenv("KB_LISTEN", "127.0.0.1:50051"),
        )

import hashlib
import os
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

MAX_UPLOAD_BYTES = 30 * 1024 * 1024
SHA256_FILENAME = re.compile(r"[0-9a-f]{64}")
UPLOAD_PREFIX = ".upload-"


class UploadTooLarge(Exception):
    pass


@asynccontextmanager
async def stage_blob(root: Path, frames: AsyncIterator[bytes]):
    root.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    size = 0
    with NamedTemporaryFile(dir=root, prefix=UPLOAD_PREFIX, delete_on_close=False) as temp:
        async for data in frames:
            size += len(data)
            if size > MAX_UPLOAD_BYTES:
                raise UploadTooLarge
            digest.update(data)
            temp.write(data)

        temp.flush()
        os.fsync(temp.fileno())
        yield digest.digest(), temp.name


def blob_lock_key(digest: bytes) -> int:
    # The full digest identifies the file. A lock-key collision only serializes
    # two unrelated files.
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def publish_blob(root: Path, temp_name: str, filename: str) -> None:
    os.replace(temp_name, root / filename)
    directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def stored_blobs(root: Path):
    try:
        entries = os.scandir(root)
    except FileNotFoundError:
        return
    with entries:
        for entry in entries:
            if SHA256_FILENAME.fullmatch(entry.name) and entry.is_file(
                follow_symlinks=False
            ):
                yield entry.name

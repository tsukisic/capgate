import hashlib
import os
from collections.abc import AsyncIterator
from pathlib import Path
from tempfile import NamedTemporaryFile

MAX_UPLOAD_BYTES = 10 * 1024 * 1024


class UploadTooLarge(Exception):
    pass


async def save_blob(root: Path, frames: AsyncIterator[bytes]) -> tuple[bytes, str]:
    root.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    size = 0
    with NamedTemporaryFile(dir=root, prefix=".upload-", delete_on_close=False) as temp:
        async for data in frames:
            size += len(data)
            if size > MAX_UPLOAD_BYTES:
                raise UploadTooLarge
            digest.update(data)
            temp.write(data)

        temp.flush()
        os.fsync(temp.fileno())
        filename = digest.hexdigest()
        os.replace(temp.name, root / filename)
        # The database operation that references the blob comes after rename.
        directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    return digest.digest(), filename

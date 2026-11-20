import asyncio
import hashlib
import logging

import psycopg

from .config import Settings
from .parsers import ParseError, parse_document

logger = logging.getLogger(__name__)


def blob_digest(path):
    with path.open("rb") as blob:
        return hashlib.file_digest(blob, "sha256").digest()


async def recover_version(db, storage_dir, version_id):
    async with db.transaction():
        # Publication, soft deletion and cleanup use the same document lock.
        # An overlapping recovery waits here and then sees the committed offsets.
        cursor = await db.execute(
            """
            SELECT v.source_type, v.blob_path, v.content_sha256
            FROM kb.document_versions AS v
            JOIN kb.documents AS d ON d.active_version_id = v.id
            WHERE v.id = %s AND d.deleted_at IS NULL
            FOR UPDATE OF d
            """,
            (version_id,),
        )
        source = await cursor.fetchone()
        if source is None:
            return

        cursor = await db.execute(
            """
            SELECT ord, heading_path, text, page_start, page_end, overlap_chars
            FROM kb.chunks WHERE version_id = %s ORDER BY ord
            """,
            (version_id,),
        )
        stored = await cursor.fetchall()
        if all(row[-1] is not None for row in stored):
            return

        kind, blob_path, digest = source
        if not blob_path:
            raise ParseError("original file is missing")
        blob = storage_dir / blob_path
        if await asyncio.to_thread(blob_digest, blob) != digest:
            raise ParseError("original file digest mismatch")
        parsed = await parse_document(kind, blob)
        if len(stored) != len(parsed.chunks) or any(
            row[:5]
            != (
                chunk.ord,
                chunk.heading_path,
                chunk.text,
                chunk.page_start,
                chunk.page_end,
            )
            or row[-1] not in (None, chunk.overlap_chars)
            for row, chunk in zip(stored, parsed.chunks)
        ):
            raise ParseError("reparsed chunks differ from stored chunks")

        await db.execute(
            """
            UPDATE kb.chunks AS c SET overlap_chars = restored.overlap
            FROM unnest(%s::integer[]) WITH ORDINALITY AS restored(overlap, position)
            WHERE c.version_id = %s AND c.ord = restored.position - 1
              AND c.overlap_chars IS NULL
            """,
            ([chunk.overlap_chars for chunk in parsed.chunks], version_id),
        )


async def recover_legacy_overlaps(settings: Settings) -> None:
    async with await psycopg.AsyncConnection.connect(
        settings.database_url, connect_timeout=5, autocommit=True
    ) as db:
        cursor = await db.execute(
            """
            SELECT d.active_version_id
            FROM kb.documents AS d
            WHERE d.deleted_at IS NULL AND EXISTS (
                SELECT 1 FROM kb.chunks AS c
                WHERE c.version_id = d.active_version_id AND c.overlap_chars IS NULL
            )
            ORDER BY d.active_version_id
            """
        )
        async for (version_id,) in cursor:
            try:
                await recover_version(db, settings.storage_dir, version_id)
            except ParseError as error:
                logger.warning(
                    "chunk overlap recovery failed for %s: %s", version_id, error
                )
            except OSError as error:
                logger.warning(
                    "chunk overlap recovery could not read original for %s (%s)",
                    version_id,
                    type(error).__name__,
                )

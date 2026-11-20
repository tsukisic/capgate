import asyncio
import logging
import os
from itertools import batched
from pathlib import Path

import psycopg
from psycopg import IsolationLevel, sql

from .blobs import UPLOAD_PREFIX, blob_lock_key, stored_blobs
from .config import Settings
from .overlaps import recover_legacy_overlaps

logger = logging.getLogger(__name__)
BATCH_SIZE = 100


def clean_staged_uploads(root: Path) -> None:
    # The single KB instance calls this before it accepts uploads.
    try:
        entries = os.scandir(root)
    except FileNotFoundError:
        return
    with entries:
        for entry in entries:
            if entry.name.startswith(UPLOAD_PREFIX) and entry.is_file(
                follow_symlinks=False
            ):
                os.unlink(entry.path)


ELIGIBLE_VERSIONS = sql.SQL("""
    SELECT v.id, d.id
    FROM kb.document_versions AS v
    JOIN kb.documents AS d ON d.id = v.document_id
    LEFT JOIN kb.document_versions AS active ON active.id = d.active_version_id
    WHERE v.blob_path <> ''
      AND v.status IN ('ready', 'skipped', 'failed')
      AND NOT EXISTS (
          SELECT 1 FROM kb.ingest_jobs AS j
          WHERE j.version_id = v.id AND j.state IN ('pending', 'running')
      )
      AND (
          (d.deleted_at IS NOT NULL
           AND GREATEST(d.deleted_at, v.created_at, v.ready_at) <= %(cutoff)s)
          OR
          (d.deleted_at IS NULL AND d.active_version_id IS DISTINCT FROM v.id
           AND GREATEST(v.created_at, v.ready_at,
                        CASE WHEN v.status = 'ready' THEN active.ready_at END) <= %(cutoff)s)
      )
""")


async def clean_versions(db, cutoff) -> bool:
    async with db.transaction():
        rows = await db.execute(
            ELIGIBLE_VERSIONS
            + sql.SQL("ORDER BY v.id LIMIT %(batch)s FOR UPDATE OF d SKIP LOCKED"),
            {"cutoff": cutoff, "batch": BATCH_SIZE},
        )
        candidates = await rows.fetchall()
        if not candidates:
            return False

        # A publisher or a restoring upload may have committed after the
        # first statement took its snapshot. Recheck under the document locks.
        rows = await db.execute(
            ELIGIBLE_VERSIONS + sql.SQL("AND v.id = ANY(%(ids)s)"),
            {"cutoff": cutoff, "ids": [version_id for version_id, _ in candidates]},
        )
        expired = await rows.fetchall()
        version_ids = [version_id for version_id, _ in expired]
        document_ids = list({document_id for _, document_id in expired})
        await db.execute(
            """
            UPDATE kb.documents SET active_version_id = NULL
            WHERE id = ANY(%s) AND active_version_id = ANY(%s)
            """,
            (document_ids, version_ids),
        )
        await db.execute(
            "DELETE FROM kb.chunks WHERE version_id = ANY(%s)", (version_ids,)
        )
        await db.execute(
            "UPDATE kb.document_versions SET blob_path = '' WHERE id = ANY(%s)",
            (version_ids,),
        )
        return True


async def delete_unreferenced_blob(db, root, filename: str) -> None:
    async with db.transaction():
        lock = await db.execute(
            "SELECT pg_try_advisory_xact_lock(%s)",
            (blob_lock_key(bytes.fromhex(filename)),),
        )
        (locked,) = await lock.fetchone()
        if not locked:
            return

        reference = await db.execute(
            "SELECT 1 FROM kb.document_versions WHERE blob_path = %s LIMIT 1",
            (filename,),
        )
        if await reference.fetchone() is None:
            (root / filename).unlink(missing_ok=True)


async def clean_once(settings: Settings) -> None:
    async with await psycopg.AsyncConnection.connect(
        settings.database_url, connect_timeout=5, autocommit=True
    ) as db:
        await db.set_isolation_level(IsolationLevel.READ_COMMITTED)
        result = await db.execute(
            "SELECT now() - make_interval(secs => %s)",
            (settings.cleanup_retention_seconds,),
        )
        (cutoff,) = await result.fetchone()
        while await clean_versions(db, cutoff):
            pass

        for batch in batched(stored_blobs(settings.storage_dir), BATCH_SIZE):
            references = await db.execute(
                "SELECT DISTINCT blob_path FROM kb.document_versions WHERE blob_path = ANY(%s)",
                (list(batch),),
            )
            referenced = {row[0] for row in await references.fetchall()}
            for filename in batch:
                if filename not in referenced:
                    try:
                        await delete_unreferenced_blob(
                            db, settings.storage_dir, filename
                        )
                    except OSError as error:
                        logger.warning("could not remove blob %s (%s)", filename, error)


async def run_cleanup(settings: Settings) -> None:
    while True:
        try:
            await clean_once(settings)
        except (psycopg.Error, OSError) as error:
            logger.warning("knowledge cleanup pass failed (%s)", type(error).__name__)
        try:
            await recover_legacy_overlaps(settings)
        except psycopg.Error as error:
            logger.warning(
                "chunk overlap recovery pass failed (%s)", type(error).__name__
            )
        await asyncio.sleep(settings.cleanup_interval_seconds)

from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime

import psycopg
from psycopg.rows import class_row
from psycopg_pool import AsyncConnectionPool

from .chunks import Chunk
from .config import DEFAULT_POOL_TIMEOUT_SECONDS

LEASE_SECONDS = 120
MAX_ATTEMPTS = 3


@dataclass(frozen=True)
class Job:
    id: str
    version_id: str
    tries: int
    parent_request_id: str
    document_id: str
    seq: int
    content_sha256: bytes
    blob_path: str
    source_type: str
    title: str | None
    path: str
    delegation: str | None = field(default=None, repr=False)
    pending_tags: list[str] | None = None
    version_created_at: datetime | None = None


class Jobs:
    def __init__(
        self,
        database_url: str,
        *,
        pool: AsyncConnectionPool | None = None,
        pool_timeout: float = DEFAULT_POOL_TIMEOUT_SECONDS,
    ):
        self.database_url = database_url
        self._pool = pool
        self._pool_timeout = pool_timeout

    @asynccontextmanager
    async def _transaction(self):
        if self._pool is not None:
            async with (
                self._pool.connection(timeout=self._pool_timeout) as db,
                db.transaction(),
            ):
                yield db
        else:
            async with await psycopg.AsyncConnection.connect(
                self.database_url, connect_timeout=5
            ) as db:
                yield db

    async def claim(self) -> Job | None:
        async with self._transaction() as db:
            cursor = db.cursor(row_factory=class_row(Job))
            await cursor.execute(
                """
                SELECT j.id, j.version_id, j.tries, j.parent_request_id, j.delegation,
                       v.document_id, v.seq, v.content_sha256, v.blob_path, v.source_type,
                       v.pending_tags, v.created_at AS version_created_at,
                       d.title, d.path
                FROM kb.ingest_jobs AS j
                JOIN kb.document_versions AS v ON v.id = j.version_id
                JOIN kb.documents AS d ON d.id = v.document_id
                WHERE (j.state = 'pending' AND j.next_run_at <= now())
                   OR (j.state = 'running' AND j.lease_until <= now())
                ORDER BY CASE WHEN j.state = 'pending' THEN j.next_run_at ELSE j.lease_until END,
                         j.id
                LIMIT 1 FOR UPDATE OF j SKIP LOCKED
                """
            )
            job = await cursor.fetchone()
            if job is None:
                return None
            if job.tries >= MAX_ATTEMPTS:
                await transition_states(
                    db,
                    job,
                    job_state="failed",
                    version_status="failed",
                    error="worker lease expired on final attempt",
                    set_scanned_page_count=True,
                )
                return None

            await transition_states(
                db,
                job,
                job_state="running",
                version_status="indexing",
                increment_tries=True,
                lease_seconds=LEASE_SECONDS,
            )
            return replace(job, tries=job.tries + 1)

    async def renew(self, job: Job) -> bool:
        async with self._transaction() as db:
            result = await db.execute(
                """
                UPDATE kb.ingest_jobs
                SET lease_until = clock_timestamp() + make_interval(secs => %s)
                WHERE id = %s AND tries = %s AND state = 'running'
                  AND lease_until > clock_timestamp()
                """,
                (LEASE_SECONDS, job.id, job.tries),
            )
            return result.rowcount == 1

    async def skip_duplicate(
        self, job: Job, *, embedding_model: str | None = None
    ) -> bool:
        async with self._transaction() as db:
            if not await lock_attempt(db, job):
                return True
            if not embedding_model:
                # Without an explicitly configured model we cannot know whether
                # the active index used the same embeddings, so defer to publish
                # after the gateway returns the authoritative model.
                return False
            published_seq, active = await lock_document(db, job.document_id)
            if active is None:
                return False
            matched = active == (
                job.content_sha256,
                job.source_type,
                embedding_model,
            )
            if not matched:
                return False
            await mark_skipped(db, job, published_seq)
            return True

    async def publish(
        self,
        job: Job,
        chunks: list[Chunk],
        vectors: list[str],
        model: str,
        *,
        scanned_page_count: int | None = None,
    ) -> None:
        async with self._transaction() as db:
            if not await lock_attempt(db, job):
                return
            # Comparing under the document lock prevents a late worker
            # from publishing over a version that finished or was skipped first.
            published_seq, active = await lock_document(db, job.document_id)
            if active == (job.content_sha256, job.source_type, model):
                await mark_skipped(db, job, published_seq)
                return

            await db.cursor().executemany(
                """
                INSERT INTO kb.chunks
                    (version_id, ord, heading_path, text, page_start, page_end, embedding, overlap_chars)
                VALUES (%s, %s, %s, %s, %s, %s, %s::vector, %s)
                """,
                [
                    (
                        job.version_id,
                        chunk.ord,
                        chunk.heading_path,
                        chunk.text,
                        chunk.page_start,
                        chunk.page_end,
                        vector,
                        chunk.overlap_chars,
                    )
                    for chunk, vector in zip(chunks, vectors, strict=True)
                ],
            )
            await db.execute(
                """
                UPDATE kb.document_versions
                SET status = 'ready', embedding_model = %s, ready_at = now(),
                    scanned_page_count = %s
                WHERE id = %s
                """,
                (model, scanned_page_count, job.version_id),
            )
            await advance_document_fence(
                db, job, published_seq, active_version_id=job.version_id
            )
            await mark_done(db, job)

    async def fail(
        self,
        job: Job,
        error: str,
        *,
        retryable: bool,
        retry_after: float = 0,
        scanned_page_count: int | None = None,
    ) -> None:
        async with self._transaction() as db:
            if not await lock_attempt(db, job):
                return
            if not retryable or job.tries >= MAX_ATTEMPTS:
                await transition_states(
                    db,
                    job,
                    job_state="failed",
                    version_status="failed",
                    error=error,
                    scanned_page_count=scanned_page_count,
                    set_scanned_page_count=True,
                )
                return

            delay = max(2 ** (job.tries - 1), retry_after)
            await transition_states(
                db,
                job,
                job_state="pending",
                version_status="pending",
                error=error,
                retry_delay_seconds=delay,
            )


async def lock_attempt(db, job: Job) -> bool:
    # tries is the attempt ID. An expired worker cannot write even before
    # another worker takes over, and a reclaimed job gets a different ID.
    result = await db.execute(
        """
        SELECT id FROM kb.ingest_jobs
        WHERE id = %s AND tries = %s AND state = 'running' AND lease_until > clock_timestamp()
        FOR UPDATE
        """,
        (job.id, job.tries),
    )
    return await result.fetchone() is not None


async def lock_document(db, document_id: str):
    """Lock the document and return its publication fence and active source.

    The active source is the digest, parser type and embedding model of the
    active version: identical bytes parsed by a different parser or embedded by
    a different model produce different index content.

    The pointer is read from the locked row, then the immutable active version
    is fetched in a fresh snapshot in case the lock waited for a publisher.
    """
    result = await db.execute(
        "SELECT active_version_id, published_seq FROM kb.documents WHERE id = %s FOR UPDATE",
        (document_id,),
    )
    active_id, published_seq = await result.fetchone()
    if active_id is None:
        return published_seq, None
    result = await db.execute(
        "SELECT content_sha256, source_type, embedding_model FROM kb.document_versions WHERE id = %s",
        (active_id,),
    )
    digest, source_type, embedding_model = await result.fetchone()
    return published_seq, (bytes(digest), source_type, embedding_model)


async def transition_states(
    db,
    job: Job,
    *,
    job_state: str,
    version_status: str,
    error: str | None = None,
    increment_tries: bool = False,
    lease_seconds: int | None = None,
    retry_delay_seconds: float | None = None,
    scanned_page_count: int | None = None,
    set_scanned_page_count: bool = False,
) -> None:
    """Atomically synchronize kb.ingest_jobs.state and kb.document_versions.status."""
    job_sets = ["state = %s", "last_error = %s"]
    job_params: list = [job_state, error]
    if increment_tries:
        job_sets.append("tries = tries + 1")
    if lease_seconds is not None:
        job_sets.append("lease_until = clock_timestamp() + make_interval(secs => %s)")
        job_params.append(lease_seconds)
    else:
        job_sets.append("lease_until = NULL")
    if retry_delay_seconds is not None:
        job_sets.append("next_run_at = clock_timestamp() + make_interval(secs => %s)")
        job_params.append(retry_delay_seconds)
    job_params.append(job.id)
    await db.execute(
        f"UPDATE kb.ingest_jobs SET {', '.join(job_sets)} WHERE id = %s",
        tuple(job_params),
    )

    if set_scanned_page_count:
        await db.execute(
            "UPDATE kb.document_versions SET status = %s, error = %s, scanned_page_count = %s WHERE id = %s",
            (version_status, error, scanned_page_count, job.version_id),
        )
    else:
        await db.execute(
            "UPDATE kb.document_versions SET status = %s, error = %s WHERE id = %s",
            (version_status, error, job.version_id),
        )


async def advance_document_fence(
    db, job: Job, published_seq: int, *, active_version_id: str | None = None
) -> None:
    """Advance kb.documents publication fence (and optional active_version_id) only when job.seq > published_seq."""
    if job.seq <= published_seq:
        return
    await db.execute(
        """
        UPDATE kb.documents
        SET active_version_id = COALESCE(%s::text, active_version_id),
            published_seq = %s,
            tags = COALESCE(%s::text[], tags),
            deleted_at = CASE
                WHEN deleted_at IS NOT NULL
                     AND (%s::timestamptz IS NULL OR deleted_at <= %s::timestamptz)
                THEN NULL
                ELSE deleted_at
            END
        WHERE id = %s
        """,
        (
            active_version_id,
            job.seq,
            job.pending_tags,
            job.version_created_at,
            job.version_created_at,
            job.document_id,
        ),
    )


async def mark_done(db, job: Job) -> None:
    await db.execute(
        "UPDATE kb.ingest_jobs SET state = 'done', lease_until = NULL, last_error = NULL WHERE id = %s",
        (job.id,),
    )


async def mark_skipped(db, job: Job, published_seq: int) -> None:
    # A skipped duplicate asks for the active content, so it fences every
    # older job the same way a published version does and atomically applies
    # deferred tag updates or soft-delete restoration when it advances the fence.
    await db.execute(
        "UPDATE kb.document_versions SET status = 'skipped' WHERE id = %s",
        (job.version_id,),
    )
    await advance_document_fence(db, job, published_seq)
    await mark_done(db, job)

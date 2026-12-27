import asyncio
import logging

import httpx
import psycopg
from psycopg_pool import AsyncConnectionPool

from .config import Settings
from .embeddings import EmbeddingError, Embeddings
from .jobs import Job, Jobs
from .parsers import ParseError, parse_document

logger = logging.getLogger(__name__)
WORKER_COUNT = 2
RENEW_INTERVAL = 30
POLL_INTERVAL = 0.25


class Worker:
    def __init__(
        self,
        settings: Settings,
        embeddings: Embeddings,
        *,
        pool: AsyncConnectionPool | None = None,
    ):
        self.storage_dir = settings.storage_dir
        self.jobs = Jobs(
            settings.database_url,
            pool=pool,
            pool_timeout=settings.pool_timeout_seconds,
        )
        self.embeddings = embeddings
        self.expected_embedding_model = settings.embedding_model
        self._last_embedding_model: str | None = None

    async def run(self) -> None:
        while True:
            try:
                job = await self.jobs.claim()
                if job is not None:
                    await self.run_attempt(job)
                    continue
            except (psycopg.Error, OSError) as error:
                logger.warning("ingest worker poll failed (%s)", type(error).__name__)
            await asyncio.sleep(POLL_INTERVAL)

    async def renew(self, job: Job) -> None:
        while True:
            await asyncio.sleep(RENEW_INTERVAL)
            if not await self.jobs.renew(job):
                return

    async def run_attempt(self, job: Job) -> None:
        attempt = asyncio.create_task(self.ingest(job))
        heartbeat = asyncio.create_task(self.renew(job))
        try:
            done, _ = await asyncio.wait(
                (attempt, heartbeat), return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                task.result()
        finally:
            for task in (attempt, heartbeat):
                task.cancel()
            await asyncio.gather(attempt, heartbeat, return_exceptions=True)

    async def ingest(self, job: Job) -> None:
        scanned_page_count = None
        try:
            if await self.jobs.skip_duplicate(
                job,
                embedding_model=self.expected_embedding_model
                or self._last_embedding_model,
            ):
                return
            parsed = await parse_document(
                job.source_type, self.storage_dir / job.blob_path
            )
            scanned_page_count = parsed.scanned_page_count
            chunks = parsed.chunks
            model, vectors = await self.embeddings.embed(
                chunks,
                job.title or job.path,
                job.parent_request_id,
                delegation_token=job.delegation,
            )
            self._last_embedding_model = model
            await self.jobs.publish(
                job, chunks, vectors, model, scanned_page_count=scanned_page_count
            )
        except ParseError as error:
            await self.jobs.fail(
                job,
                str(error),
                retryable=False,
                scanned_page_count=error.scanned_page_count,
            )
        except EmbeddingError as error:
            await self.jobs.fail(
                job,
                str(error),
                retryable=error.retryable,
                retry_after=error.retry_after,
                scanned_page_count=scanned_page_count,
            )
        except (psycopg.Error, OSError) as error:
            logger.warning(
                "ingest attempt %s failed (%s)", job.id, type(error).__name__
            )
            await self.jobs.fail(
                job,
                "ingest storage operation failed",
                retryable=True,
                scanned_page_count=scanned_page_count,
            )


async def run_workers(
    settings: Settings,
    *,
    pool: AsyncConnectionPool | None = None,
) -> None:
    # The callbacks go to the configured gateway, with no ambient proxy
    # credentials or redirects carrying the internal service token.
    async with httpx.AsyncClient(trust_env=False) as client:
        worker = Worker(settings, Embeddings(client, settings), pool=pool)
        async with asyncio.TaskGroup() as group:
            for _ in range(WORKER_COUNT):
                group.create_task(worker.run())

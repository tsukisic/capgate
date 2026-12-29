import asyncio
import logging
import math
import re
from contextlib import asynccontextmanager
from pathlib import PurePosixPath
from uuid import uuid4

import grpc
import httpx
import psycopg
import psycopg_pool
from knowledge.v1 import knowledge_pb2 as pb
from knowledge.v1 import knowledge_pb2_grpc
from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from .auth import (
    ACL_DENY_ALL,
    can_read_document,
    can_write_path,
    current_auth,
    read_acl_sql,
)
from .blobs import UploadTooLarge, blob_lock_key, publish_blob, stage_blob
from .config import Settings
from .embeddings import EmbeddingError, Embeddings, QueryTooLarge
from .parsers import ParseError, source_type
from .rerank import DEGRADE_DISABLED, DEGRADE_UNCONFIGURED, Rerank, RerankError
from .retrieval import (
    grep,
    load,
    recall,
    set_statement_timeout,
)

logger = logging.getLogger(__name__)
DEFAULT_READ_CHARS = 4000
MAX_READ_BYTES = 3 * 1024 * 1024
MAX_OUTLINE_ENTRIES = 200
MAX_OUTLINE_BYTES = 256 * 1024
RETRIEVAL_TIMEOUT_SECONDS = 15
MAX_PATTERN_CHARS = 1000
JOB_STATES = {
    "pending": pb.JOB_STATE_PENDING,
    "running": pb.JOB_STATE_RUNNING,
    "done": pb.JOB_STATE_DONE,
    "failed": pb.JOB_STATE_FAILED,
}


async def validate_path(path: str, context) -> None:
    if (
        len(path.encode()) > 1024
        or any(ord(char) < 32 or char in "\\#" for char in path)
        or any(not part.strip() or part in (".", "..") for part in path.split("/"))
    ):
        await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid knowledge path")


async def validate_tags(tags, context) -> list[str]:
    if any("\0" in tag for tag in tags):
        await context.abort(
            grpc.StatusCode.INVALID_ARGUMENT, "tag contains a NUL character"
        )
    return list(tags)


async def validate_parent_id(parent_id: str, context) -> None:
    if not parent_id or not all(0x21 <= ord(char) <= 0x7E for char in parent_id):
        await context.abort(
            grpc.StatusCode.INVALID_ARGUMENT, "invalid parent request ID"
        )


async def retrieval_scope(request, context, project_id: str, tags=()) -> dict:
    scope = request.scope
    if request.HasField("scope"):
        await validate_path(scope.removesuffix("/"), context)
    return {
        "project": project_id,
        "scope": scope,
        "directory": scope.endswith("/"),
        "tags": await validate_tags(tags, context),
    }


@asynccontextmanager
async def retrieval_deadline(context):
    loop = asyncio.get_running_loop()
    # Sample the clock before asking gRPC for its remaining time so rounding
    # and the time spent reading the context cannot extend the client's limit.
    now = loop.time()
    remaining = context.time_remaining()
    deadline = now + (RETRIEVAL_TIMEOUT_SECONDS if remaining is None else remaining)
    try:
        async with asyncio.timeout_at(deadline):
            yield deadline
    except (TimeoutError, psycopg.errors.QueryCanceled):
        await context.abort(
            grpc.StatusCode.DEADLINE_EXCEEDED, "knowledge retrieval deadline exceeded"
        )
    except psycopg.errors.InvalidRegularExpression:
        await context.abort(
            grpc.StatusCode.INVALID_ARGUMENT, "invalid regular expression"
        )


async def upload_bytes(requests, context):
    async for request in requests:
        if request.WhichOneof("part") != "data":
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "expected a file data frame"
            )
        yield request.data


class Knowledge(knowledge_pb2_grpc.KnowledgeServicer):
    def __init__(
        self,
        settings: Settings,
        *,
        pool: AsyncConnectionPool | None = None,
        http_client: httpx.AsyncClient | None = None,
    ):
        self.settings = settings
        self._pool = pool
        self._http_client = http_client
        self._owns_http_client = http_client is None

    def _get_http_client(self) -> httpx.AsyncClient:
        if self._http_client is None:
            self._http_client = httpx.AsyncClient(trust_env=False, timeout=None)
            self._owns_http_client = True
        return self._http_client

    async def close(self) -> None:
        if self._owns_http_client and self._http_client is not None:
            client = self._http_client
            self._http_client = None
            await client.aclose()

    @asynccontextmanager
    async def database(self, context):
        try:
            if self._pool is not None:
                async with (
                    self._pool.connection(
                        timeout=self.settings.pool_timeout_seconds
                    ) as db,
                    db.transaction(),
                ):
                    yield db
            else:
                async with await psycopg.AsyncConnection.connect(
                    self.settings.database_url,
                    connect_timeout=max(1, math.ceil(self.settings.pool_timeout_seconds)),
                ) as db:
                    yield db
        except psycopg.errors.QueryCanceled:
            raise
        except (psycopg_pool.PoolTimeout, psycopg.OperationalError) as error:
            logger.warning(
                "knowledge database operation failed (%s)", type(error).__name__
            )
            await context.abort(
                grpc.StatusCode.UNAVAILABLE, "knowledge database unavailable"
            )

    async def Search(self, request, context):
        auth = current_auth()
        query = request.query
        if not query.strip() or "\0" in query:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "invalid search query"
            )
        top_k = request.top_k if request.HasField("top_k") else 8
        if not 1 <= top_k <= 20:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "top_k must be from 1 to 20"
            )
        scope = await retrieval_scope(request, context, auth.project_id, request.tags)
        await validate_parent_id(request.parent_request_id, context)
        if auth.acl.read.mode == ACL_DENY_ALL:
            return pb.SearchResponse(diagnostics=pb.SearchDiagnostics())
        client = self._get_http_client()
        async with retrieval_deadline(context) as deadline:
            try:
                model, vector = await Embeddings(client, self.settings).query(
                    query,
                    request.parent_request_id,
                    deadline,
                    delegation_token=auth.raw_token,
                )
            except QueryTooLarge as error:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))
            except EmbeddingError as error:
                if error.status_code == 401:
                    await context.abort(
                        grpc.StatusCode.UNAUTHENTICATED,
                        "delegated query embedding authentication failed",
                    )
                if error.status_code == 403:
                    await context.abort(
                        grpc.StatusCode.PERMISSION_DENIED,
                        "delegated query embedding permission denied",
                    )
                if error.busy:
                    await context.abort(
                        grpc.StatusCode.RESOURCE_EXHAUSTED,
                        "query embedding busy; retry the search",
                    )
                if error.retryable:
                    await context.abort(
                        grpc.StatusCode.UNAVAILABLE, "query embedding unavailable"
                    )
                await context.abort(grpc.StatusCode.INTERNAL, str(error))

            # Short transaction 1: ACL-filtered recall, fusion and the
            # candidate text. The connection is released before any rerank
            # HTTP call so no snapshot spans the external request.
            async with self.database(context) as db:
                found = await recall(
                    db,
                    scope,
                    auth.acl.read,
                    query,
                    model,
                    vector,
                    deadline,
                    bm25_max_parallel_workers=self.settings.bm25_max_parallel_workers,
                )

            diagnostics = pb.SearchDiagnostics(
                bm25_hits=found.keywords,
                vec_hits=found.vectors,
                fused_hits=found.fused,
            )
            # Reranking is best effort over the fused candidates: every
            # failure keeps the fusion order and scores and only records why.
            order = [candidate.id for candidate in found.candidates]
            scores = found.scores
            if order and not self.settings.rerank_enabled:
                diagnostics.degrade_reason = DEGRADE_DISABLED
            elif order:
                try:
                    ranking = await Rerank(client, self.settings).rank(
                        query,
                        [candidate.rerank_input() for candidate in found.candidates],
                        request.parent_request_id,
                        deadline,
                        delegation_token=auth.raw_token,
                    )
                    order = [found.candidates[index].id for index in ranking.order]
                    scores = {
                        found.candidates[index].id: ranking.scores[index]
                        for index in ranking.order
                    }
                    diagnostics.reranked = True
                except RerankError as error:
                    diagnostics.degrade_reason = error.reason
                    # An absent capability is an expected deployment state and
                    # would otherwise log on every search.
                    if error.reason != DEGRADE_UNCONFIGURED:
                        logger.info(
                            "rerank degraded for parent %s: %s",
                            request.parent_request_id,
                            error.reason,
                        )
            response = pb.SearchResponse(
                reranked=diagnostics.reranked, diagnostics=diagnostics
            )
            if not order:
                return response

            # Short transaction 2: re-check each candidate against the
            # active version and read ACL, then load the top_k passages.
            async with self.database(context) as db:
                response.results.extend(
                    await load(
                        db,
                        scope,
                        auth.acl.read,
                        found,
                        order,
                        scores,
                        top_k,
                        self.settings.search_max_chars,
                        deadline,
                    )
                )
            return response

    async def Grep(self, request, context):
        auth = current_auth()
        pattern = request.pattern
        if (
            not pattern
            or len(pattern) > MAX_PATTERN_CHARS
            or any(c in pattern for c in "\0\r\n")
        ):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "invalid grep pattern"
            )
        pattern = "(?e)" + pattern if request.regex else re.escape(pattern)
        scope = await retrieval_scope(request, context, auth.project_id)
        async with (
            retrieval_deadline(context) as deadline,
            self.database(context) as db,
        ):
            return await grep(
                db, scope, auth.acl.read, pattern, not request.regex, deadline
            )

    async def CreateDocument(self, request_iterator, context):
        auth = current_auth()
        first = await anext(request_iterator, None)
        if first is None or first.WhichOneof("part") != "metadata":
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "expected upload metadata first"
            )

        metadata = first.metadata
        await validate_path(metadata.path, context)
        tags = await validate_tags(metadata.tags, context)
        parent_id = metadata.parent_request_id
        await validate_parent_id(parent_id, context)
        consumer_id = auth.consumer_id
        if not consumer_id.strip() or "\0" in consumer_id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid consumer ID")
        if not can_write_path(auth.acl.write, metadata.path):
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED, "write access denied"
            )
        try:
            kind = source_type(metadata.path, metadata.filename, metadata.content_type)
        except ParseError as error:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))

        try:
            async with (
                stage_blob(
                    self.settings.storage_dir, upload_bytes(request_iterator, context)
                ) as (digest, temp_name),
                self.database(context) as db,
            ):
                filename = digest.hex()
                title = PurePosixPath(metadata.path).stem
                version_id = str(uuid4())
                job_id = str(uuid4())
                await db.execute(
                    "SELECT pg_advisory_xact_lock(%s)", (blob_lock_key(digest),)
                )
                publish_blob(self.settings.storage_dir, temp_name, filename)
                # The upsert holds the document row lock until the version and job
                # commit without mutating existing tags or deleted_at before publish.
                document = await db.execute(
                    """
                    INSERT INTO kb.documents (id, project_id, path, title, tags, created_by)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (project_id, path) DO UPDATE
                    SET id = kb.documents.id
                    RETURNING id, (xmax = 0)
                    """,
                    (
                        str(uuid4()),
                        auth.project_id,
                        metadata.path,
                        title,
                        tags,
                        consumer_id,
                    ),
                )
                document_id, inserted = await document.fetchone()
                pending_tags = None if inserted else (tags if tags else None)
                await db.execute(
                    """
                    INSERT INTO kb.document_versions
                        (id, document_id, seq, content_sha256, blob_path,
                         source_type, embedding_model, status, created_by, pending_tags)
                    SELECT %s, %s, COALESCE(MAX(seq), 0) + 1, %s, %s, %s, '', 'pending', %s, %s
                    FROM kb.document_versions WHERE document_id = %s
                    """,
                    (
                        version_id,
                        document_id,
                        digest,
                        filename,
                        kind,
                        consumer_id,
                        pending_tags,
                        document_id,
                    ),
                )
                await db.execute(
                    """
                    INSERT INTO kb.ingest_jobs
                        (id, version_id, state, parent_request_id, delegation)
                    VALUES (%s, %s, 'pending', %s, %s)
                    """,
                    (job_id, version_id, parent_id, auth.raw_token),
                )
        except UploadTooLarge:
            await context.abort(
                grpc.StatusCode.RESOURCE_EXHAUSTED, "upload exceeds 30 MiB"
            )
        except OSError as error:
            logger.warning("could not store upload (%s)", type(error).__name__)
            await context.abort(grpc.StatusCode.INTERNAL, "could not store upload")
        return pb.CreateDocumentResponse(job_id=job_id)

    async def GetJob(self, request, context):
        auth = current_auth()
        if not request.job_id or "\0" in request.job_id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid job ID")
        async with self.database(context) as db:
            cursor = await db.execute(
                """
                SELECT j.state, j.last_error, v.seq, v.scanned_page_count,
                       d.path, d.tags, d.deleted_at
                FROM kb.ingest_jobs AS j
                JOIN kb.document_versions AS v ON v.id = j.version_id
                JOIN kb.documents AS d ON d.id = v.document_id
                WHERE j.id = %s AND d.project_id = %s
                """,
                (request.job_id, auth.project_id),
            )
            job = await cursor.fetchone()
        if job is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, "job not found")
        state, error, seq, scanned_page_count, path, doc_tags, deleted_at = job
        allowed = can_write_path(auth.acl.write, path) or (
            deleted_at is None and can_read_document(auth.acl.read, path, doc_tags)
        )
        if not allowed:
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED, "job access denied"
            )
        return pb.GetJobResponse(
            job_id=request.job_id,
            state=JOB_STATES[state],
            error=error,
            version_seq=seq,
            scanned_page_count=scanned_page_count,
        )

    async def Read(self, request, context):
        auth = current_auth()
        scheme, separator, path = request.uri.partition("://")
        if scheme != "kb" or not separator:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "expected kb://<path>"
            )
        await validate_path(path, context)
        if request.outline:
            return await self._read_outline(auth, path, request, context)
        budget = (
            request.max_chars if request.HasField("max_chars") else DEFAULT_READ_CHARS
        )
        if budget == 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "max_chars must be positive"
            )
        response = pb.ReadResponse()
        bytes_left = MAX_READ_BYTES

        async with (
            retrieval_deadline(context) as deadline,
            self.database(context) as db,
        ):
            await set_statement_timeout(db, deadline)
            async with db.cursor(name="read_chunks") as cursor:
                await cursor.execute(
                    """
                    SELECT d.tags, v.seq, c.ord, c.heading_path, c.text, c.page_start, c.page_end
                    FROM kb.documents AS d
                    JOIN kb.document_versions AS v ON v.id = d.active_version_id
                    LEFT JOIN kb.chunks AS c
                        ON c.version_id = d.active_version_id AND c.ord >= %s
                    WHERE d.project_id = %s AND d.path = %s AND d.deleted_at IS NULL
                      AND d.active_version_id IS NOT NULL
                    ORDER BY c.ord
                    """,
                    (request.from_chunk, auth.project_id, path),
                )
                cursor.itersize = 8
                found_document = False
                async for (
                    doc_tags,
                    seq,
                    ord_,
                    heading,
                    content,
                    page_start,
                    page_end,
                ) in cursor:
                    if not found_document:
                        found_document = True
                        if not can_read_document(auth.acl.read, path, doc_tags):
                            await context.abort(
                                grpc.StatusCode.PERMISSION_DENIED, "read access denied"
                            )
                        # The pointer and chunks come from one snapshot, so every
                        # chunk in this response belongs to this version.
                        if (
                            request.HasField("version_seq")
                            and request.version_seq != seq
                        ):
                            await context.abort(
                                grpc.StatusCode.FAILED_PRECONDITION,
                                f"document changed to version {seq}; read again from chunk 0",
                            )
                        response.version_seq = seq
                    if ord_ is None:
                        break
                    chunk = pb.DocumentChunk(
                        uri=request.uri,
                        heading_path=heading,
                        text=content,
                        page_start=page_start,
                        page_end=page_end,
                    )
                    # Include room for the repeated field framing.
                    wire_size = chunk.ByteSize() + 8
                    if response.chunks and (
                        len(content) > budget or wire_size > bytes_left
                    ):
                        response.next_chunk = ord_
                        break
                    response.chunks.append(chunk)
                    # An indivisible first chunk can exceed the requested budget.
                    bytes_left -= wire_size
                    budget -= len(content)
                if not found_document:
                    await context.abort(
                        grpc.StatusCode.NOT_FOUND, "active document not found"
                    )
        return response

    async def _read_outline(self, auth, path: str, request, context):
        response = pb.ReadResponse()
        from_chunk = request.from_chunk if request.HasField("from_chunk") else 0
        async with (
            retrieval_deadline(context) as deadline,
            self.database(context) as db,
        ):
            await db.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )
            await set_statement_timeout(db, deadline)
            cursor = await db.execute(
                """
                SELECT d.tags, v.id, v.seq
                FROM kb.documents AS d
                JOIN kb.document_versions AS v ON v.id = d.active_version_id
                WHERE d.project_id = %s AND d.path = %s AND d.deleted_at IS NULL
                  AND d.active_version_id IS NOT NULL
                """,
                (auth.project_id, path),
            )
            doc = await cursor.fetchone()
            if doc is None:
                await context.abort(
                    grpc.StatusCode.NOT_FOUND, "active document not found"
                )
            doc_tags, version_id, seq = doc
            if not can_read_document(auth.acl.read, path, doc_tags):
                await context.abort(
                    grpc.StatusCode.PERMISSION_DENIED, "read access denied"
                )
            if request.HasField("version_seq") and request.version_seq != seq:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"document changed to version {seq}; read again from chunk 0",
                )
            response.version_seq = seq
            await set_statement_timeout(db, deadline)
            outline_cursor = await db.execute(
                """
                WITH ordered AS (
                    SELECT ord,
                           COALESCE(heading_path, '') AS heading_path,
                           page_start,
                           page_end,
                           CASE
                               WHEN LAG(COALESCE(heading_path, '')) OVER (ORDER BY ord)
                                    IS NOT DISTINCT FROM COALESCE(heading_path, '')
                               THEN 0 ELSE 1
                           END AS is_new
                    FROM kb.chunks
                    WHERE version_id = %s
                ),
                grouped AS (
                    SELECT ord, heading_path, page_start, page_end,
                           SUM(is_new) OVER (ORDER BY ord) AS grp
                    FROM ordered
                )
                SELECT heading_path,
                       MIN(ord) AS chunk_start,
                       MAX(ord) AS chunk_end,
                       MIN(page_start) AS page_start,
                       MAX(page_end) AS page_end
                FROM grouped
                GROUP BY grp, heading_path
                HAVING MIN(ord) >= %s
                ORDER BY chunk_start
                LIMIT %s
                """,
                (version_id, from_chunk, MAX_OUTLINE_ENTRIES + 1),
            )
            bytes_left = MAX_OUTLINE_BYTES
            async for (
                heading_path,
                chunk_start,
                chunk_end,
                page_start,
                page_end,
            ) in outline_cursor:
                entry = pb.OutlineEntry(
                    heading_path=heading_path,
                    chunk_start=chunk_start,
                    chunk_end=chunk_end,
                    page_start=page_start,
                    page_end=page_end,
                )
                wire_size = entry.ByteSize() + 8
                if len(response.outline) >= MAX_OUTLINE_ENTRIES or (
                    response.outline and wire_size > bytes_left
                ):
                    response.next_chunk = chunk_start
                    break
                response.outline.append(entry)
                bytes_left -= wire_size
        return response

    async def List(self, request, context):
        auth = current_auth()
        prefix = request.prefix
        if prefix:
            prefix = prefix.removesuffix("/")
            await validate_path(prefix, context)
            prefix += "/"
        tags = await validate_tags(request.tags, context)
        directories = set()
        response = pb.ListResponse()

        acl_expr, acl_params = read_acl_sql(auth.acl.read, alias="d")
        list_sql = sql.SQL(
            """
            WITH matching AS (
                SELECT d.*, SUBSTRING(d.path FROM %(offset)s) AS relative_path
                FROM kb.documents AS d
                WHERE d.project_id = %(project)s
                  AND d.deleted_at IS NULL
                  AND starts_with(d.path, %(prefix)s)
                  AND (cardinality(%(tags)s::text[]) = 0 OR d.tags && %(tags)s::text[])
                  AND ({acl})
            )
            SELECT d.path, d.title, d.tags, d.relative_path,
                   active.status AS active_version_status, active.seq AS active_version_seq,
                   active.scanned_page_count AS active_scanned_page_count,
                   latest.seq AS latest_version_seq, latest.state AS latest_job_state,
                   COALESCE(latest.created_at, active.created_at, d.created_at) AS updated_at,
                   (SELECT COUNT(*) FROM kb.chunks WHERE version_id = active.id) AS chunk_count
            FROM matching AS d
            LEFT JOIN kb.document_versions AS active
                ON active.id = d.active_version_id AND strpos(d.relative_path, '/') = 0
            LEFT JOIN LATERAL (
                SELECT v.seq, v.created_at, j.state
                FROM kb.document_versions AS v
                LEFT JOIN kb.ingest_jobs AS j ON j.version_id = v.id
                WHERE v.document_id = d.id AND strpos(d.relative_path, '/') = 0
                ORDER BY v.seq DESC LIMIT 1
            ) AS latest ON true
            ORDER BY d.path
            """
        ).format(acl=acl_expr)

        async with self.database(context) as db:
            cursor = db.cursor(row_factory=dict_row)
            await cursor.execute(
                list_sql,
                {
                    "offset": len(prefix) + 1,
                    "project": auth.project_id,
                    "prefix": prefix,
                    "tags": tags,
                    **acl_params,
                },
            )
            async for row in cursor:
                directory, separator, _ = row["relative_path"].partition("/")
                if separator:
                    directories.add(prefix + directory + "/")
                    continue
                document = response.documents.add(
                    path=row["path"],
                    title=row["title"],
                    tags=row["tags"],
                    chunk_count=row["chunk_count"],
                    active_version_status=row["active_version_status"],
                    active_version_seq=row["active_version_seq"],
                    active_scanned_page_count=row["active_scanned_page_count"],
                    latest_version_seq=row["latest_version_seq"],
                    latest_job_state=JOB_STATES.get(row["latest_job_state"]),
                )
                document.updated_at.FromDatetime(row["updated_at"])
        response.directories.extend(sorted(directories))
        return response

    async def DeleteDocument(self, request, context):
        auth = current_auth()
        await validate_path(request.path, context)
        if not can_write_path(auth.acl.write, request.path):
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED, "write access denied"
            )
        async with self.database(context) as db:
            result = await db.execute(
                """
                UPDATE kb.documents SET deleted_at = now()
                WHERE project_id = %s AND path = %s AND deleted_at IS NULL
                """,
                (auth.project_id, request.path),
            )
        if result.rowcount == 0:
            await context.abort(grpc.StatusCode.NOT_FOUND, "document not found")
        return pb.DeleteDocumentResponse()

    async def UpdateTags(self, request, context):
        auth = current_auth()
        await validate_path(request.path, context)
        tags = await validate_tags(request.tags, context)
        if not can_write_path(auth.acl.write, request.path):
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED, "write access denied"
            )
        async with self.database(context) as db:
            result = await db.execute(
                """
                UPDATE kb.documents SET tags = %s
                WHERE project_id = %s AND path = %s AND deleted_at IS NULL
                """,
                (tags, auth.project_id, request.path),
            )
        if result.rowcount == 0:
            await context.abort(grpc.StatusCode.NOT_FOUND, "document not found")
        return pb.UpdateTagsResponse()

import asyncio
import logging
import re
from contextlib import asynccontextmanager
from pathlib import PurePosixPath
from uuid import uuid4

import grpc
import httpx
import psycopg
from knowledge.v1 import knowledge_pb2 as pb
from knowledge.v1 import knowledge_pb2_grpc
from psycopg.rows import dict_row

from .blobs import UploadTooLarge, blob_lock_key, publish_blob, stage_blob
from .config import Settings
from .embeddings import EmbeddingError, Embeddings, QueryTooLarge
from .parsers import ParseError, source_type
from .retrieval import OverlapUnavailable, grep, search

logger = logging.getLogger(__name__)
PROJECT = "default"
DEFAULT_READ_CHARS = 4000
MAX_READ_BYTES = 3 * 1024 * 1024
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


async def retrieval_scope(request, context, tags=()) -> dict:
    scope = request.scope
    if request.HasField("scope"):
        await validate_path(scope.removesuffix("/"), context)
    return {
        "project": PROJECT,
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
    except OverlapUnavailable:
        await context.abort(
            grpc.StatusCode.UNAVAILABLE, "knowledge chunk offsets need recovery"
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
    def __init__(self, settings: Settings):
        self.settings = settings

    @asynccontextmanager
    async def database(self, context):
        try:
            async with await psycopg.AsyncConnection.connect(
                self.settings.database_url, connect_timeout=2
            ) as db:
                yield db
        except psycopg.errors.QueryCanceled:
            raise
        except psycopg.OperationalError as error:
            logger.warning(
                "knowledge database operation failed (%s)", type(error).__name__
            )
            await context.abort(
                grpc.StatusCode.UNAVAILABLE, "knowledge database unavailable"
            )

    async def Search(self, request, context):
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
        scope = await retrieval_scope(request, context, request.tags)
        await validate_parent_id(request.parent_request_id, context)
        async with retrieval_deadline(context) as deadline:
            try:
                async with httpx.AsyncClient(trust_env=False, timeout=None) as client:
                    model, vector = await Embeddings(client, self.settings).query(
                        query, request.parent_request_id, deadline
                    )
            except QueryTooLarge as error:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))
            except EmbeddingError as error:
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
            async with self.database(context) as db:
                return await search(
                    db,
                    scope,
                    query,
                    model,
                    vector,
                    top_k,
                    self.settings.search_max_chars,
                    deadline,
                )

    async def Grep(self, request, context):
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
        scope = await retrieval_scope(request, context)
        async with (
            retrieval_deadline(context) as deadline,
            self.database(context) as db,
        ):
            return await grep(db, scope, pattern, not request.regex, deadline)

    async def CreateDocument(self, request_iterator, context):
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
        consumer_id = metadata.consumer_id if metadata.HasField("consumer_id") else "me"
        if not consumer_id.strip() or "\0" in consumer_id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid consumer ID")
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
                # commit. Read MAX(seq) in a new statement after acquiring the lock.
                document = await db.execute(
                    """
                    INSERT INTO kb.documents (id, project_id, path, title, tags, created_by)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (project_id, path) DO UPDATE
                    SET deleted_at = NULL, tags = EXCLUDED.tags
                    RETURNING id
                    """,
                    (str(uuid4()), PROJECT, metadata.path, title, tags, consumer_id),
                )
                (document_id,) = await document.fetchone()
                await db.execute(
                    """
                    INSERT INTO kb.document_versions
                        (id, document_id, seq, content_sha256, blob_path,
                         source_type, embedding_model, status, created_by)
                    SELECT %s, %s, COALESCE(MAX(seq), 0) + 1, %s, %s, %s, '', 'pending', %s
                    FROM kb.document_versions WHERE document_id = %s
                    """,
                    (
                        version_id,
                        document_id,
                        digest,
                        filename,
                        kind,
                        consumer_id,
                        document_id,
                    ),
                )
                await db.execute(
                    """
                    INSERT INTO kb.ingest_jobs (id, version_id, state, parent_request_id)
                    VALUES (%s, %s, 'pending', %s)
                    """,
                    (job_id, version_id, parent_id),
                )
        except UploadTooLarge:
            await context.abort(
                grpc.StatusCode.RESOURCE_EXHAUSTED, "upload exceeds 10 MiB"
            )
        except OSError as error:
            logger.warning("could not store upload (%s)", type(error).__name__)
            await context.abort(grpc.StatusCode.INTERNAL, "could not store upload")
        return pb.CreateDocumentResponse(job_id=job_id)

    async def GetJob(self, request, context):
        if not request.job_id or "\0" in request.job_id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid job ID")
        async with self.database(context) as db:
            cursor = await db.execute(
                """
                SELECT j.state, j.last_error, v.seq, v.scanned_page_count
                FROM kb.ingest_jobs AS j
                JOIN kb.document_versions AS v ON v.id = j.version_id WHERE j.id = %s
                """,
                (request.job_id,),
            )
            job = await cursor.fetchone()
        if job is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, "job not found")
        state, error, seq, scanned_page_count = job
        return pb.GetJobResponse(
            job_id=request.job_id,
            state=JOB_STATES[state],
            error=error,
            version_seq=seq,
            scanned_page_count=scanned_page_count,
        )

    async def Read(self, request, context):
        scheme, separator, path = request.uri.partition("://")
        if scheme != "kb" or not separator:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "expected kb://<path>"
            )
        await validate_path(path, context)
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
            self.database(context) as db,
            db.cursor(name="read_chunks") as cursor,
        ):
            await cursor.execute(
                """
                SELECT v.seq, c.ord, c.heading_path, c.text, c.page_start, c.page_end
                FROM kb.documents AS d
                JOIN kb.document_versions AS v ON v.id = d.active_version_id
                LEFT JOIN kb.chunks AS c
                    ON c.version_id = d.active_version_id AND c.ord >= %s
                WHERE d.project_id = %s AND d.path = %s AND d.deleted_at IS NULL
                  AND d.active_version_id IS NOT NULL
                ORDER BY c.ord
                """,
                (request.from_chunk, PROJECT, path),
            )
            cursor.itersize = 8
            found_document = False
            async for seq, ord_, heading, content, page_start, page_end in cursor:
                if not found_document:
                    found_document = True
                    # The pointer and chunks come from one snapshot, so every
                    # chunk in this response belongs to this version.
                    if request.HasField("version_seq") and request.version_seq != seq:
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

    async def List(self, request, context):
        prefix = request.prefix
        if prefix:
            prefix = prefix.removesuffix("/")
            await validate_path(prefix, context)
            prefix += "/"
        tags = await validate_tags(request.tags, context)
        directories = set()
        response = pb.ListResponse()

        async with self.database(context) as db:
            cursor = db.cursor(row_factory=dict_row)
            await cursor.execute(
                """
                WITH matching AS (
                    SELECT d.*, SUBSTRING(path FROM %s) AS relative_path
                    FROM kb.documents AS d
                    WHERE project_id = %s AND deleted_at IS NULL AND starts_with(path, %s)
                      AND (cardinality(%s::text[]) = 0 OR tags && %s::text[])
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
                """,
                (len(prefix) + 1, PROJECT, prefix, tags, tags),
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
        await validate_path(request.path, context)
        async with self.database(context) as db:
            result = await db.execute(
                """
                UPDATE kb.documents SET deleted_at = now()
                WHERE project_id = %s AND path = %s AND deleted_at IS NULL
                """,
                (PROJECT, request.path),
            )
        if result.rowcount == 0:
            await context.abort(grpc.StatusCode.NOT_FOUND, "document not found")
        return pb.DeleteDocumentResponse()

    async def UpdateTags(self, request, context):
        await validate_path(request.path, context)
        tags = await validate_tags(request.tags, context)
        async with self.database(context) as db:
            result = await db.execute(
                """
                UPDATE kb.documents SET tags = %s
                WHERE project_id = %s AND path = %s AND deleted_at IS NULL
                """,
                (tags, PROJECT, request.path),
            )
        if result.rowcount == 0:
            await context.abort(grpc.StatusCode.NOT_FOUND, "document not found")
        return pb.UpdateTagsResponse()

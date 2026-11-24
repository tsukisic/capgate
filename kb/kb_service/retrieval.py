import asyncio
from bisect import bisect_left
from dataclasses import dataclass
from fractions import Fraction
from itertools import accumulate

from knowledge.v1 import knowledge_pb2 as pb
from psycopg import sql
from psycopg.rows import class_row

from .auth import ReadACL, read_acl_sql

RECALL_LIMIT = 50
FUSION_LIMIT = 30
RRF_K = 60
GREP_LIMIT = 50
GREP_LINE_CHARS = 1000


def visible_versions_sql(
    read_acl: ReadACL,
) -> tuple[sql.Composed, dict[str, object]]:
    acl_expr, acl_params = read_acl_sql(read_acl, alias="d")
    query = sql.SQL(
        """
        SELECT v.id, v.seq, d.path, v.embedding_model
        FROM kb.documents AS d
        JOIN kb.document_versions AS v ON v.id = d.active_version_id
        WHERE d.project_id = %(project)s AND d.deleted_at IS NULL
          AND (%(scope)s::text = ''
               OR CASE WHEN %(directory)s THEN starts_with(d.path, %(scope)s)
                       ELSE d.path = %(scope)s END)
          AND (cardinality(%(tags)s::text[]) = 0 OR d.tags && %(tags)s::text[])
          AND ({acl})
        """
    ).format(acl=acl_expr)
    return query, acl_params


VECTOR_RECALL = f"""
    WITH nearest AS MATERIALIZED (
        SELECT c.id, c.embedding <=> %(vector)s::vector AS distance
        FROM kb.chunks AS c
        WHERE c.version_id = ANY (%(versions)s::text[])
          AND (c.embedding <=> %(vector)s::vector) < 'NaN'::double precision
        ORDER BY distance
        LIMIT {RECALL_LIMIT}
    )
    SELECT id FROM nearest ORDER BY distance + 0, id
"""

LOAD_CHUNKS = """
    SELECT c.id, v.id AS version_id, v.seq AS version_seq, d.path, c.ord,
           c.heading_path, c.text, c.page_start, c.page_end, c.overlap_chars
    FROM kb.chunks AS hit
    JOIN kb.chunks AS c ON c.version_id = hit.version_id
         AND c.ord BETWEEN hit.ord - 1 AND hit.ord + 1
         AND c.heading_path IS NOT DISTINCT FROM hit.heading_path
    JOIN kb.document_versions AS v ON v.id = c.version_id
    JOIN kb.documents AS d ON d.id = v.document_id
    WHERE hit.id = ANY (%s)
"""

MATCHING_LINES = f"""
    SELECT line.line_ord,
           line.start_offset + pos.first_char AS match_start,
           substring(line.parts[1] FROM greatest(1, least(
               length(line.parts[1]) - {GREP_LINE_CHARS} + 1, pos.first_char
           )) FOR {GREP_LINE_CHARS}) AS excerpt
    FROM (
        SELECT parts, line_ord,
               coalesce(sum(length(parts[1]) + length(parts[2])) OVER (
                   ORDER BY line_ord ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
               ), 0) AS start_offset
        FROM regexp_matches(source.text, '([^\r\n]*)(\r\n|\r|\n|$)', 'g')
             WITH ORDINALITY AS split(parts, line_ord)
    ) AS line
    CROSS JOIN LATERAL (
        SELECT regexp_instr(line.parts[1], %(pattern)s, 1, 1, 0, 'i') AS first_char
    ) AS pos
    WHERE (line.parts[1] <> '' OR line.parts[2] <> '') AND pos.first_char > 0
"""

GREP_MATCHES = f"""
    SELECT hit.match_start, hit.excerpt
    FROM (SELECT %(text)s::text AS text) AS source
    CROSS JOIN LATERAL ({MATCHING_LINES}) AS hit
    ORDER BY hit.line_ord LIMIT %(remaining)s
"""


class OverlapUnavailable(Exception):
    pass


@dataclass(frozen=True)
class Chunk:
    id: int
    version_id: str
    version_seq: int
    path: str
    ord: int
    heading_path: str | None
    text: str
    page_start: int | None
    page_end: int | None
    overlap_chars: int | None

    @property
    def key(self) -> tuple[str, int]:
        return self.version_id, self.ord


async def set_statement_timeout(db, deadline: float) -> None:
    seconds = deadline - asyncio.get_running_loop().time()
    milliseconds = int(min(seconds * 1000, 2**31 - 1))
    if milliseconds < 1:
        raise TimeoutError
    await db.execute(
        "SELECT set_config('statement_timeout', %s, true)", (str(milliseconds),)
    )


async def search(db, scope, read_acl, query, model, vector, top_k, budget, deadline):
    await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    await set_statement_timeout(db, deadline)
    cursor = await db.execute("SELECT pdb.tokenize_jieba(%s::pdb.jieba)", (query,))
    (tokens,) = await cursor.fetchone()
    terms = [token for token in tokens if any(char.isalnum() for char in token)]
    visible_sql, acl_params = visible_versions_sql(read_acl)

    keywords = []
    if terms:
        keyword_sql = sql.SQL(
            """
            WITH visible AS ({visible})
            SELECT c.id
            FROM kb.chunks AS c
            WHERE c.text &&& %(terms)s::text[]
              AND c.version_id = ANY (ARRAY(SELECT id FROM visible))
            ORDER BY pdb.score(c.id) DESC, c.id
            LIMIT {limit}
            """
        ).format(visible=visible_sql, limit=sql.Literal(RECALL_LIMIT))
        await set_statement_timeout(db, deadline)
        cursor = await db.execute(
            keyword_sql, {**scope, **acl_params, "terms": terms}
        )
        keywords = [chunk_id async for (chunk_id,) in cursor]

    vectors = []
    if vector is not None:
        vector_versions_sql = sql.SQL(
            "SELECT id FROM ({visible}) AS v WHERE embedding_model = %(model)s"
        ).format(visible=visible_sql)
        await set_statement_timeout(db, deadline)
        cursor = await db.execute(
            vector_versions_sql, {**scope, **acl_params, "model": model}
        )
        versions = [version_id async for (version_id,) in cursor]
        if versions:
            # Giving the planner actual version IDs lets it cost a narrow
            # B-tree scan against a broad HNSW scan with filtering.
            await db.execute("SET LOCAL hnsw.iterative_scan = relaxed_order")
            await set_statement_timeout(db, deadline)
            cursor = await db.execute(
                VECTOR_RECALL, {"vector": vector, "versions": versions}
            )
            vectors = [chunk_id async for (chunk_id,) in cursor]
    scores = fuse(keywords, vectors)
    hit_ids = list(scores)[:top_k]
    if not hit_ids:
        return pb.SearchResponse()

    await set_statement_timeout(db, deadline)
    cursor = db.cursor(row_factory=class_row(Chunk))
    await cursor.execute(LOAD_CHUNKS, (hit_ids,))
    chunks = {chunk.key: chunk async for chunk in cursor}
    if any(chunk.overlap_chars is None for chunk in chunks.values()):
        raise OverlapUnavailable
    hits = {chunk.id: chunk for chunk in chunks.values() if chunk.id in scores}
    return load_passages(chunks, [hits[hit_id] for hit_id in hit_ids], scores, budget)


def fuse(*routes: list[int]) -> dict[int, Fraction]:
    scores: dict[int, Fraction] = {}
    for route in routes:
        for rank, chunk_id in enumerate(route, start=1):
            scores[chunk_id] = scores.get(chunk_id, 0) + Fraction(1, RRF_K + rank)
    ordered = sorted(scores, key=lambda chunk_id: (-scores[chunk_id], chunk_id))
    return {chunk_id: scores[chunk_id] for chunk_id in ordered[:FUSION_LIMIT]}


def load_passages(chunks, hits, scores, budget):
    strongest = hits[0]
    if len(strongest.text) > budget:
        return pb.SearchResponse(
            results=[
                passage_result(
                    [strongest],
                    strongest,
                    scores,
                    strongest.text[:budget],
                    truncated=True,
                )
            ]
        )

    # Adding a block charges only the text it contributes to the merged span.
    # Reserve the bodies of ranked hits before considering any neighbors.
    selected = {}
    admitted = []

    def add(chunk):
        nonlocal budget
        if chunk.key in selected:
            return True
        previous = selected.get((chunk.version_id, chunk.ord - 1))
        following = selected.get((chunk.version_id, chunk.ord + 1))
        cost = len(chunk.text)
        if previous is not None:
            cost -= chunk.overlap_chars
        if following is not None:
            cost -= following.overlap_chars
        if cost > budget:
            return False
        selected[chunk.key] = chunk
        budget -= cost
        return True

    for hit in hits:
        if not add(hit):
            break
        admitted.append(hit)
    for hit in admitted:
        for ord_ in (hit.ord - 1, hit.ord + 1):
            neighbor = chunks.get((hit.version_id, ord_))
            if neighbor is not None and neighbor.heading_path == hit.heading_path:
                add(neighbor)

    # Each selected span contains a hit. Use the first hit in retrieval order
    # as its citation and emit the spans in that same order.
    span_by_chunk = {}
    span = []
    for chunk in sorted(selected.values(), key=lambda chunk: chunk.key):
        if (
            not span
            or chunk.version_id != span[-1].version_id
            or chunk.ord != span[-1].ord + 1
        ):
            span = []
        span.append(chunk)
        span_by_chunk[chunk.key] = span

    response = pb.SearchResponse()
    emitted = set()
    for hit in admitted:
        span = span_by_chunk[hit.key]
        if span[0].key in emitted:
            continue
        emitted.add(span[0].key)
        text = span[0].text + "".join(
            chunk.text[chunk.overlap_chars :] for chunk in span[1:]
        )
        response.results.append(passage_result(span, hit, scores, text))
    return response


def passage_result(span, hit, scores, text, *, truncated=False):
    return pb.SearchResult(
        chunk=pb.DocumentChunk(
            uri=f"kb://{hit.path}",
            heading_path=hit.heading_path,
            text=text,
            page_start=min(
                (c.page_start for c in span if c.page_start is not None), default=None
            ),
            page_end=max(
                (c.page_end for c in span if c.page_end is not None), default=None
            ),
        ),
        score=float(scores[hit.id]),
        hit_chunk=hit.ord,
        chunk_start=span[0].ord,
        chunk_end=span[-1].ord,
        truncated=truncated,
        version_seq=hit.version_seq,
    )


async def grep(db, scope, read_acl, pattern, literal, deadline):
    await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    await set_statement_timeout(db, deadline)
    # Validate even if the scope contains no rows.
    await db.execute("SELECT '' ~* %s", (pattern,))
    visible_sql, acl_params = visible_versions_sql(read_acl)
    # Match literals against the assembled document before splitting lines. A
    # literal can straddle a boundary even though neither chunk contains it.
    grep_sources_sql = sql.SQL(
        """
        SELECT v.path, v.seq, source.text, source.ordinals, source.widths, source.legacy
        FROM ({visible}) AS v
        CROSS JOIN LATERAL (
            SELECT string_agg(substring(c.text FROM c.overlap_chars + 1), '' ORDER BY c.ord) AS text,
                   array_agg(c.ord ORDER BY c.ord) AS ordinals,
                   array_agg(length(c.text) - c.overlap_chars ORDER BY c.ord) AS widths,
                   bool_or(c.overlap_chars IS NULL) AS legacy
            FROM kb.chunks AS c
            WHERE c.version_id = v.id
        ) AS source
        WHERE source.legacy
           OR (source.text IS NOT NULL AND (NOT %(literal)s OR source.text ~* %(pattern)s))
        ORDER BY v.path
        """
    ).format(visible=visible_sql)
    response = pb.GrepResponse()
    async with db.cursor(name="grep_sources") as sources:
        await set_statement_timeout(db, deadline)
        await sources.execute(
            grep_sources_sql,
            {**scope, **acl_params, "pattern": pattern, "literal": literal},
        )
        while len(response.matches) < GREP_LIMIT:
            # Fetch one document at a time to bound transfer and memory for
            # broad scopes containing large documents.
            await set_statement_timeout(db, deadline)
            row = await sources.fetchone()
            if row is None:
                break
            path, seq, text, ordinals, widths, legacy = row
            if legacy:
                raise OverlapUnavailable

            await set_statement_timeout(db, deadline)
            matches = await db.execute(
                GREP_MATCHES,
                {
                    "text": text,
                    "pattern": pattern,
                    "remaining": GREP_LIMIT - len(response.matches),
                },
            )
            ends = list(accumulate(widths))
            async for start, excerpt in matches:
                # PostgreSQL counts characters from one. A zero-width match
                # at the very end belongs to the final chunk.
                index = min(bisect_left(ends, start), len(ends) - 1)
                response.matches.add(
                    uri=f"kb://{path}",
                    line=excerpt,
                    hit_chunk=ordinals[index],
                    version_seq=seq,
                )
    return response

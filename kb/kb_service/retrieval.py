import asyncio
from bisect import bisect_left
from collections import deque
from dataclasses import dataclass
from fractions import Fraction
from io import StringIO
from itertools import pairwise

from knowledge.v1 import knowledge_pb2 as pb
from psycopg.rows import class_row

from .chunks import OVERLAP_TOKENS, TOKEN

RECALL_LIMIT = 50
FUSION_LIMIT = 30
RRF_K = 60
GREP_LIMIT = 50
GREP_LINE_CHARS = 1000

VISIBLE_VERSIONS = """
    SELECT v.id, v.seq, d.path, v.embedding_model
    FROM kb.documents AS d
    JOIN kb.document_versions AS v ON v.id = d.active_version_id
    WHERE d.project_id = %(project)s AND d.deleted_at IS NULL
      AND (%(scope)s::text = ''
           OR CASE WHEN %(directory)s THEN starts_with(d.path, %(scope)s)
                   ELSE d.path = %(scope)s END)
      AND (cardinality(%(tags)s::text[]) = 0 OR d.tags && %(tags)s::text[])
"""

KEYWORD_RECALL = f"""
    WITH visible AS ({VISIBLE_VERSIONS})
    SELECT c.id
    FROM kb.chunks AS c
    WHERE c.text &&& %(terms)s::text[]
      AND c.version_id = ANY (ARRAY(SELECT id FROM visible))
    ORDER BY pdb.score(c.id) DESC, c.id
    LIMIT {RECALL_LIMIT}
"""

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

# The caller supplies source.text: a candidate chunk for a literal lookup,
# or the reconstructed document for regexes that depend on line boundaries.
MATCHING_LINES = f"""
    SELECT line.line_ord,
           line.start_offset + pos.first_char AS match_start,
           line.start_offset + greatest(1, pos.after_match - 1) AS match_end,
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
        SELECT regexp_instr(line.parts[1], %(pattern)s, 1, 1, 0, 'i') AS first_char,
               regexp_instr(line.parts[1], %(pattern)s, 1, 1, 1, 'i') AS after_match
    ) AS pos
    WHERE (line.parts[1] <> '' OR line.parts[2] <> '') AND pos.first_char > 0
"""

GREP_LINES = f"""
    WITH visible AS ({VISIBLE_VERSIONS}), candidates AS MATERIALIZED (
        SELECT v.path, v.seq, c.version_id, c.ord, c.id, c.text, c.overlap_chars
        FROM visible AS v
        JOIN kb.chunks AS c ON c.version_id = v.id
        WHERE c.text ~* %(pattern)s
    )
    SELECT source.path, source.seq, source.version_id, source.ord, source.overlap_chars,
           hit.match_end, hit.excerpt
    FROM candidates AS source
    CROSS JOIN LATERAL ({MATCHING_LINES}) AS hit
    WHERE hit.match_end > coalesce(source.overlap_chars, 0)
    ORDER BY source.path, source.ord, hit.line_ord, source.id
"""

REGEX_LINES = f"""
    SELECT hit.match_start, hit.excerpt
    FROM (SELECT %(text)s::text AS text) AS source
    CROSS JOIN LATERAL ({MATCHING_LINES}) AS hit
    ORDER BY hit.line_ord LIMIT %(remaining)s
"""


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


async def search(db, scope, query, model, vector, top_k, budget, deadline):
    await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    await set_statement_timeout(db, deadline)
    cursor = await db.execute("SELECT pdb.tokenize_jieba(%s::pdb.jieba)", (query,))
    (tokens,) = await cursor.fetchone()
    terms = [token for token in tokens if any(char.isalnum() for char in token)]
    keywords = []
    if terms:
        await set_statement_timeout(db, deadline)
        cursor = await db.execute(KEYWORD_RECALL, {**scope, "terms": terms})
        keywords = [chunk_id async for (chunk_id,) in cursor]

    vectors = []
    if vector is not None:
        await set_statement_timeout(db, deadline)
        cursor = await db.execute(
            f"SELECT id FROM ({VISIBLE_VERSIONS}) AS v WHERE embedding_model = %(model)s",
            {**scope, "model": model},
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
    hits = {chunk.id: chunk for chunk in chunks.values() if chunk.id in scores}
    return load_passages(chunks, [hits[hit_id] for hit_id in hit_ids], scores, budget)


def fuse(*routes: list[int]) -> dict[int, Fraction]:
    scores: dict[int, Fraction] = {}
    for route in routes:
        for rank, chunk_id in enumerate(route, start=1):
            scores[chunk_id] = scores.get(chunk_id, 0) + Fraction(1, RRF_K + rank)
    ordered = sorted(scores, key=lambda chunk_id: (-scores[chunk_id], chunk_id))
    return {chunk_id: scores[chunk_id] for chunk_id in ordered[:FUSION_LIMIT]}


def legacy_overlap(previous: str, current: str) -> int:
    # Older chunks lack source offsets. Overlap starts on one of the last
    # OVERLAP_TOKENS token boundaries of the preceding chunk.
    starts = deque(
        (match.start() for match in TOKEN.finditer(previous)), maxlen=OVERLAP_TOKENS
    )
    for start in starts:
        length = len(previous) - start
        if length <= len(current) and previous[start:] == current[:length]:
            return length
    return 0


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
    overlaps = {}

    def overlap(left, right):
        if right.overlap_chars is not None:
            return right.overlap_chars
        if left.heading_path != right.heading_path:
            return 0
        if right.key not in overlaps:
            overlaps[right.key] = legacy_overlap(left.text, right.text)
        return overlaps[right.key]

    def add(chunk):
        nonlocal budget
        if chunk.key in selected:
            return True
        previous = selected.get((chunk.version_id, chunk.ord - 1))
        following = selected.get((chunk.version_id, chunk.ord + 1))
        cost = len(chunk.text)
        if previous is not None:
            cost -= overlap(previous, chunk)
        if following is not None:
            cost -= overlap(chunk, following)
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
            right.text[overlap(left, right) :] for left, right in pairwise(span)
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


async def grep_regex(db, scope, pattern, deadline):
    response = pb.GrepResponse()
    versions = await db.execute(
        f"SELECT path, seq, id FROM ({VISIBLE_VERSIONS}) AS visible ORDER BY path",
        scope,
    )
    async for path, seq, version_id in versions:
        await set_statement_timeout(db, deadline)
        chunks = await db.execute(
            "SELECT ord, text, heading_path, overlap_chars FROM kb.chunks "
            "WHERE version_id = %s ORDER BY ord",
            (version_id,),
        )
        source = StringIO()
        ends, ordinals = [], []
        previous = previous_heading = None
        async for ordinal, text, heading, overlap in chunks:
            if overlap is None:
                overlap = 0
                if previous is not None and heading == previous_heading:
                    overlap = legacy_overlap(previous, text)
            source.write(text[overlap:])
            ends.append(source.tell())
            ordinals.append(ordinal)
            previous, previous_heading = text, heading

        await set_statement_timeout(db, deadline)
        matches = await db.execute(
            REGEX_LINES,
            {
                "text": source.getvalue(),
                "pattern": pattern,
                "remaining": GREP_LIMIT - len(response.matches),
            },
        )
        async for start, excerpt in matches:
            # PostgreSQL counts characters from one. A zero-width match at
            # the very end belongs to the final chunk.
            index = min(bisect_left(ends, start), len(ends) - 1)
            response.matches.add(
                uri=f"kb://{path}",
                line=excerpt,
                hit_chunk=ordinals[index],
                version_seq=seq,
            )
        if len(response.matches) == GREP_LIMIT:
            break
    return response


async def grep(db, scope, pattern, literal, deadline):
    await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    await set_statement_timeout(db, deadline)
    # Validate even if the scope contains no rows.
    await db.execute("SELECT '' ~* %s", (pattern,))
    response = pb.GrepResponse()
    if not literal:
        return await grep_regex(db, scope, pattern, deadline)
    legacy = {}
    async with db.cursor(name="grep_lines") as cursor:
        await set_statement_timeout(db, deadline)
        await cursor.execute(GREP_LINES, {**scope, "pattern": pattern})
        cursor.itersize = GREP_LIMIT
        async for (
            path,
            seq,
            version_id,
            ord_,
            overlap_chars,
            end_offset,
            line,
        ) in cursor:
            if overlap_chars is None and ord_ > 0:
                key = version_id, ord_
                if key not in legacy:
                    await set_statement_timeout(db, deadline)
                    previous = await db.execute(
                        """
                        SELECT p.text, c.text
                        FROM kb.chunks AS c
                        JOIN kb.chunks AS p ON p.version_id = c.version_id AND p.ord = c.ord - 1
                           AND p.heading_path IS NOT DISTINCT FROM c.heading_path
                        WHERE c.version_id = %s AND c.ord = %s
                        """,
                        key,
                    )
                    row = await previous.fetchone()
                    legacy[key] = legacy_overlap(*row) if row else 0
                if end_offset <= legacy[key]:
                    continue
            response.matches.add(
                uri=f"kb://{path}", line=line, hit_chunk=ord_, version_seq=seq
            )
            if len(response.matches) == GREP_LIMIT:
                break
    return response

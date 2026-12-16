import asyncio
import math
from bisect import bisect_left
from dataclasses import dataclass
from fractions import Fraction
from itertools import accumulate

from knowledge.v1 import knowledge_pb2 as pb
from psycopg import sql
from psycopg.rows import class_row

from .auth import ReadACL, read_acl_sql
from .chunks import format_chunk_text

RECALL_LIMIT = 50
FUSION_LIMIT = 30
RRF_K = 60
BM25_SPARSE_EXACT_LIMIT = 5
RRF_CONSENSUS_MIDPOINT = 0.20
RRF_CONSENSUS_STEEPNESS = 20.0
GREP_LIMIT = 50
GREP_LINE_CHARS = 1000

# High-frequency function words that only add noise to an OR keyword match.
# Both lists stay short on purpose: recall still comes from the index, and a
# query made entirely of these words falls back to the unfiltered tokens.
# Kept as column-aligned text so the two word lists stay easy to review.
STOPWORDS = frozenset(
    """
    的 了 吗 呢 吧 啊 呀 哦 么 和 与 及 或 在 是 有 没 没有 就 也 都 而 但 却 因为 所以
    如果 那么 这 那 这个 那个 这些 那些 我 你 他 她 它 我们 你们 他们 之 其 于 对 把 被
    从 到 向 给 让 使 会 能 可以 要 一个 一些 什么 怎么 怎样 如何 为什么 哪 哪些 多少
    是否 以及 以上 还是 就是 只是 并且 或者 然后 因此 请 帮忙 告诉 一下 具体 相关
    the a an is are was were be been being of to in on at by for with from as it its this
    that these those and or but if then than so such not no do does did have has had can
    could should would will shall may might must what how why when where which who whom
    i you he she we they my your our their me us them there here about into over under
    """.split()  # noqa: SIM905 - the layout keeps the two word lists comparable
)


def query_terms(tokens) -> list[str]:
    """Return the keyword terms of a query, dropping punctuation and noise words.

    BM25 matches any of the returned terms, so a single stopword no longer
    zeroes the route the way the former conjunction did.
    """
    alphanumeric = [token for token in tokens if any(c.isalnum() for c in token)]
    terms = [token for token in alphanumeric if token.casefold() not in STOPWORDS]
    return terms or alphanumeric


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


MATCH_ANY = """
    WITH visible AS ({visible})
    SELECT c.id
    FROM kb.chunks AS c
    WHERE c.text ||| %(terms)s::text[]
      AND c.version_id = ANY (ARRAY(SELECT id FROM visible))
    ORDER BY pdb.score(c.id) DESC, c.id
    LIMIT {limit}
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

LOAD_CANDIDATES = """
    SELECT c.id, c.version_id, c.heading_path, c.text,
           COALESCE(NULLIF(d.title, ''), d.path) AS doc_title
    FROM kb.chunks AS c
    JOIN kb.document_versions AS v ON v.id = c.version_id
    JOIN kb.documents AS d ON d.id = v.document_id
    WHERE c.id = ANY (%s)
"""

# Re-checked in the loading transaction: the candidates were recalled before an
# external rerank call, so they can have been superseded, deleted or lost
# visibility in the meantime.
VALID_CANDIDATES = """
    SELECT c.id
    FROM kb.chunks AS c
    WHERE c.id = ANY (%(ids)s)
      AND c.version_id = ANY (ARRAY(SELECT id FROM ({visible}) AS v))
"""

LOAD_CHUNKS = """
    SELECT c.id, v.id AS version_id, v.seq AS version_seq, d.path, c.ord,
           c.heading_path, c.text, c.page_start, c.page_end,
           COALESCE(c.overlap_chars, 0) AS overlap_chars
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
    overlap_chars: int

    @property
    def key(self) -> tuple[str, int]:
        return self.version_id, self.ord


@dataclass(frozen=True)
class Candidate:
    """Fused chunk handed to reranking and to the loading transaction."""

    id: int
    version_id: str
    heading_path: str | None
    text: str
    doc_title: str = ""

    def rerank_input(self) -> str:
        return format_chunk_text(self.doc_title, self.heading_path, self.text)


@dataclass(frozen=True)
class Recall:
    keywords: int
    vectors: int
    scores: dict[int, Fraction]
    candidates: list[Candidate]

    @property
    def fused(self) -> int:
        return len(self.scores)


async def set_statement_timeout(db, deadline: float) -> None:
    seconds = deadline - asyncio.get_running_loop().time()
    milliseconds = int(min(seconds * 1000, 2**31 - 1))
    if milliseconds < 1:
        raise TimeoutError
    await db.execute(
        "SELECT set_config('statement_timeout', %s, true)", (str(milliseconds),)
    )


async def recall(
    db,
    scope,
    read_acl,
    query,
    model,
    vector,
    deadline,
    *,
    bm25_max_parallel_workers: int = -1,
):
    """Recall and fuse candidates inside one short, read-only transaction.

    The caller closes this transaction before the external rerank call so the
    database snapshot and its connection are not held across HTTP.
    """
    await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    await set_statement_timeout(db, deadline)
    cursor = await db.execute("SELECT pdb.tokenize_jieba(%s::pdb.jieba)", (query,))
    (tokens,) = await cursor.fetchone()
    terms = query_terms(tokens)
    visible_sql, acl_params = visible_versions_sql(read_acl)

    keywords = []
    if terms:
        if bm25_max_parallel_workers >= 0:
            await db.execute(
                "SELECT set_config('max_parallel_workers_per_gather', %s, true)",
                (str(bm25_max_parallel_workers),),
            )
        keyword_sql = sql.SQL(MATCH_ANY).format(
            visible=visible_sql, limit=sql.Literal(RECALL_LIMIT)
        )
        await set_statement_timeout(db, deadline)
        cursor = await db.execute(keyword_sql, {**scope, **acl_params, "terms": terms})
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
    candidates = []
    if scores:
        await set_statement_timeout(db, deadline)
        cursor = db.cursor(row_factory=class_row(Candidate))
        await cursor.execute(LOAD_CANDIDATES, (list(scores),))
        loaded = {candidate.id: candidate async for candidate in cursor}
        candidates = [loaded[chunk_id] for chunk_id in scores if chunk_id in loaded]
    return Recall(
        keywords=len(keywords),
        vectors=len(vectors),
        scores=scores,
        candidates=candidates,
    )


async def load(db, scope, read_acl, recall, order, scores, top_k, budget, deadline):
    """Load passages for the ordered candidates in a second short transaction.

    ``order`` and ``scores`` come from fusion or from an external rerank call,
    so every candidate is re-checked against the active version and the read
    ACL before its neighbors are loaded.
    """
    await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    await set_statement_timeout(db, deadline)
    visible_sql, acl_params = visible_versions_sql(read_acl)
    validate_sql = sql.SQL(VALID_CANDIDATES).format(visible=visible_sql)
    await set_statement_timeout(db, deadline)
    cursor = await db.execute(validate_sql, {**scope, **acl_params, "ids": order})
    still_visible = {chunk_id async for (chunk_id,) in cursor}
    hit_ids = [chunk_id for chunk_id in order if chunk_id in still_visible][:top_k]
    if not hit_ids:
        return []

    await set_statement_timeout(db, deadline)
    cursor = db.cursor(row_factory=class_row(Chunk))
    await cursor.execute(LOAD_CHUNKS, (hit_ids,))
    chunks = {chunk.key: chunk async for chunk in cursor}
    candidate_ids = {candidate.id for candidate in recall.candidates}
    hits = {chunk.id: chunk for chunk in chunks.values() if chunk.id in candidate_ids}
    ordered_hits = [hits[chunk_id] for chunk_id in hit_ids if chunk_id in hits]
    if not ordered_hits:
        return []
    return load_passages(
        chunks,
        ordered_hits,
        scores,
        budget,
    )


def bm25_consensus_weight(keywords: list[int], vectors: list[int]) -> Fraction:
    """Scale BM25's RRF weight by dimensionless overlap with dense recall.

    Sparse exact-match hits (e.g. error codes) and vector-degraded queries keep
    full weight, while large non-overlapping keyword sets (such as cross-lingual
    noise) are smoothly attenuated so they do not crowd out dense candidates.
    """
    if not keywords:
        return Fraction(0)
    if not vectors or len(keywords) <= BM25_SPARSE_EXACT_LIMIT:
        return Fraction(1)
    overlap_ratio = len(set(keywords) & set(vectors)) / min(
        len(keywords), len(vectors)
    )
    weight = 1.0 / (
        1.0
        + math.exp(
            -RRF_CONSENSUS_STEEPNESS * (overlap_ratio - RRF_CONSENSUS_MIDPOINT)
        )
    )
    return Fraction(round(weight * 1000), 1000)


def fuse(keywords: list[int], vectors: list[int]) -> dict[int, Fraction]:
    scores: dict[int, Fraction] = {}
    bm25_weight = bm25_consensus_weight(keywords, vectors)
    if bm25_weight > 0:
        for rank, chunk_id in enumerate(keywords, start=1):
            scores[chunk_id] = scores.get(chunk_id, Fraction(0)) + bm25_weight * Fraction(
                1, RRF_K + rank
            )
    for rank, chunk_id in enumerate(vectors, start=1):
        scores[chunk_id] = scores.get(chunk_id, Fraction(0)) + Fraction(1, RRF_K + rank)
    ordered = sorted(scores, key=lambda chunk_id: (-scores[chunk_id], chunk_id))
    return {chunk_id: scores[chunk_id] for chunk_id in ordered[:FUSION_LIMIT]}


def _same_section(a: Chunk, b: Chunk) -> bool:
    return a.version_id == b.version_id and (a.heading_path or "") == (
        b.heading_path or ""
    )


def load_passages(chunks, hits, scores, budget):
    strongest = hits[0]
    if len(strongest.text) > budget:
        return [
            passage_result(
                [strongest],
                strongest,
                scores,
                strongest.text[:budget],
                truncated=True,
            )
        ]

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
        if previous is not None and _same_section(previous, chunk):
            cost -= chunk.overlap_chars
        if following is not None and _same_section(chunk, following):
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
            if neighbor is not None and _same_section(neighbor, hit):
                add(neighbor)

    # Each selected span contains a hit. Use the first hit in retrieval order
    # as its citation and emit the spans in that same order.
    span_by_chunk = {}
    span = []
    for chunk in sorted(selected.values(), key=lambda chunk: chunk.key):
        if (
            not span
            or not _same_section(span[-1], chunk)
            or chunk.ord != span[-1].ord + 1
        ):
            span = []
        span.append(chunk)
        span_by_chunk[chunk.key] = span

    results = []
    emitted = set()
    for hit in admitted:
        span = span_by_chunk[hit.key]
        if span[0].key in emitted:
            continue
        emitted.add(span[0].key)
        text = span[0].text + "".join(
            chunk.text[chunk.overlap_chars :] for chunk in span[1:]
        )
        results.append(passage_result(span, hit, scores, text))
    return results


def passage_result(span, hit, scores, text, *, truncated=False):
    # Report the active ranking stage's score: rerank relevance_score when
    # reranked, otherwise the reciprocal rank fusion value.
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
        SELECT v.path, v.seq, source.text, source.ordinals, source.widths
        FROM ({visible}) AS v
        CROSS JOIN LATERAL (
            SELECT string_agg(substring(c.text FROM COALESCE(c.overlap_chars, 0) + 1), '' ORDER BY c.ord) AS text,
                   array_agg(c.ord ORDER BY c.ord) AS ordinals,
                   array_agg(length(c.text) - COALESCE(c.overlap_chars, 0) ORDER BY c.ord) AS widths
            FROM kb.chunks AS c
            WHERE c.version_id = v.id
        ) AS source
        WHERE source.text IS NOT NULL AND (NOT %(literal)s OR source.text ~* %(pattern)s)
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
            path, seq, text, ordinals, widths = row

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

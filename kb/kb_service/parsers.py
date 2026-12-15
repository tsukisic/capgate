"""File type selection and the isolated parser process entry point."""

import asyncio
import json
import re
import sys
import unicodedata
from collections import defaultdict
from collections.abc import Callable
from contextlib import redirect_stdout
from dataclasses import asdict, dataclass
from pathlib import Path

from .blobs import MAX_UPLOAD_BYTES
from .chunks import Chunk, split_document
from .config import (
    parse_timeout_seconds,
    parser_memory_limit_bytes,
    parser_output_limit_bytes,
)


class ParseError(Exception):
    def __init__(self, message: str, *, scanned_page_count: int | None = None):
        super().__init__(message)
        self.scanned_page_count = scanned_page_count


@dataclass(frozen=True)
class ParsedDocument:
    markdown: str
    # Sorted, non-overlapping, half-open character ranges in markdown.
    pages: tuple[tuple[int, int, int], ...] = ()
    scanned_page_count: int | None = None


@dataclass(frozen=True)
class ChunkedDocument:
    chunks: list[Chunk]
    scanned_page_count: int | None


_PRESERVE_CJK_PUNCT_RE = re.compile(r"([，！？；：（）]+)")


def _normalize_text(text: str) -> str:
    if text.isascii():
        return text
    parts = _PRESERVE_CJK_PUNCT_RE.split(text)
    if len(parts) == 1:
        return unicodedata.normalize("NFKC", text)
    return "".join(
        part if i % 2 else unicodedata.normalize("NFKC", part)
        for i, part in enumerate(parts)
    )


def parse_utf8(path: Path) -> ParsedDocument:
    return ParsedDocument(_normalize_text(path.read_bytes().decode("utf-8-sig")))


def parse_html(path: Path) -> ParsedDocument:
    from bs4 import BeautifulSoup
    from markdownify import MarkdownConverter

    soup = BeautifulSoup(path.read_bytes(), "html.parser")
    for element in soup.select("head, script, style, template, noscript, [hidden]"):
        element.decompose()
    markdown = MarkdownConverter(
        heading_style="ATX", table_infer_header=True
    ).convert_soup(soup)
    return ParsedDocument(_normalize_text(markdown))


_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")
_ATX_RE = re.compile(r"^(#{1,6})[ \t]+(.+?)(?:[ \t]+#+)?[ \t]*$")
_PLAIN_MD_RE = re.compile(r"\*\*|__|`|\*(?=\S)|(?<=\S)\*")
_PREFIX_RE = re.compile(
    r"^(?:(?:chapter|part|section|appendix)\s+(?:\d+|[ivxlcdm]+|[a-z])|\d+(?:\s+\d+)*)\s+(?=\S)"
)
_CODE_RE = re.compile(
    r"^(?:!|//|/\*|include\s*[<\"']|define\s+[A-Za-z_]\w*|ifdef\b|ifndef\b|endif\b|pragma\b|undef\b|elif\b|"
    r"(?i:TODO|FIXME|XXX|HACK|NOLINT|NOQA)\b|(?i:NOTE|WARN|WARNING|BUG)\s*:|(?:\$|>>?)\s+\S|"
    r"(?:export|import|from|def|class|func|return|package|const|let|var|sudo|curl|wget|docker|kubectl|git|go|"
    r"python3?|pip|uv|npm|apt|brew|chmod|chown|mkdir|rm|cp|mv|cd|ls|cat|grep|sed|awk|echo|psql|redis-cli)\s+\S)|"
    r"https?://|(?:^|\s)(?:/(?:usr|etc|var|tmp|bin|opt|home|dev|proc|sys|lib)/|\./|~/)\S*|"
    r"(?:\b[a-z_][a-z0-9_.]*|\b[A-Z_]{2,})\s*(?:==|!=|:=|<=|>=|=>|->|\+=|-=|=)\s*\S|"
    r"\b[a-z_][a-z0-9_.]*\([^)]*\)|\s--?[a-zA-Z][a-zA-Z0-9-]*\b|[{};\\]$"
)
_LETTER_RE = re.compile(r"[A-Za-z\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af]")
_PAGE_NOISE_RE = re.compile(r"^(?:page\s+)?(?:\d+|[ivxlcdm]+)(?:\s*(?:/|of)\s*\d+)?$", re.IGNORECASE)
_ABBREV_END_RE = re.compile(r"\b(?:Inc|Ltd|Jr|Sr|Dr|Mr|Ms|St|vs|etc|U\.S)\.$")


def _norm_heading(text: str) -> tuple[str, str]:
    plain = _PLAIN_MD_RE.sub("", text).strip()
    norm = re.sub(r"[^\w]+", " ", re.sub(r"\[\d+\]", "", plain).casefold(), flags=re.UNICODE).strip()
    return plain, norm


def _is_noise_heading(plain: str, running_header: bool) -> bool:
    words = plain.split()
    return bool(
        running_header or not _LETTER_RE.search(plain) or _PAGE_NOISE_RE.match(plain)
        or (len(plain) <= 2 and plain.isascii()) or len(plain) > 120
        or (len(words) >= 3 and all(len(w) == 1 for w in words)) or re.match(r"^[a-z]+\s+[a-z]", plain)
        or (plain.endswith((".", "。", ",", "，")) and not _ABBREV_END_RE.search(plain))
    )


def _step_fence(line: str, fence: tuple[str, int] | None) -> tuple[bool, tuple[str, int] | None]:
    if not (m := _FENCE_RE.match(line)):
        return False, fence
    mark = m.group(1)
    return True, (mark[0], len(mark)) if fence is None else (
        None if mark[0] == fence[0] and len(mark) >= fence[1] else fence
    )


def _build_toc_index(toc: list[list]) -> tuple[dict[int, list[tuple[int, int, str, str]]], int]:
    by_page: dict[int, list[tuple[int, int, str, str]]] = defaultdict(list)
    max_level = 0
    for idx, entry in enumerate(toc):
        if len(entry) >= 3 and int(entry[2]) > 0 and (norm := _norm_heading(_normalize_text(str(entry[1])))[1]):
            level = max(1, min(6, int(entry[0])))
            max_level = max(max_level, level)
            by_page[int(entry[2])].append((idx, level, norm, _PREFIX_RE.sub("", norm, count=1).strip()))
    return by_page, max_level


def _match_toc(c_norm: str, page: int, toc_by_page: dict) -> tuple[int, int] | None:
    if len(c_norm) < 2:
        return None
    c_bare = _PREFIX_RE.sub("", c_norm, count=1).strip()
    nearby = [e for p in (page, page - 1, page + 1) for e in toc_by_page.get(p, ())]
    for idx, level, t_norm, t_bare in nearby:
        if c_norm in (t_norm, t_bare) or (c_bare and c_bare in (t_norm, t_bare)):
            return idx, level
    for idx, level, t_norm, t_bare in nearby:
        if len(c_bare) >= 4 and len(t_bare) >= 4 and (
            t_norm.startswith(c_norm) or c_norm.startswith(t_norm)
            or t_bare.startswith(c_bare) or c_bare.startswith(t_bare)
            or (len(c_bare) >= 8 and (c_bare in t_bare or t_bare in c_bare))
        ):
            return idx, level
    return None


def _running_headers(page_chunks: list[dict]) -> set[str]:
    by_norm: dict[str, set[int]] = defaultdict(set)
    for chunk in page_chunks:
        fence = None
        for line in chunk["text"].splitlines():
            toggled, fence = _step_fence(line, fence)
            if not toggled and fence is None and (m := _ATX_RE.match(line)) and (n := _norm_heading(m.group(2))[1]):
                by_norm[n].add(chunk["metadata"]["page"])
    return {
        n for n, pgs in by_norm.items()
        if len(pgs) >= 3 and any(b - a <= 2 for a, b in zip(sorted(pgs), sorted(pgs)[1:]))
    }


def _sanitize_pdf_page(
    text: str, page: int, toc_by_page: dict, max_toc_level: int, running: set[str]
) -> str:
    has_toc, out, fence, prev_toc_id = bool(toc_by_page), [], None, None
    for line in text.splitlines():
        toggled, fence = _step_fence(line, fence)
        if toggled or fence is not None or not (m := _ATX_RE.match(line)):
            if toggled or fence is not None or line.strip():
                prev_toc_id = None
            out.append(line)
            continue
        level, body = len(m.group(1)), m.group(2).strip()
        plain, norm = _norm_heading(body)
        if _CODE_RE.search(plain):
            prev_toc_id = None
            out.append(body)
        elif has_toc and (matched := _match_toc(norm, page, toc_by_page)):
            toc_id, toc_level = matched
            last = next((k for k in range(len(out) - 1, -1, -1) if out[k].strip()), -1)
            if prev_toc_id == toc_id and last >= 0 and out[last].startswith("#"):
                if _norm_heading(out[last].lstrip("# "))[1] != norm:
                    out[last] = f"{out[last]} {body}"
                continue
            prev_toc_id = toc_id
            out.append(f"{'#' * toc_level} {body}")
        else:
            prev_toc_id = None
            demote = (has_toc and (level == 1 or level > max(3, max_toc_level))) or _is_noise_heading(plain, norm in running)
            out.append(body if demote else line)
    return "\n".join(out)


def parse_pdf(path: Path) -> ParsedDocument:
    import pymupdf

    try:
        pdf = pymupdf.open(path, filetype="pdf")
    except pymupdf.FileDataError as error:
        raise ParseError("invalid PDF") from error
    with pdf:
        if not pdf.is_pdf or not pdf.page_count:
            raise ParseError("invalid PDF")
        if pdf.needs_pass:
            raise ParseError("PDF requires a password")

        text_pages = [page.number for page in pdf if page.get_text().strip()]
        scanned_page_count = pdf.page_count - len(text_pages)
        if not text_pages:
            raise ParseError(
                "扫描件需要 OCR，当前不支持", scanned_page_count=scanned_page_count
            )
        toc_by_page, max_toc_level = _build_toc_index(pdf.get_toc())

        # 0.3.4 uses rule-based Markdown conversion with the locked
        # dependencies. Keep library diagnostics off the JSON pipe.
        with redirect_stdout(sys.stderr):
            import pymupdf4llm

            page_chunks = pymupdf4llm.to_markdown(
                pdf, pages=text_pages, page_chunks=True, ignore_images=True
            )

    for chunk in page_chunks:
        chunk["text"] = _normalize_text(chunk["text"])
    running = _running_headers(page_chunks)
    markdown_parts = []
    pages = []
    start = 0
    for chunk in page_chunks:
        page_num = chunk["metadata"]["page"]
        text = _sanitize_pdf_page(
            chunk["text"].strip("\n"), page_num, toc_by_page, max_toc_level, running
        )
        if not text.strip():
            continue
        end = start + len(text)
        pages.append((start, end, page_num))
        markdown_parts.append(text)
        start = end + 2  # The two separating newlines have no source page.
    return ParsedDocument("\n\n".join(markdown_parts), tuple(pages), scanned_page_count)


PARSERS: dict[str, Callable[[Path], ParsedDocument]] = {
    "markdown": parse_utf8,
    "text": parse_utf8,
    "html": parse_html,
    "pdf": parse_pdf,
}
MIME_TYPES = {
    "text/markdown": "markdown",
    "text/plain": "text",
    "text/html": "html",
    "application/pdf": "pdf",
}
EXTENSIONS = {
    ".md": "markdown",
    ".markdown": "markdown",
    ".txt": "text",
    ".html": "html",
    ".htm": "html",
    ".pdf": "pdf",
}
# A 600-page born-digital book takes about 20 seconds; the limit leaves room
# for larger files within the upload size cap.
PARSE_TIMEOUT = parse_timeout_seconds()
PARSER_OUTPUT_LIMIT = parser_output_limit_bytes()


def source_type(path: str, filename: str, content_type: str) -> str:
    mime = content_type.partition(";")[0].strip().lower()
    if mime in MIME_TYPES:
        return MIME_TYPES[mime]
    if mime in ("", "application/octet-stream"):
        kind = EXTENSIONS.get(Path(filename or path).suffix.lower())
        if kind is not None:
            return kind
    raise ParseError("supported file types are Markdown, plain text, HTML and PDF")


def parser_command(kind: str, blob: Path) -> tuple[str, ...]:
    return sys.executable, "-m", "kb_service.parsers", kind, str(blob)


async def parse_document(kind: str, blob: Path) -> ChunkedDocument:
    process = await asyncio.create_subprocess_exec(
        *parser_command(kind, blob.resolve()),
        cwd=Path(__file__).resolve().parents[1],
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    pipe = process.stdout
    assert pipe is not None  # stdout=PIPE
    try:
        async with asyncio.timeout(PARSE_TIMEOUT):
            try:
                await pipe.readexactly(PARSER_OUTPUT_LIMIT + 1)
            except asyncio.IncompleteReadError as eof:
                stdout = eof.partial
            else:
                raise ParseError("parser output exceeds byte limit")
            await process.wait()
    except (ParseError, TimeoutError, asyncio.CancelledError) as error:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        # Drain in bounded reads so a paused pipe can close and wait() can finish.
        while await pipe.read(64 * 1024):
            pass
        await process.wait()
        if isinstance(error, TimeoutError):
            raise ParseError("parser timed out") from error
        raise

    if process.returncode != 0:
        raise ParseError(f"parser exited with status {process.returncode}")
    try:
        payload = json.loads(stdout)
    except ValueError as error:
        raise ParseError("parser returned invalid output") from error
    if "error" in payload:
        raise ParseError(
            payload["error"], scanned_page_count=payload.get("scanned_page_count")
        )
    return ChunkedDocument(
        [Chunk(**chunk) for chunk in payload["chunks"]],
        payload["scanned_page_count"],
    )


def limit_parser_memory() -> None:
    # macOS does not enforce RLIMIT_AS. Linux applies it before importing
    # the format libraries and accessing the uploaded file.
    if sys.platform != "linux":
        return
    import resource

    try:
        limit = parser_memory_limit_bytes()
        soft, hard = resource.getrlimit(resource.RLIMIT_AS)
        limit = min(
            value for value in (limit, soft, hard) if value != resource.RLIM_INFINITY
        )
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    except ValueError as error:
        raise ParseError(str(error)) from error


def main(kind: str, filename: str) -> None:
    try:
        limit_parser_memory()
        path = Path(filename)
        if path.stat().st_size > MAX_UPLOAD_BYTES:
            raise ParseError("upload exceeds 30 MiB")
        parsed = PARSERS[kind](path)
        if "\0" in parsed.markdown:
            raise ParseError(
                "document contains a NUL character",
                scanned_page_count=parsed.scanned_page_count,
            )
        chunks = split_document(parsed)
        if not chunks:
            raise ParseError(
                "document contains no text",
                scanned_page_count=parsed.scanned_page_count,
            )
        payload = {
            "chunks": [asdict(chunk) for chunk in chunks],
            "scanned_page_count": parsed.scanned_page_count,
        }
        output = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    except UnicodeDecodeError:
        payload = {"error": "document must be UTF-8"}
    except ParseError as error:
        payload = {"error": str(error), "scanned_page_count": error.scanned_page_count}
    except MemoryError:
        payload = {"error": "parser memory limit exceeded"}
    except OSError:
        payload = {"error": "original file could not be read"}
    else:
        sys.stdout.buffer.write(output)
        return
    print(json.dumps(payload))


if __name__ == "__main__":
    main(*sys.argv[1:])

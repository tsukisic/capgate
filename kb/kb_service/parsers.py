"""File type selection and the isolated parser process entry point."""

import asyncio
import json
import sys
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


def parse_utf8(path: Path) -> ParsedDocument:
    return ParsedDocument(path.read_bytes().decode("utf-8-sig"))


def parse_html(path: Path) -> ParsedDocument:
    from bs4 import BeautifulSoup
    from markdownify import MarkdownConverter

    soup = BeautifulSoup(path.read_bytes(), "html.parser")
    for element in soup.select("head, script, style, template, noscript, [hidden]"):
        element.decompose()
    markdown = MarkdownConverter(
        heading_style="ATX", table_infer_header=True
    ).convert_soup(soup)
    return ParsedDocument(markdown)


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

        # 0.3.4 uses rule-based Markdown conversion with the locked
        # dependencies. Keep library diagnostics off the JSON pipe.
        with redirect_stdout(sys.stderr):
            import pymupdf4llm

            page_chunks = pymupdf4llm.to_markdown(
                pdf, pages=text_pages, page_chunks=True, ignore_images=True
            )

    markdown_parts = []
    pages = []
    start = 0
    for chunk in page_chunks:
        text = chunk["text"].strip("\n")
        if not text.strip():
            continue
        end = start + len(text)
        pages.append((start, end, chunk["metadata"]["page"]))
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
            raise ParseError("upload exceeds 10 MiB")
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

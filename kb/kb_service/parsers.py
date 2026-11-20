"""File type selection and the isolated parser process entry point."""

import asyncio
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path


class ParseError(Exception):
    pass


@dataclass(frozen=True)
class ParsedDocument:
    markdown: str
    # Sorted, non-overlapping, half-open character ranges in markdown.
    pages: tuple[tuple[int, int, int], ...] = ()


def parse_utf8(path: Path) -> ParsedDocument:
    markdown = path.read_bytes().decode("utf-8-sig")
    if "\0" in markdown:
        raise ParseError("document contains a NUL character")
    return ParsedDocument(markdown)


# UTF-8 plain text is already valid Markdown. Future parsers return the
# converted Markdown and offsets in that exact string.
PARSERS: dict[str, Callable[[Path], ParsedDocument]] = {
    "markdown": parse_utf8,
    "text": parse_utf8,
}
MIME_TYPES = {"text/markdown": "markdown", "text/plain": "text"}
EXTENSIONS = {".md": "markdown", ".markdown": "markdown", ".txt": "text"}
PARSE_TIMEOUT = 30


def source_type(path: str, filename: str, content_type: str) -> str:
    mime = content_type.partition(";")[0].strip().lower()
    if mime in MIME_TYPES:
        return MIME_TYPES[mime]
    if mime in ("", "application/octet-stream"):
        kind = EXTENSIONS.get(Path(filename or path).suffix.lower())
        if kind is not None:
            return kind
    raise ParseError("supported file types are Markdown and plain text")


def parser_command(kind: str, blob: Path) -> tuple[str, ...]:
    return sys.executable, "-m", "kb_service.parsers", kind, str(blob)


async def parse_document(kind: str, blob: Path) -> ParsedDocument:
    process = await asyncio.create_subprocess_exec(
        *parser_command(kind, blob.resolve()),
        cwd=Path(__file__).resolve().parents[1],
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    output = asyncio.create_task(process.communicate())
    try:
        async with asyncio.timeout(PARSE_TIMEOUT):
            stdout, _ = await asyncio.shield(output)
    except (TimeoutError, asyncio.CancelledError) as error:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        await output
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
        raise ParseError(payload["error"])
    return ParsedDocument(
        payload["markdown"], tuple(tuple(span) for span in payload["pages"])
    )


def main(kind: str, filename: str) -> None:
    try:
        parsed = PARSERS[kind](Path(filename))
    except UnicodeDecodeError:
        payload = {"error": "document must be UTF-8"}
    except ParseError as error:
        payload = {"error": str(error)}
    except OSError:
        payload = {"error": "original file could not be read"}
    else:
        payload = {"markdown": parsed.markdown, "pages": parsed.pages}
    print(json.dumps(payload, ensure_ascii=True))


if __name__ == "__main__":
    main(*sys.argv[1:])

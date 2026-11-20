import re
from bisect import bisect_left, bisect_right
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .parsers import ParsedDocument

TARGET_TOKENS = 500
OVERLAP_TOKENS = 50
CJK = r"\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af\uf900-\ufaff\U00020000-\U000323af"
TOKEN = re.compile(rf"[{CJK}]|(?:(?![{CJK}])\w){{1,12}}|[^\s\w]")
LINE_END = re.compile(r"\r\n?|\n")
ATOMIC_BLOCKS = {"table_open", "fence", "code_block"}


@dataclass(frozen=True)
class Chunk:
    ord: int
    heading_path: str
    text: str
    page_start: int | None
    page_end: int | None
    overlap_chars: int = 0

    def embedding_input(self, title: str) -> str:
        return "\n".join(part for part in (title, self.heading_path, self.text) if part)


@dataclass(frozen=True)
class Unit:
    start: int
    weight: int = 1
    atomic: bool = False


def units(
    markdown: str, start: int, end: int, blocks: list[tuple[int, int]]
) -> Iterator[Unit]:
    for block_start, block_end in blocks:
        yield from (
            Unit(match.start())
            for match in TOKEN.finditer(markdown, start, block_start)
        )
        weight = sum(1 for _ in TOKEN.finditer(markdown, block_start, block_end))
        yield Unit(block_start, max(1, weight), atomic=True)
        start = block_end
    yield from (Unit(match.start()) for match in TOKEN.finditer(markdown, start, end))


def chunk_ranges(
    markdown: str, start: int, end: int, blocks: list[tuple[int, int]]
) -> Iterator[tuple[int, int]]:
    window: list[Unit] = []
    weight = 0
    chunk_start = start
    for unit in units(markdown, start, end, blocks):
        if window and weight + unit.weight > TARGET_TOKENS:
            yield chunk_start, unit.start
            overlap: list[Unit] = []
            weight = 0
            budget = min(OVERLAP_TOKENS, TARGET_TOKENS - unit.weight)
            for previous in reversed(window):
                if previous.atomic or weight + previous.weight > budget:
                    break
                weight += previous.weight
                overlap.append(previous)
            window = overlap[::-1]
            chunk_start = window[0].start if window else unit.start
        window.append(unit)
        weight += unit.weight
    if window:
        yield chunk_start, end


def split_document(document: "ParsedDocument") -> list[Chunk]:
    from markdown_it import MarkdownIt

    markdown = document.markdown
    # markdown-it's source maps count CRLF and CR as single line endings.
    offsets = [
        0,
        *(match.end() for match in LINE_END.finditer(markdown)),
        len(markdown),
    ]
    tokens = MarkdownIt("commonmark").enable("table").parse(markdown)
    page_starts = [start for start, _, _ in document.pages]
    page_ends = [end for _, end, _ in document.pages]
    chunks: list[Chunk] = []
    headings: list[tuple[int, str]] = []
    blocks: list[tuple[int, int]] = []
    section_start = 0

    def append_section(end: int) -> None:
        heading_path = " > ".join(title for _, title in headings)
        previous_stop = section_start
        for start, stop in chunk_ranges(markdown, section_start, end, blocks):
            first = bisect_right(page_ends, start)
            after_last = bisect_left(page_starts, stop)
            page_start = page_end = None
            if first < after_last:
                page_start = document.pages[first][2]
                page_end = document.pages[after_last - 1][2]
            chunks.append(
                Chunk(
                    len(chunks),
                    heading_path,
                    markdown[start:stop],
                    page_start,
                    page_end,
                    max(0, previous_stop - start),
                )
            )
            previous_stop = stop

    for index, token in enumerate(tokens):
        if token.map is None:
            continue
        first_line, after_last_line = token.map
        if token.type == "heading_open" and token.level == 0:
            append_section(offsets[first_line])
            if chunks:
                section_start = offsets[first_line]
            blocks.clear()
            level = int(token.tag[1:])
            while headings and headings[-1][0] >= level:
                headings.pop()
            headings.append((level, heading_text(tokens[index + 1])))
        elif token.type in ATOMIC_BLOCKS:
            blocks.append((offsets[first_line], offsets[after_last_line]))
    append_section(len(markdown))
    return chunks


def heading_text(inline) -> str:
    # Keep the words of a heading and drop inline markup such as **bold**,
    # which PDF conversion emits for styled headings.
    parts = [
        child.content
        for child in inline.children or ()
        if child.type in ("text", "code_inline")
    ]
    return "".join(parts).strip() or inline.content

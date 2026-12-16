import re
from bisect import bisect_left, bisect_right
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .parsers import ParsedDocument

TARGET_TOKENS = 500
CHUNK_LIMIT = TARGET_TOKENS
MIN_CHUNK_CHARS = 80
OVERLAP_TOKENS = 50
CJK = r"\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af\uf900-\ufaff\U00020000-\U000323af"
TOKEN = re.compile(rf"[{CJK}]|(?:(?![{CJK}])\w){{1,12}}|[^\s\w]")
LINE_END = re.compile(r"\r\n?|\n")
ATOMIC_BLOCKS = {"table_open", "fence", "code_block"}


def format_chunk_text(
    title: str | None, heading_path: str | None, text: str
) -> str:
    return "\n".join(part for part in (title, heading_path, text) if part)


@dataclass(frozen=True)
class Chunk:
    ord: int
    heading_path: str
    text: str
    page_start: int | None
    page_end: int | None
    overlap_chars: int = 0

    def embedding_input(self, title: str) -> str:
        return format_chunk_text(title, self.heading_path, self.text)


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


def _can_merge(markdown: str, left: tuple, right: tuple) -> bool:
    return (not (left[2] and right[2] and left[2] != right[2])) and (
        sum(1 for _ in TOKEN.finditer(markdown, left[0], right[1])) <= CHUNK_LIMIT
    )


def _combine_spans(left: tuple, right: tuple, *, right_heading: bool) -> tuple:
    hp = (right[2] or left[2]) if right_heading else (left[2] or right[2])
    ps = min((p for p in (left[3], right[3]) if p is not None), default=None)
    pe = max((p for p in (left[4], right[4]) if p is not None), default=None)
    return (left[0], right[1], hp, ps, pe)


def _merge_small_spans(markdown: str, spans: list[tuple]) -> list[Chunk]:
    merged: list[tuple] = []
    for i in range(len(spans)):
        curr = spans[i]
        if curr[1] - curr[0] < MIN_CHUNK_CHARS and merged and _can_merge(markdown, merged[-1], curr):
            merged[-1] = _combine_spans(merged[-1], curr, right_heading=False)
        elif curr[1] - curr[0] < MIN_CHUNK_CHARS and i + 1 < len(spans) and _can_merge(markdown, curr, spans[i + 1]):
            spans[i + 1] = _combine_spans(curr, spans[i + 1], right_heading=True)
        else:
            merged.append(curr)
    chunks: list[Chunk] = []
    prev_stop = 0
    for idx, (start, stop, hp, ps, pe) in enumerate(merged):
        text = markdown[start:stop]
        ov = max(0, prev_stop - start) if idx > 0 else 0
        if not (0 < ov <= len(text) and chunks[-1].text.endswith(text[:ov])):
            ov = 0
        chunks.append(Chunk(idx, hp, text, ps, pe, ov))
        prev_stop = stop
    return chunks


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
    spans: list[tuple] = []
    headings: list[tuple[int, str]] = []
    blocks: list[tuple[int, int]] = []
    section_start = 0

    def append_section(end: int) -> None:
        heading_path = " > ".join(title for _, title in headings)
        for start, stop in chunk_ranges(markdown, section_start, end, blocks):
            first = bisect_right(page_ends, start)
            after_last = bisect_left(page_starts, stop)
            page_start = page_end = None
            if first < after_last:
                page_start = document.pages[first][2]
                page_end = document.pages[after_last - 1][2]
            spans.append((start, stop, heading_path, page_start, page_end))

    for index, token in enumerate(tokens):
        if token.map is None:
            continue
        first_line, after_last_line = token.map
        if token.type == "heading_open" and token.level == 0:
            append_section(offsets[first_line])
            if spans:
                section_start = offsets[first_line]
            blocks.clear()
            level = int(token.tag[1:])
            while headings and headings[-1][0] >= level:
                headings.pop()
            headings.append((level, heading_text(tokens[index + 1])))
        elif token.type in ATOMIC_BLOCKS:
            blocks.append((offsets[first_line], offsets[after_last_line]))
    append_section(len(markdown))
    return _merge_small_spans(markdown, spans)


def heading_text(inline) -> str:
    # Keep the words of a heading and drop inline markup such as **bold**,
    # which PDF conversion emits for styled headings.
    parts = [
        child.content
        for child in inline.children or ()
        if child.type in ("text", "code_inline")
    ]
    return "".join(parts).strip() or inline.content

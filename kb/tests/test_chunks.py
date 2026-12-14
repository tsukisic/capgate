from kb_service.chunks import _merge_small_spans, split_document
from kb_service.parsers import ParsedDocument


def test_chunk_size_overlap_and_page_ranges():
    first = "字" * 500
    second = "文" * 450
    third = "续" * 25
    text = first + second + third
    chunks = split_document(ParsedDocument(text, ((0, 500, 1), (500, len(text), 2))))
    assert [chunk.ord for chunk in chunks] == [0, 1, 2]
    assert [chunk.text for chunk in chunks] == [
        first,
        first[-50:] + second,
        second[-50:] + third,
    ]
    assert [(chunk.page_start, chunk.page_end) for chunk in chunks] == [
        (1, 1),
        (1, 2),
        (2, 2),
    ]


def test_code_and_table_stay_whole_and_heading_paths_follow_sections():
    code = "```text\n# code\n" + "字" * 510 + "\n```\n"
    table = "| col |\n| --- |\n" + "| 文 |\n" * 510
    markdown = "\n\n# Root\n\n### Detail\n\n" + code + "\n" + table + "\n## Sibling\n"
    chunks = split_document(ParsedDocument(markdown))
    assert [chunk.heading_path for chunk in chunks] == [
        "Root",
        "Root > Detail",
        "Root > Detail",
        "Root > Detail",
        "Root > Sibling",
    ]
    assert chunks[2].text == code + "\n"
    assert chunks[3].text == table + "\n"
    assert "".join(chunk.text for chunk in chunks) == markdown


def test_heading_path_drops_inline_markup():
    chunks = split_document(ParsedDocument("# **Intro** to `gw`\n\n## *Setup*\n\nbody"))
    chunk = chunks[-1]
    assert chunk.heading_path == "Intro to gw > Setup"


def test_merge_small_orphans_recomputes_overlap_and_preserves_short_sections():
    # Unheaded <80 preamble + duplicate empty-shell heading merge cleanly.
    md = "Cover note.\n\n## Alpha\n\n## Alpha\n\n" + ("word " * 40)
    chunks = split_document(ParsedDocument(md, ((0, len(md), 1),)))
    assert len(chunks) == 1 and chunks[0].heading_path == "Alpha" and chunks[0].text == md
    # Forward-merging a <80 overlapping span recomputes overlap_chars strictly without truncation.
    body = "字" * 500 + "甲" * 15 + "乙" * 120
    spans = [(0, 500, "S", 1, 1), (480, 515, "S", 1, 2), (500, len(body), "S", 2, 2)]
    merged = _merge_small_spans(body, spans)
    assert [c.ord for c in merged] == [0, 1]
    assert merged[1].overlap_chars == 20
    assert merged[0].text.endswith(merged[1].text[: merged[1].overlap_chars])
    assert "".join(c.text[c.overlap_chars :] for c in merged) == body
    # Legitimate single short doc and distinct short sections stay intact.
    assert [c.text for c in split_document(ParsedDocument("Short note."))] == ["Short note."]
    distinct = split_document(ParsedDocument("# One\n\nShort.\n\n## Two\n\nAlso short."))
    assert [c.heading_path for c in distinct] == ["One", "One > Two"]

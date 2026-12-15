import sys

import pymupdf
import pytest

from kb_service.parsers import (
    ParseError,
    _build_toc_index,
    _sanitize_pdf_page,
    parse_document,
    parse_html,
    parse_pdf,
    source_type,
)


@pytest.mark.parametrize(
    ("path", "filename", "mime", "kind"),
    [
        ("guide", "anything", "text/HTML; charset=UTF-8", "html"),
        ("guide", "guide.HTM", "application/octet-stream", "html"),
        ("guide", "guide.html", "", "html"),
        ("guide", "", "application/pdf", "pdf"),
        ("guide.PDF", "", "", "pdf"),
        ("guide.pdf", "", "text/plain", "text"),
    ],
)
def test_html_and_pdf_type_selection(path, filename, mime, kind):
    assert source_type(path, filename, mime) == kind


async def test_html_markdown_golden(tmp_path):
    html = tmp_path / "blob"
    html.write_text(
        """<!doctype html><html><head><meta charset="utf-8"><title>Ignored</title>
<style>p { color: red }</style></head>
<body><script>shouldNotAppear()</script>
<h1>缓存手册</h1><h2>诊断</h2><h3>命令</h3>
<ul><li>Inspect usage</li><li>Check limits</li></ul>
<table><tr><td>Metric</td><td>Value</td></tr><tr><td>Memory</td><td>80%</td></tr></table>
<pre><code>redis-cli info
  echo OK</code></pre><div hidden>Ignored</div>
<template><p>Ignored</p></template></body></html>""",
        encoding="utf-8",
    )
    parsed = parse_html(html)
    assert (
        parsed.markdown
        == """# 缓存手册

## 诊断

### 命令

* Inspect usage
* Check limits

| Metric | Value |
| --- | --- |
| Memory | 80% |

```
redis-cli info
  echo OK
```"""
    )
    assert parsed.pages == ()
    assert parsed.scanned_page_count is None
    chunked = await parse_document("html", html)
    assert "".join(chunk.text for chunk in chunked.chunks) == parsed.markdown


async def test_pdf_markdown_and_page_ranges_golden(tmp_path, make_pdf):
    pdf = tmp_path / "blob"
    pdf.write_bytes(make_pdf())
    parsed = parse_pdf(pdf)
    assert (
        parsed.markdown
        == """# Runbook

## Cache

Watch memory usage.


|Metric|Value|
|---|---|
|Memory|80%|

## Recovery

Run the diagnostic first.

```
redis-cli info

```"""
    )
    assert parsed.pages == ((0, 80, 1), (82, 145, 3))
    assert parsed.scanned_page_count == 1
    chunked = await parse_document("pdf", pdf)
    assert chunked.scanned_page_count == 1
    assert [
        (chunk.heading_path, chunk.page_start, chunk.page_end)
        for chunk in chunked.chunks
    ] == [
        ("Runbook", 1, 1),
        ("Runbook > Cache", 1, 1),
        ("Runbook > Recovery", 3, 3),
    ]


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux RLIMIT_AS")
async def test_parser_enforces_address_space_limit(tmp_path, monkeypatch):
    html = tmp_path / "blob"
    html.write_bytes(b"<p>text</p>" * 120_000)
    monkeypatch.setenv("KB_PARSER_MEMORY_MIB", "64")
    with pytest.raises(ParseError, match="^parser memory limit exceeded$"):
        await parse_document("html", html)


def test_pdf_toc_anchoring_and_code_comment_sanitization(tmp_path):
    pdf_path = tmp_path / "toc.pdf"
    with pymupdf.open() as doc:
        p1 = doc.new_page()
        p1.insert_text((72, 72), "TRADE-OFFS IN DATA SYSTEMS", fontsize=18)
        p1.insert_text((72, 105), "# TODO: retry on 503")
        p1.insert_text((72, 125), "# include <stdio.h>")
        p1.insert_text((72, 145), "# max_conns = 100")
        p1.insert_text((72, 165), "# stray unlisted l1 comment")
        p2 = doc.new_page()
        p2.insert_text((72, 72), "Bridge paragraph.")
        p3 = doc.new_page()
        p3.insert_text((72, 72), "Scaling Reads", fontsize=14)
        p3.insert_text((72, 100), "Use read replicas.")
        doc.set_toc([[1, "Chapter 1. Trade-Offs in Data Systems", 1], [2, "1.1 Scaling Reads", 2]])
        doc.save(pdf_path)
    parsed = parse_pdf(pdf_path)
    assert "# TRADE-OFFS IN DATA SYSTEMS" in parsed.markdown
    assert "## Scaling Reads" in parsed.markdown
    for kept in ("TODO: retry on 503", "include <stdio.h>", "max_conns = 100", "stray unlisted"):
        assert kept in parsed.markdown and f"# {kept}" not in parsed.markdown
    # Split-line TOC heading merges and fenced code block stays untouched.
    toc_idx, max_lv = _build_toc_index([[1, "Chapter 2 - Production Systems at Scale", 5]])
    sanitized = _sanitize_pdf_page(
        "#### Chapter 2 - Production\n#### Systems at Scale\n```sh\n# keep fence\n```\n# export A=1",
        5, toc_idx, max_lv, set(),
    )
    assert "# Chapter 2 - Production Systems at Scale" in sanitized
    assert "```sh\n# keep fence\n```" in sanitized and "\nexport A=1" in sanitized


def test_pdf_no_toc_fallback_preserves_headings_and_filters_noise(tmp_path):
    pdf_path = tmp_path / "notoc.pdf"
    with pymupdf.open() as doc:
        for i in range(1, 4):
            p = doc.new_page()
            p.insert_text((72, 50), "Running Book Header", fontsize=18)
            p.insert_text((72, 95), f"Intro body paragraph on page {i}.", fontsize=11)
            if i == 1:
                p.insert_text((72, 140), "Storage Engine", fontsize=18)
                p.insert_text((72, 175), "Engine stores pages on disk.", fontsize=11)
                p.insert_text((72, 220), "Page 1", fontsize=18)
                p.insert_text((72, 255), "Footer note text here.", fontsize=11)
                p.insert_text((72, 300), "This is a prose sentence.", fontsize=18)
                p.insert_text((72, 335), "# define MAX_RETRY 3", fontsize=11)
        doc.save(pdf_path)
    parsed = parse_pdf(pdf_path)
    assert "# Storage Engine" in parsed.markdown
    for demoted in ("Running Book Header", "Page 1", "This is a prose sentence.", "define MAX_RETRY 3"):
        assert demoted in parsed.markdown and f"# {demoted}" not in parsed.markdown


def test_pdf_narrow_normalization_and_page_offsets(tmp_path, monkeypatch):
    import pymupdf4llm

    from kb_service.chunks import split_document
    from kb_service.parsers import _normalize_text

    # Four targeted Unicode ranges are normalized via NFKC:
    # - CJK Radicals Supplement (\u2e80-\u2eff): ⺟ (\u2e9f) -> 母, ⻳ (\u2ef3) -> 龟
    # - Kangxi Radicals (\u2f00-\u2fdf): ⽤ (\u2f64) -> 用, ⽆ (\u2f46) -> 无, ⾏ (\u2f8f) -> 行
    # - CJK Compatibility Ideographs (\uf900-\ufaff): 豈 (\uf900) -> 豈, 更 (\uf901) -> 更
    # - Latin ligatures (\ufb00-\ufb06): ﬀ, ﬁ, ﬂ, ﬃ, ﬄ, ﬅ, ﬆ
    assert _normalize_text("\u2e9f\u2ef3\u2f64\u2f46\u2f8f\uf900\uf901") == "母龟用无行豈更"
    assert _normalize_text("ﬀ ﬁ ﬂ ﬃ ﬄ ﬅ ﬆ") == "ff fi fl ffi ffl st st"
    # Everything outside the four ranges stays verbatim.
    preserved = "＃ 并非标题\nx² + 10⁻³\n`＃ x² + 10⁻³`（参数，超时；重试！）"
    assert _normalize_text(preserved) == preserved

    pdf_path = tmp_path / "narrow.pdf"
    with pymupdf.open() as doc:
        doc.new_page().insert_text((72, 72), "page one")
        doc.new_page().insert_text((72, 72), "page two")
        doc.save(pdf_path)

    page1_raw = (
        "＃ 全角井号不触发标题\n\n"
        "⽤户⽆法运⾏，⺟版与⻳速，豈有更新。\n"
        "Check ﬁlter, ﬂow, ﬀ, ﬃ and ﬄ.\n"
        "Formula: x² + 10⁻³\n"
        "```python\nval = '＃ x² + 10⁻³'\n```"
    )
    page2_raw = "Second page with ﬁnal ﬂush and x² + 10⁻³."

    monkeypatch.setattr(
        pymupdf4llm,
        "to_markdown",
        lambda *_args, **_kwargs: [
            {"text": page1_raw, "metadata": {"page": 1}},
            {"text": page2_raw, "metadata": {"page": 2}},
        ],
    )

    parsed = parse_pdf(pdf_path)
    expected_p1 = (
        "＃ 全角井号不触发标题\n\n"
        "用户无法运行，母版与龟速，豈有更新。\n"
        "Check filter, flow, ff, ffi and ffl.\n"
        "Formula: x² + 10⁻³\n"
        "```python\nval = '＃ x² + 10⁻³'\n```"
    )
    expected_p2 = "Second page with final flush and x² + 10⁻³."
    assert parsed.markdown == f"{expected_p1}\n\n{expected_p2}"
    # Page offsets must be recomputed against the post-normalization text.
    assert len(parsed.pages) == 2
    (s1, e1, p1), (s2, e2, p2) = parsed.pages
    assert (p1, p2) == (1, 2)
    assert parsed.markdown[s1:e1] == expected_p1
    assert parsed.markdown[s2:e2] == expected_p2
    # Fullwidth ＃ must not produce an ATX H1 heading when chunked.
    chunks = split_document(parsed)
    assert all(chunk.heading_path == "" for chunk in chunks)


def test_markdown_and_html_do_not_normalize_text(tmp_path):
    from kb_service.chunks import split_document
    from kb_service.parsers import parse_utf8

    raw_md = (
        "＃ 全角井号不触发标题\n\n"
        "保留原样：⽤户 ﬁlter x² + 10⁻³\n\n"
        "```python\nval = '＃ x² + 10⁻³ ﬁlter'\n```\n"
    )
    md_path = tmp_path / "verbatim.md"
    md_path.write_text(raw_md, encoding="utf-8")
    parsed_md = parse_utf8(md_path)
    assert parsed_md.markdown == raw_md
    assert all(chunk.heading_path == "" for chunk in split_document(parsed_md))

    html_path = tmp_path / "verbatim.html"
    html_path.write_text(
        "<p>＃ 并非标题 ⽤户 ﬁlter x² + 10⁻³</p><pre><code>＃ x² + 10⁻³</code></pre>",
        encoding="utf-8",
    )
    parsed_html = parse_html(html_path)
    assert "＃ 并非标题 ⽤户 ﬁlter x² + 10⁻³" in parsed_html.markdown
    assert "＃ x² + 10⁻³" in parsed_html.markdown

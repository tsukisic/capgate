import sys

import pytest

from kb_service.parsers import (
    ParseError,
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

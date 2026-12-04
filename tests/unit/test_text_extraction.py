import pytest

from shared.text_extraction import UnsupportedFileType, doc_id_from_filename, extract_text


def test_markdown_and_whitespace_normalization():
    text = extract_text("notes.md", "# Title\r\n\r\n\r\n\r\nbody   with\t\tspaces".encode())
    assert text == "# Title\n\nbody with spaces"


def test_utf8_bom_and_unknown_type():
    assert extract_text("a.txt", "﻿hello".encode("utf-8")) == "hello"
    with pytest.raises(UnsupportedFileType):
        extract_text("photo.png", b"\x89PNG\r\n")


def test_doc_id_from_filename():
    assert doc_id_from_filename("My Notes (v2).pdf") == "my-notes-v2"
    assert doc_id_from_filename("???.txt") == "document"


def _docx(paragraphs):
    import io
    import zipfile
    body = "".join(f'<w:p><w:r><w:t>{p}</w:t></w:r></w:p>' for p in paragraphs)
    xml = ('<?xml version="1.0" encoding="UTF-8"?><w:document xmlns:w="http://schemas.openxmlformats.org/'
           f'wordprocessingml/2006/main"><w:body>{body}</w:body></w:document>')
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("word/document.xml", xml)
    return buf.getvalue()


def test_docx_paragraphs():
    from shared.text_extraction import extract_text
    assert extract_text("notes.docx", _docx(["Raft elects a leader.", "Logs are replicated."])) == \
        "Raft elects a leader.\n\nLogs are replicated."


def test_html_visible_text_only():
    from shared.text_extraction import extract_text
    html = b"""<html><head><title>x</title><style>p{}</style></head><body><h1>Gossip</h1>
      <p>Nodes exchange state &amp; versions.</p><script>alert(1)</script><ul><li>one</li><li>two</li></ul></body></html>"""
    assert extract_text("page.html", html) == "Gossip\nNodes exchange state & versions.\none\ntwo"


def test_bad_docx_is_unsupported():
    import pytest
    from shared.text_extraction import UnsupportedFileType, extract_text
    with pytest.raises(UnsupportedFileType):
        extract_text("broken.docx", b"not a zip")

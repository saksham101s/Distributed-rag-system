import io
import logging
import os
import re
from typing import Optional

logger = logging.getLogger("TextExtraction")

TEXT_EXTENSIONS = {".txt", ".md", ".markdown", ".rst", ".csv", ".log"}
PDF_EXTENSIONS = {".pdf"}
DOCX_EXTENSIONS = {".docx"}
HTML_EXTENSIONS = {".html", ".htm"}
SUPPORTED_EXTENSIONS = TEXT_EXTENSIONS | PDF_EXTENSIONS | DOCX_EXTENSIONS | HTML_EXTENSIONS
DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
# Unzipped size limit for .docx (zip bombs)
MAX_DOCX_XML_BYTES = 50 * 1024 * 1024
_BLOCK_TAGS = {"p", "div", "br", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article", "pre",
               "blockquote", "table", "ul", "ol", "header", "footer"}


class UnsupportedFileType(ValueError):
    """Raised when an uploaded file can't be turned into text."""


def _decode_text(data: bytes) -> str:
    for encoding in ("utf-8-sig", "utf-16"):
        try:
            text = data.decode(encoding)
            if encoding == "utf-16" and "\x00" in text:
                continue
            return text
        except UnicodeDecodeError:
            continue
    # Last resort: keep what decodes, so one bad byte doesn't reject the whole file
    return data.decode("utf-8", errors="replace")


def _extract_pdf(data: bytes) -> str:
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(data))
    if reader.is_encrypted:
        try:
            reader.decrypt("")
        except Exception as e:
            raise UnsupportedFileType("PDF is password protected") from e
    pages = [(page.extract_text() or "").strip() for page in reader.pages]
    return "\n\n".join(p for p in pages if p)


def _extract_docx(data: bytes) -> str:
    """Paragraph text of a .docx (stdlib only: it's a zip of XML)."""
    import zipfile
    from xml.etree import ElementTree

    ns = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            info = z.getinfo("word/document.xml")
            if info.file_size > MAX_DOCX_XML_BYTES:
                raise UnsupportedFileType("The .docx is too large once unzipped")
            root = ElementTree.fromstring(z.read(info))
    except (zipfile.BadZipFile, KeyError) as e:
        raise UnsupportedFileType("Not a valid .docx file") from e
    paragraphs = []
    for p in root.iter(f"{ns}p"):
        parts = []
        for node in p.iter():
            if node.tag == f"{ns}t" and node.text:
                parts.append(node.text)
            elif node.tag == f"{ns}tab":
                parts.append("\t")
            elif node.tag in (f"{ns}br", f"{ns}cr"):
                parts.append("\n")
        paragraphs.append("".join(parts))
    return "\n\n".join(p for p in paragraphs if p.strip())


def _extract_html(data: bytes) -> str:
    """Visible text of an HTML page: drops script/style/head, keeps block structure as line breaks."""
    from html.parser import HTMLParser

    class _Text(HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.parts, self.skip = [], 0

        def handle_starttag(self, tag, attrs):
            if tag in ("script", "style", "head", "noscript", "template"):
                self.skip += 1
            elif tag in _BLOCK_TAGS:
                self.parts.append("\n")

        def handle_endtag(self, tag):
            if tag in ("script", "style", "head", "noscript", "template"):
                self.skip = max(0, self.skip - 1)
            elif tag in _BLOCK_TAGS:
                self.parts.append("\n")

        def handle_data(self, data):
            if not self.skip:
                self.parts.append(data)

    parser = _Text()
    parser.feed(_decode_text(data))
    parser.close()
    lines = (line.strip() for line in "".join(parser.parts).splitlines())
    return "\n".join(line for line in lines if line)


def extract_text(filename: str, data: bytes, content_type: Optional[str] = None) -> str:
    """Returns the plain text of an uploaded .txt/.md/.pdf/.docx/.html (etc.) file, with whitespace normalized."""
    ext = os.path.splitext(filename or "")[1].lower()
    if ext in PDF_EXTENSIONS or content_type == "application/pdf" or data[:5] == b"%PDF-":
        text = _extract_pdf(data)
    elif ext in DOCX_EXTENSIONS or content_type == DOCX_MIME:
        text = _extract_docx(data)
    elif ext in HTML_EXTENSIONS or content_type == "text/html":
        text = _extract_html(data)
    elif ext in TEXT_EXTENSIONS or (content_type or "").startswith("text/"):
        text = _decode_text(data)
    else:
        raise UnsupportedFileType(
            f"Unsupported file type '{ext or content_type}'. Supported: {', '.join(sorted(SUPPORTED_EXTENSIONS))}"
        )

    text = text.replace("\r\n", "\n").replace("\x00", "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def doc_id_from_filename(filename: str) -> str:
    """Builds a stable doc_id from a filename: 'My Notes (v2).pdf' -> 'my-notes-v2'."""
    stem = os.path.splitext(os.path.basename(filename or ""))[0].lower()
    slug = re.sub(r"[^a-z0-9]+", "-", stem).strip("-")
    return slug[:200] or "document"

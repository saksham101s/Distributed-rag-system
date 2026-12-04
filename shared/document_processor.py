import hashlib
import re
import uuid
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field

from shared.config import config

# A sentence ends at . ! ? (optionally followed by a closing quote/bracket) before whitespace, or at a blank line.
_SENTENCE_END = re.compile(r"(?<=[.!?])[\"')\]]?\s+|\n\s*\n")


def chunk_id_for(doc_id: str, chunk_index: int) -> str:
    """Deterministic chunk id, so re-ingesting or replicating a document yields the same ids."""
    return f"{doc_id}#{chunk_index}"


class DocumentChunk(BaseModel):
    """Represents a single chunk of text extracted from a larger document."""
    chunk_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    doc_id: str
    text: str
    chunk_index: int
    metadata: Dict[str, Any] = Field(default_factory=dict)
    embedding: Optional[List[float]] = None

    def get_hash(self) -> str:
        """Returns deterministic hash of chunk content."""
        return hashlib.md5(f"{self.doc_id}_{self.chunk_index}_{self.text[:50]}".encode()).hexdigest()


def split_sentences(text: str) -> List[str]:
    """Splits text into sentences (and paragraphs), keeping each piece's text intact apart from outer whitespace."""
    return [s.strip() for s in _SENTENCE_END.split(text) if s and s.strip()]


class DocumentProcessor:
    """Splits documents into overlapping chunks.

    strategy="sentence" (default): packs whole sentences up to `chunk_size` characters; the next chunk starts with
    the trailing sentences of the previous one, up to `chunk_overlap` characters. A sentence longer than
    `chunk_size` is cut at word boundaries.
    strategy="fixed": `chunk_size`-character windows snapped back to a space, `chunk_overlap` characters of overlap.
    """

    def __init__(self, chunk_size: int = 500, chunk_overlap: int = 50, strategy: Optional[str] = None):
        self.chunk_size = chunk_size
        self.chunk_overlap = chunk_overlap
        self.strategy = (strategy or config.CHUNK_STRATEGY).lower()
        if self.strategy not in ("sentence", "fixed"):
            raise ValueError(f"Unknown chunk strategy {self.strategy!r}")

    def process_document(self, doc_id: str, text: str, metadata: Optional[Dict[str, Any]] = None) -> List[DocumentChunk]:
        """Splits document text into overlapping chunks with metadata and deterministic ids."""
        metadata = metadata or {}
        clean_text = text.strip()
        if not clean_text:
            return []
        pieces = self._sentence_chunks(clean_text) if self.strategy == "sentence" else self._fixed_chunks(clean_text)
        return [
            DocumentChunk(
                chunk_id=chunk_id_for(doc_id, i),
                doc_id=doc_id,
                text=piece,
                chunk_index=i,
                metadata={**metadata, "doc_id": doc_id, "chunk_index": i},
            )
            for i, piece in enumerate(pieces)
        ]

    def _fixed_chunks(self, text: str) -> List[str]:
        chunks: List[str] = []
        start, n = 0, len(text)
        while start < n:
            end = min(start + self.chunk_size, n)
            # Snap to the nearest space so words aren't cut
            if end < n:
                last_space = text.rfind(" ", start, end)
                if last_space != -1 and last_space > start + self.chunk_overlap:
                    end = last_space
            piece = text[start:end].strip()
            if piece:
                chunks.append(piece)
            if end == n:
                break
            start = max(start + 1, end - self.chunk_overlap)
        return chunks

    def _split_long(self, sentence: str) -> List[str]:
        """Cuts an over-long sentence into word-boundary pieces of at most chunk_size characters."""
        out, current = [], ""
        for word in sentence.split():
            candidate = f"{current} {word}" if current else word
            if len(candidate) > self.chunk_size and current:
                out.append(current)
                current = word
            else:
                current = candidate
        if current:
            out.append(current)
        return out

    def _sentence_chunks(self, text: str) -> List[str]:
        sentences: List[str] = []
        for s in split_sentences(text):
            sentences.extend(self._split_long(s) if len(s) > self.chunk_size else [s])

        chunks: List[str] = []
        current: List[str] = []
        length = 0
        for sentence in sentences:
            added = len(sentence) + (1 if current else 0)
            if current and length + added > self.chunk_size:
                chunks.append(" ".join(current))
                # Carry trailing sentences into the next chunk as overlap (never the whole chunk)
                overlap: List[str] = []
                carried = 0
                for prev in reversed(current[1:]):
                    if carried + len(prev) + 1 > self.chunk_overlap:
                        break
                    overlap.insert(0, prev)
                    carried += len(prev) + 1
                current, length = overlap, max(0, carried - 1)
                added = len(sentence) + (1 if current else 0)
            current.append(sentence)
            length += added
        if current:
            chunks.append(" ".join(current))
        return chunks

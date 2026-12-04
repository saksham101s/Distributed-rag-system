"""Sentence-aware and fixed-window chunking, deterministic chunk ids."""
import pytest

from shared.document_processor import DocumentProcessor, split_sentences

TEXT = ("Raft elects a leader. The leader replicates a log to followers! Terms increase monotonically. "
        "A candidate needs votes from a majority? Yes, a majority.\n\nNew paragraph without end")


def test_split_sentences_keeps_punctuation_and_paragraphs():
    assert split_sentences(TEXT) == [
        "Raft elects a leader.", "The leader replicates a log to followers!", "Terms increase monotonically.",
        "A candidate needs votes from a majority?", "Yes, a majority.", "New paragraph without end",
    ]


def test_sentence_chunks_never_cut_sentences_and_respect_size():
    chunks = DocumentProcessor(chunk_size=80, chunk_overlap=20, strategy="sentence").process_document("d", TEXT)
    sentences = split_sentences(TEXT)
    for c in chunks:
        assert len(c.text) <= 80
        # Every chunk is a run of whole sentences
        assert any(" ".join(sentences[i:j]) == c.text for i in range(len(sentences)) for j in range(i + 1, len(sentences) + 1))
    assert set(" ".join(c.text for c in chunks).split()) == set(TEXT.split())  # nothing dropped


def test_sentence_overlap_carries_short_trailing_sentence():
    chunks = DocumentProcessor(chunk_size=60, chunk_overlap=30, strategy="sentence").process_document("d", TEXT)
    texts = [c.text for c in chunks]
    assert "A candidate needs votes from a majority? Yes, a majority." in texts
    assert "Yes, a majority. New paragraph without end" in texts  # 16-char sentence carried as overlap


def test_long_sentence_is_split_on_words():
    long = " ".join(["word"] * 60)  # 299 chars, no sentence end
    chunks = DocumentProcessor(chunk_size=100, chunk_overlap=0, strategy="sentence").process_document("d", long)
    assert len(chunks) == 3 and all(len(c.text) <= 100 for c in chunks)


@pytest.mark.parametrize("strategy", ["sentence", "fixed"])
def test_chunk_ids_are_deterministic(strategy):
    p = DocumentProcessor(chunk_size=60, chunk_overlap=10, strategy=strategy)
    first, second = p.process_document("doc-1", TEXT), p.process_document("doc-1", TEXT)
    assert [c.chunk_id for c in first] == [c.chunk_id for c in second] == [f"doc-1#{i}" for i in range(len(first))]
    assert first[0].metadata == {"doc_id": "doc-1", "chunk_index": 0}


def test_unknown_strategy_rejected():
    with pytest.raises(ValueError):
        DocumentProcessor(strategy="paragraph")

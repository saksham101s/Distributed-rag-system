"""Citation extraction, the cited mock answer, and the cross-encoder re-ranker wrapper (with a fake model)."""
from shared.faiss_store import SearchResult
from shared.llm import LLMGenerator, extract_citations
from shared.reranker import Reranker


def _src(doc_id: str, text: str = "Some text. More text.", score: float = 0.5) -> SearchResult:
    return SearchResult(chunk_id=f"{doc_id}#0", doc_id=doc_id, text=text, score=score, chunk_index=0, metadata={})


def test_extract_citations_handles_formats_order_and_range():
    sources = [_src("a"), _src("b"), _src("c")]
    answer = "B says x [Source 2]. A and C agree [Source 1, 3]. Again [Source 2 (doc: b)]. Bogus [Source 9]."
    assert [c["index"] for c in extract_citations(answer, sources)] == [2, 1, 3]
    assert extract_citations(answer, sources)[0] == {"index": 2, "chunk_id": "b#0", "doc_id": "b"}
    assert extract_citations("no citations here", sources) == []


def test_mock_answer_cites_its_sources():
    sources = [_src("runbook", "Promote the standby with pg_ctl promote. Then update DNS."), _src("adr")]
    resp = LLMGenerator(provider="mock").generate_answer("how to fail over?", sources)
    assert "Promote the standby with pg_ctl promote. [Source 1]" in resp.answer
    assert [c["doc_id"] for c in extract_citations(resp.answer, sources)] == ["runbook", "adr"]


def test_prompt_asks_for_citations_and_numbers_sources():
    gen = LLMGenerator(provider="mock")
    prompt = gen._build_prompt("q?", gen._format_context([_src("a"), _src("b")]))
    assert "[Source 1] (doc: a)" in prompt and "[Source 2] (doc: b)" in prompt and "Cite every claim" in prompt


class _FakeCrossEncoder:
    def predict(self, pairs, show_progress_bar=False):
        return [float(len(text)) for _, text in pairs]  # longer chunk = more relevant


def test_reranker_reorders_and_cuts():
    rr = Reranker(model_name="fake")
    rr._model = _FakeCrossEncoder()
    out = rr.rerank("q", [_src("short", "ab"), _src("long", "abcdef"), _src("mid", "abcd")], top_k=2)
    assert [r.doc_id for r in out] == ["long", "mid"] and out[0].rerank_score == 6.0
    assert Reranker(model_name="").enabled is False

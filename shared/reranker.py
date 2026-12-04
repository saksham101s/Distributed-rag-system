"""Optional cross-encoder re-ranker: scores (query, chunk) pairs jointly, which is slower but more accurate than
comparing independently computed embeddings. Runs at the coordinator over the merged candidates."""
import logging
import threading
from typing import List, Optional

from shared.config import config
from shared.faiss_store import SearchResult

logger = logging.getLogger("Reranker")


class Reranker:
    """Lazy, thread-safe CrossEncoder wrapper. Disabled when `model_name` is empty."""

    def __init__(self, model_name: Optional[str] = None):
        self.model_name = config.RERANK_MODEL if model_name is None else model_name
        self._model = None
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return bool(self.model_name)

    @property
    def model(self):
        if self._model is None:
            with self._lock:
                if self._model is None:
                    from sentence_transformers import CrossEncoder  # heavy import, only when used
                    logger.info(f"Loading cross-encoder '{self.model_name}'...")
                    self._model = CrossEncoder(self.model_name, device="cpu")
        return self._model

    def rerank(self, query: str, results: List[SearchResult], top_k: int) -> List[SearchResult]:
        """Re-orders `results` by cross-encoder score and cuts to top_k. Each result gets `rerank_score`."""
        if not results:
            return []
        scores = self.model.predict([(query, r.text) for r in results], show_progress_bar=False)
        ranked = sorted(zip(results, scores), key=lambda rs: float(rs[1]), reverse=True)[:top_k]
        return [r.model_copy(update={"rerank_score": round(float(s), 4)}) for r, s in ranked]


reranker = Reranker()

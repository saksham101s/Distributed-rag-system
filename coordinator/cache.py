import hashlib
import json
import logging
import time
from typing import Optional, Dict, Any, Tuple
from shared.config import config
from coordinator.state_store import connect_redis

logger = logging.getLogger("QueryCache")

GENERATION_KEY = "rag:cache:generation"


class QueryCache:
    """Redis-backed query result cache with TTL.

    Invalidation is O(1): every key embeds a generation number, and `invalidate_all()` just bumps it.
    Entries from older generations are never read again and expire through their TTL.
    """

    def __init__(self, ttl_seconds: int = config.CACHE_TTL_SECONDS):
        self.ttl_seconds = ttl_seconds
        self.redis_client = None
        self._last_reconnect_attempt = 0.0
        # In-process fallback: key -> (expires_at, payload)
        self._memory_fallback: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._memory_generation = 0
        self._init_redis()

    def _init_redis(self):
        """Connects to Redis; falls back to the in-memory dict if Redis is unavailable."""
        self.redis_client = connect_redis("QueryCache")

    def _drop_redis(self, e: Exception):
        """A Redis call failed: serve from memory until maybe_reconnect() gets it back."""
        if self.redis_client is not None:
            logger.error(f"QueryCache: Redis failed ({e}); caching in memory until it's back")
            self.redis_client = None
            self._memory_fallback.clear()

    def maybe_reconnect(self, interval: float = 5.0) -> bool:
        """Retries Redis (at most every `interval` s) while on the memory fallback. On reconnect the shared generation
        is bumped, since invalidations by other coordinators during the outage weren't seen here."""
        if self.redis_client is not None or time.time() - self._last_reconnect_attempt < interval:
            return False
        self._last_reconnect_attempt = time.time()
        client = connect_redis("QueryCache", quiet=True)
        if client is None:
            return False
        try:
            client.incr(GENERATION_KEY)
        except Exception:
            return False
        self.redis_client = client
        self._memory_fallback.clear()
        logger.info("QueryCache: Redis is back")
        return True

    def _generation(self) -> int:
        if self.redis_client:
            return int(self.redis_client.get(GENERATION_KEY) or 0)
        return self._memory_generation

    def _get_key(self, query: str, top_k: int, generation: int, mode: str = "vector") -> str:
        """Generates deterministic cache key from query text, top_k, retrieval mode and cache generation."""
        h = hashlib.md5(f"{query.strip().lower()}_top{top_k}_{mode}".encode()).hexdigest()
        return f"rag:cache:g{generation}:{h}"

    def get(self, query: str, top_k: int = 5, mode: str = "vector") -> Optional[Dict[str, Any]]:
        """Retrieves cached RAG query result if available."""
        try:
            key = self._get_key(query, top_k, self._generation(), mode)
            if self.redis_client:
                data = self.redis_client.get(key)
                payload = json.loads(data) if data else None
            else:
                entry = self._memory_fallback.get(key)
                payload = None
                if entry:
                    expires_at, payload = entry
                    if expires_at < time.time():
                        self._memory_fallback.pop(key, None)
                        payload = None
        except Exception as e:
            logger.error(f"QueryCache GET error: {e}")
            self._drop_redis(e)
            return None

        logger.info(f"QueryCache: {'HIT' if payload else 'MISS'} for query '{query[:30]}...'")
        return payload

    def set(self, query: str, top_k: int, response_data: Dict[str, Any], mode: str = "vector"):
        """Stores RAG query result in cache with TTL."""
        try:
            key = self._get_key(query, top_k, self._generation(), mode)
            if self.redis_client:
                self.redis_client.setex(key, self.ttl_seconds, json.dumps(response_data))
            else:
                self._memory_fallback[key] = (time.time() + self.ttl_seconds, response_data)
        except Exception as e:
            logger.error(f"QueryCache SET error: {e}")
            self._drop_redis(e)

    def invalidate_all(self):
        """Invalidates every cached answer (called when the document set changes)."""
        try:
            if self.redis_client:
                generation = self.redis_client.incr(GENERATION_KEY)
            else:
                self._memory_generation += 1
                self._memory_fallback.clear()
                generation = self._memory_generation
            logger.info(f"QueryCache: invalidated (now generation {generation}).")
        except Exception as e:
            logger.error(f"QueryCache invalidation error: {e}")
            self._drop_redis(e)
            self._memory_generation += 1

import json
import logging
from typing import Any, Dict, Optional

from shared.config import config

logger = logging.getLogger("StateStore")

TOMBSTONES_KEY = "rag:tombstones"   # hash: doc_id -> deletion version (time_ns)
NODES_KEY = "rag:nodes"             # hash: shard_id -> {"address": "host:port"} | {"removed": true}
LEADER_KEY = "rag:leader"           # string: id of the coordinator that runs the repair loop (expiring lease)


def connect_redis(component: str) -> Optional[Any]:
    """Returns a connected redis client, or None (logged) if Redis is unreachable."""
    try:
        import redis
        client = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT, db=0, socket_timeout=1.0, decode_responses=True,
        )
        client.ping()
        logger.info(f"{component}: connected to Redis at {config.REDIS_HOST}:{config.REDIS_PORT}")
        return client
    except Exception as e:
        logger.warning(f"{component}: Redis unavailable ({e}). Using in-memory fallback.")
        return None


class StateStore:
    """Durable coordinator state: delete tombstones and runtime node-registry changes.

    Backed by Redis hashes so a coordinator restart keeps them; falls back to process memory (not durable)
    when Redis is unreachable. Calls are blocking, so the coordinator runs them in a thread.
    """

    def __init__(self, client: Optional[Any] = None, connect: bool = True):
        self.redis_client = client if client is not None else (connect_redis("StateStore") if connect else None)
        self._tombstones: Dict[str, int] = {}
        self._nodes: Dict[str, Dict[str, Any]] = {}

    @property
    def backend(self) -> str:
        """"redis" when state survives a coordinator restart, else "memory"."""
        return "redis" if self.redis_client is not None else "memory"

    # Tombstones
    def load_tombstones(self) -> Dict[str, int]:
        if self.redis_client is None:
            return dict(self._tombstones)
        return {doc_id: int(v) for doc_id, v in self.redis_client.hgetall(TOMBSTONES_KEY).items()}

    def set_tombstone(self, doc_id: str, version: int):
        if self.redis_client is None:
            self._tombstones[doc_id] = version
        else:
            self.redis_client.hset(TOMBSTONES_KEY, doc_id, str(version))

    def clear_tombstones(self, *doc_ids: str):
        if not doc_ids:
            return
        if self.redis_client is None:
            for doc_id in doc_ids:
                self._tombstones.pop(doc_id, None)
        else:
            self.redis_client.hdel(TOMBSTONES_KEY, *doc_ids)

    # Leader lease (several coordinators share one Redis; only the leader runs background repair)
    def acquire_lease(self, owner: str, ttl_ms: int, key: str = LEADER_KEY) -> bool:
        """Takes the lease if it's free, or renews it if `owner` already holds it. Always True without Redis
        (a coordinator without shared state is alone by definition)."""
        if self.redis_client is None:
            return True
        if self.redis_client.set(key, owner, nx=True, px=ttl_ms):
            return True
        if self.redis_client.get(key) == owner:
            self.redis_client.pexpire(key, ttl_ms)
            return True
        return False

    def lease_holder(self, key: str = LEADER_KEY) -> Optional[str]:
        return None if self.redis_client is None else self.redis_client.get(key)

    def release_lease(self, owner: str, key: str = LEADER_KEY):
        if self.redis_client is not None and self.redis_client.get(key) == owner:
            self.redis_client.delete(key)

    # Node registry overrides on top of SHARD_NODES
    def load_nodes(self) -> Dict[str, Dict[str, Any]]:
        if self.redis_client is None:
            return {k: dict(v) for k, v in self._nodes.items()}
        return {shard_id: json.loads(v) for shard_id, v in self.redis_client.hgetall(NODES_KEY).items()}

    def save_node(self, shard_id: str, address: str):
        self._put_node(shard_id, {"address": address})

    def mark_node_removed(self, shard_id: str):
        self._put_node(shard_id, {"removed": True})

    def _put_node(self, shard_id: str, entry: Dict[str, Any]):
        if self.redis_client is None:
            self._nodes[shard_id] = entry
        else:
            self.redis_client.hset(NODES_KEY, shard_id, json.dumps(entry))


def merge_node_registry(
    configured: Dict[str, str], overrides: Dict[str, Dict[str, Any]]
) -> Dict[str, str]:
    """SHARD_NODES ({shard_id: address}) with runtime adds/removals applied → effective {shard_id: address}."""
    nodes = dict(configured)
    for shard_id, entry in overrides.items():
        if entry.get("removed"):
            nodes.pop(shard_id, None)
        elif entry.get("address"):
            nodes[shard_id] = entry["address"]
    return nodes

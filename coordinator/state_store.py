import json
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from shared.config import config

logger = logging.getLogger("StateStore")

TOMBSTONES_KEY = "rag:tombstones"   # hash: doc_id -> deletion version
NODES_KEY = "rag:nodes"             # hash: shard_id -> {"address": "host:port"} | {"removed": true}
DOWN_SINCE_KEY = "rag:down_since"   # hash: shard_id -> unix time it was first seen down (cleared when it's back)
LEADER_KEY = "rag:leader"           # string: id of the coordinator that runs the repair loop (expiring lease)
VERSION_KEY = "rag:version"         # string: last document version handed out (shared by every coordinator)
EVENTS_KEY = "rag:events"           # list: recent cluster events (JSON), newest last
EVENTS_SEQ_KEY = "rag:events:seq"   # string: event sequence counter
REPAIR_PENDING_KEY = "rag:repair_pending"  # string: unix time of the oldest write that missed a replica since a clean repair
EVENT_HISTORY = 50


def connect_redis(component: str, quiet: bool = False) -> Optional[Any]:
    """Returns a connected redis client, or None (logged) if Redis is unreachable or disabled (`REDIS_ENABLED`)."""
    if not config.REDIS_ENABLED:
        return None
    try:
        import redis
        from redis.backoff import NoBackoff
        from redis.retry import Retry
        # Fail fast instead of redis-py's default retries with backoff (~4 s per call against a dead server):
        # callers fall back to memory and reconnect on their own schedule
        client = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT, db=0, socket_timeout=1.0, socket_connect_timeout=1.0,
            decode_responses=True, retry=Retry(NoBackoff(), 0),
        )
        client.ping()
        logger.info(f"{component}: connected to Redis at {config.REDIS_HOST}:{config.REDIS_PORT}")
        return client
    except Exception as e:
        if not quiet:
            logger.warning(f"{component}: Redis unavailable ({e}). Using in-memory fallback.")
        return None


class StateStore:
    """Shared coordinator state: delete tombstones, runtime node-registry changes, when shards went down, the
    document version counter, the leader lease and recent cluster events.

    Every value is also kept in process memory. Redis is the shared, durable copy: while it's unreachable the store
    runs on memory (`backend == "memory"`, `degraded`), `maybe_reconnect()` retries, and on reconnect the memory copy
    is written back so nothing recorded during the outage is lost. Calls are blocking; the coordinator runs them in a
    thread.
    """

    def __init__(self, client: Optional[Any] = None, connect: bool = True,
                 connector: Optional[Callable[[], Optional[Any]]] = None):
        self._connector = connector or (lambda: connect_redis("StateStore", quiet=True))
        self.redis_client = client if client is not None else (connect_redis("StateStore") if connect else None)
        # Retry only when Redis was meant to be used (a test store built with connect=False stays in memory)
        self._can_reconnect = connect or client is not None or connector is not None
        self.degraded = self._can_reconnect and self.redis_client is None
        self._last_reconnect_attempt = 0.0
        self._lock = threading.RLock()
        self._tombstones: Dict[str, int] = {}
        self._nodes: Dict[str, Dict[str, Any]] = {}
        self._down_since: Dict[str, float] = {}
        self._version = 0
        self._events: List[Dict[str, Any]] = []
        self._event_seq = 0
        self._pending_events: List[Dict[str, Any]] = []  # recorded while degraded; pushed on reconnect
        self._repair_pending: Optional[float] = None

    @property
    def backend(self) -> str:
        """"redis" when state is shared and survives a coordinator restart, else "memory"."""
        return "redis" if self.redis_client is not None else "memory"

    def _redis(self, fn: Callable[[Any], Any], what: str) -> Tuple[bool, Any]:
        """Runs `fn(client)`; on failure drops to memory mode (and schedules a reconnect). Returns (ok, result)."""
        client = self.redis_client
        if client is None:
            return False, None
        try:
            return True, fn(client)
        except Exception as e:
            logger.error(f"StateStore: Redis {what} failed ({e}); continuing in memory until it's back")
            self.redis_client = None
            self.degraded = self._can_reconnect
            return False, None

    def maybe_reconnect(self, interval: float = 5.0) -> bool:
        """When degraded, tries to reconnect (at most every `interval` s) and writes the memory copy back.
        Returns True if it reconnected."""
        if not self.degraded or time.time() - self._last_reconnect_attempt < interval:
            return False
        self._last_reconnect_attempt = time.time()
        client = self._connector()
        if client is None:
            return False
        with self._lock:
            try:
                for doc_id, version in self._tombstones.items():
                    client.hset(TOMBSTONES_KEY, doc_id, str(version))
                for shard_id, entry in self._nodes.items():
                    client.hset(NODES_KEY, shard_id, json.dumps(entry))
                for shard_id, since in self._down_since.items():
                    client.hset(DOWN_SINCE_KEY, shard_id, str(since))
                self._bump_version(client, self._version)
                if self._repair_pending is not None:
                    client.set(REPAIR_PENDING_KEY, str(self._repair_pending), nx=True)
                pending, self._pending_events = self._pending_events, []
            except Exception as e:
                logger.warning(f"StateStore: reconnected but re-sync failed ({e}); will retry")
                return False
            self.redis_client = client
            self.degraded = False
        if pending:
            self.push_events(pending)
        logger.info("StateStore: Redis is back; state re-synced")
        return True

    # Tombstones
    def load_tombstones(self) -> Dict[str, int]:
        ok, remote = self._redis(lambda r: r.hgetall(TOMBSTONES_KEY), "load tombstones")
        with self._lock:
            if ok:
                # Redis is authoritative while reachable (entries written while degraded were pushed on reconnect)
                self._tombstones = {d: int(v) for d, v in remote.items()}
            return dict(self._tombstones)

    def set_tombstone(self, doc_id: str, version: int):
        with self._lock:
            self._tombstones[doc_id] = version
        self._redis(lambda r: r.hset(TOMBSTONES_KEY, doc_id, str(version)), "set tombstone")

    def clear_tombstones(self, *doc_ids: str):
        if not doc_ids:
            return
        with self._lock:
            for doc_id in doc_ids:
                self._tombstones.pop(doc_id, None)
        self._redis(lambda r: r.hdel(TOMBSTONES_KEY, *doc_ids), "clear tombstones")

    # Document versions: one strictly increasing sequence for every coordinator
    @staticmethod
    def _bump_version(client: Any, floor: int) -> int:
        """Atomically sets VERSION_KEY to max(current + 1, floor) with WATCH/MULTI (64-bit safe, unlike Lua numbers)."""
        result: List[int] = []

        def txn(pipe):
            current = int(pipe.get(VERSION_KEY) or 0)
            version = max(current + 1, floor)
            pipe.multi()
            pipe.set(VERSION_KEY, str(version))
            result[:] = [version]

        client.transaction(txn, VERSION_KEY)
        return result[0]

    def next_version(self, floor: int) -> int:
        """A document version greater than every version any coordinator has handed out, and at least `floor`
        (the caller's clock in ns, so versions still read as timestamps). Clock skew between coordinators can't
        reorder writes. Without Redis it's only increasing within this process."""
        ok, version = self._redis(lambda r: self._bump_version(r, max(floor, self._version + 1)), "next version")
        with self._lock:
            if not ok:
                version = max(floor, self._version + 1)
            self._version = max(self._version, version)
            return version

    # Leader lease (several coordinators share one Redis; only the leader runs background repair)
    def acquire_lease(self, owner: str, ttl_ms: int, key: str = LEADER_KEY) -> bool:
        """Takes the lease if it's free, or renews it if `owner` already holds it. True without Redis (a coordinator
        without shared state can't coordinate with anyone)."""
        def take(r) -> bool:
            if r.set(key, owner, nx=True, px=ttl_ms):
                return True
            if r.get(key) == owner:
                r.pexpire(key, ttl_ms)
                return True
            return False

        ok, held = self._redis(take, "lease")
        return held if ok else True

    def lease_holder(self, key: str = LEADER_KEY) -> Optional[str]:
        ok, holder = self._redis(lambda r: r.get(key), "lease holder")
        return holder if ok else None

    def release_lease(self, owner: str, key: str = LEADER_KEY):
        self._redis(lambda r: r.get(key) == owner and r.delete(key), "release lease")

    # Node registry overrides on top of SHARD_NODES
    def load_nodes(self) -> Dict[str, Dict[str, Any]]:
        ok, remote = self._redis(lambda r: r.hgetall(NODES_KEY), "load nodes")
        with self._lock:
            if ok:
                self._nodes = {s: json.loads(v) for s, v in remote.items()}
            return {k: dict(v) for k, v in self._nodes.items()}

    def save_node(self, shard_id: str, address: str):
        self._put_node(shard_id, {"address": address})

    def mark_node_removed(self, shard_id: str):
        self._put_node(shard_id, {"removed": True})

    def _put_node(self, shard_id: str, entry: Dict[str, Any]):
        with self._lock:
            self._nodes[shard_id] = entry
        self._redis(lambda r: r.hset(NODES_KEY, shard_id, json.dumps(entry)), "save node")

    # When shards went down (tombstones aren't pruned while a shard that may have missed them is down)
    def load_down_since(self) -> Dict[str, float]:
        ok, remote = self._redis(lambda r: r.hgetall(DOWN_SINCE_KEY), "load down_since")
        with self._lock:
            if ok:
                self._down_since = {s: float(v) for s, v in remote.items()}
            return dict(self._down_since)

    def set_down_since(self, shard_id: str, since: Optional[float]):
        with self._lock:
            if since is None:
                self._down_since.pop(shard_id, None)
            else:
                self._down_since[shard_id] = since
        if since is None:
            self._redis(lambda r: r.hdel(DOWN_SINCE_KEY, shard_id), "clear down_since")
        else:
            self._redis(lambda r: r.hset(DOWN_SINCE_KEY, shard_id, str(since)), "set down_since")

    # "Some replica missed a write": set by any coordinator, cleared by a clean repair pass that started after it
    def mark_repair_pending(self, since: float):
        with self._lock:
            self._repair_pending = min(self._repair_pending or since, since)
        self._redis(lambda r: r.set(REPAIR_PENDING_KEY, str(since), nx=True), "mark repair pending")

    def repair_pending_since(self) -> Optional[float]:
        ok, value = self._redis(lambda r: r.get(REPAIR_PENDING_KEY), "read repair pending")
        with self._lock:
            if ok:
                self._repair_pending = float(value) if value else None
            return self._repair_pending

    def clear_repair_pending(self, started_at: float):
        """Clears the marker if it's older than a clean repair pass that started at `started_at`."""
        with self._lock:
            if self._repair_pending is not None and self._repair_pending < started_at:
                self._repair_pending = None

        def clear(r):
            value = r.get(REPAIR_PENDING_KEY)
            if value is not None and float(value) < started_at:
                r.delete(REPAIR_PENDING_KEY)

        self._redis(clear, "clear repair pending")

    # Cluster events shared between coordinators (bounded history)
    def push_events(self, events: List[Dict[str, Any]]):
        """Appends events (each gets a global `seq`). While degraded they're kept and pushed on reconnect."""
        def push(r):
            for event in events:
                event = {**event, "seq": int(r.incr(EVENTS_SEQ_KEY))}
                r.rpush(EVENTS_KEY, json.dumps(event, default=str))
            r.ltrim(EVENTS_KEY, -EVENT_HISTORY, -1)

        ok, _ = self._redis(push, "push events")
        if not ok:
            with self._lock:
                if self._can_reconnect:
                    self._pending_events = (self._pending_events + events)[-EVENT_HISTORY:]

    def events_after(self, seq: int) -> List[Dict[str, Any]]:
        """Shared events with a seq greater than `seq`, oldest first ([] without Redis)."""
        ok, raw = self._redis(lambda r: r.lrange(EVENTS_KEY, 0, -1), "read events")
        if not ok:
            return []
        events = [json.loads(e) for e in raw]
        return [e for e in events if e.get("seq", 0) > seq]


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

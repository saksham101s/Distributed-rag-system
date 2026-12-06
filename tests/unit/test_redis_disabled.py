"""REDIS_ENABLED=false: memory state on purpose, never reported as degraded and never dialing Redis."""
from coordinator import state_store as store_module
from coordinator.state_store import StateStore, connect_redis


def test_disabled_redis_is_memory_and_not_degraded(monkeypatch):
    monkeypatch.setattr(store_module.config, "REDIS_ENABLED", False)
    assert connect_redis("Test") is None
    store = StateStore(connect=False)
    assert store.backend == "memory"
    assert store.degraded is False

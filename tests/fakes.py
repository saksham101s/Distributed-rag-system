"""Small test doubles shared by unit and integration tests."""


class FakeRedis:
    """The handful of Redis hash commands StateStore uses, backed by dicts."""

    def __init__(self):
        self.hashes = {}
        self.strings = {}  # key -> (value, expires_at_ms or None)
        self.now_ms = 0  # tests move time forward by hand

    def _live(self, key):
        entry = self.strings.get(key)
        if entry and entry[1] is not None and entry[1] <= self.now_ms:
            self.strings.pop(key, None)
            return None
        return entry

    def set(self, key, value, nx=False, px=None):
        if nx and self._live(key):
            return None
        self.strings[key] = (str(value), self.now_ms + px if px else None)
        return True

    def get(self, key):
        entry = self._live(key)
        return entry[0] if entry else None

    def pexpire(self, key, ms):
        entry = self._live(key)
        if not entry:
            return False
        self.strings[key] = (entry[0], self.now_ms + ms)
        return True

    def delete(self, *keys):
        for k in keys:
            self.strings.pop(k, None)

    def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = str(value)

    def hdel(self, key, *fields):
        for f in fields:
            self.hashes.get(key, {}).pop(f, None)

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

"""Small test doubles shared by unit and integration tests."""


class FakeRedis:
    """The handful of Redis hash commands StateStore uses, backed by dicts."""

    def __init__(self):
        self.hashes = {}
        self.lists = {}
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

    def setex(self, key, seconds, value):
        return self.set(key, value, px=int(seconds * 1000))

    def get(self, key):
        entry = self._live(key)
        return entry[0] if entry else None

    def expire(self, key, seconds):
        return self.pexpire(key, int(seconds * 1000))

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

    def incr(self, key):
        value = int(self.get(key) or 0) + 1
        self.set(key, value)
        return value

    def rpush(self, key, *values):
        self.lists.setdefault(key, []).extend(str(v) for v in values)

    def ltrim(self, key, start, end):
        items = self.lists.get(key, [])
        n = len(items)
        start = start + n if start < 0 else start
        end = end + n if end < 0 else end
        self.lists[key] = items[max(0, start): end + 1]

    def lrange(self, key, start, end):
        items = self.lists.get(key, [])
        return list(items[start:] if end == -1 else items[start: end + 1])

    def transaction(self, func, *watches):
        """Runs func(pipe) once: no concurrent clients in tests, so WATCH never fails."""
        func(_FakePipeline(self))


class _FakePipeline:
    def __init__(self, redis):
        self.redis = redis

    def get(self, key):
        return self.redis.get(key)

    def multi(self):
        pass

    def set(self, key, value):
        return self.redis.set(key, value)


class DownRedis:
    """A Redis client whose every call fails, like a server that went away."""

    def __getattr__(self, name):
        def fail(*args, **kwargs):
            raise ConnectionError("redis is down")
        return fail

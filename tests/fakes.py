"""Small test doubles shared by unit and integration tests."""


class FakeRedis:
    """The handful of Redis hash commands StateStore uses, backed by dicts."""

    def __init__(self):
        self.hashes = {}

    def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = str(value)

    def hdel(self, key, *fields):
        for f in fields:
            self.hashes.get(key, {}).pop(f, None)

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

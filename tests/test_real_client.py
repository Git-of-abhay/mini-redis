"""Compatibility with the real redis-py client (skipped if it is not installed: pip install redis)."""
import pytest

redis = pytest.importorskip("redis")

from tests.helpers import RunningServer  # noqa: E402


def test_the_real_client_works_end_to_end():
    with RunningServer() as srv:
        r = redis.Redis(port=srv.port, protocol=2)
        assert r.ping() and r.set("a", "1") and r.get("a") == b"1"
        assert r.set("e", "v", ex=100) and 95 <= r.ttl("e") <= 100
        assert r.set("a", "2", nx=True) is None
        assert r.incr("n") == 1 and r.incrby("n", 5) == 6
        assert r.mset({"x": "1", "y": "2"}) and r.mget("x", "y", "zz") == [b"1", b"2", None]
        assert r.rpush("l", "a", "b", "c") == 3 and r.lrange("l", 0, -1) == [b"a", b"b", b"c"] and r.lpop("l") == b"a"
        assert r.hset("h", mapping={"f": "1", "g": "2"}) == 2 and r.hgetall("h") == {b"f": b"1", b"g": b"2"}
        assert r.sadd("s", "a", "b") == 2 and r.smembers("s") == {b"a", b"b"}
        assert r.type("l") == b"list" and r.dbsize() >= 6
        p = r.pipeline(transaction=True)
        p.set("t1", "1"); p.incr("t1")
        assert p.execute() == [True, 2]
        assert r.config_set("maxmemory", "50mb") and r.config_get("maxmemory") == {"maxmemory": "52428800"}
        assert "used_memory" in r.info()
        r.rpush("wt", "a")
        with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
            r.get("wt")

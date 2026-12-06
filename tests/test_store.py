import random
from collections import deque

import pytest

from miniredis.store import OutOfMemory, Store, estimate


class Clock:
    def __init__(self):
        self.t = 1_000_000

    def __call__(self):
        return self.t


def test_expired_key_disappears_on_read_and_frees_memory():
    clock = Clock()
    s = Store(now_ms=clock)
    s.put(b"k", b"v")
    s.set_expiry(b"k", clock.t + 100)
    assert s.get(b"k") == b"v" and s.used_memory > 0
    clock.t += 101
    assert s.get(b"k") is None
    assert s.used_memory == 0 and s.expired_keys == 1


def test_sweep_removes_expired_keys_nobody_reads():
    clock = Clock()
    s = Store(now_ms=clock)
    for i in range(100):
        s.put(b"k%d" % i, b"v")
        s.set_expiry(b"k%d" % i, clock.t + 50)
    clock.t += 51
    assert s.sweep() == 100 and len(s.data) == 0 and s.used_memory == 0


def test_changing_a_ttl_leaves_a_stale_heap_entry_that_the_sweep_ignores():
    clock = Clock()
    s = Store(now_ms=clock)
    s.put(b"k", b"v")
    s.set_expiry(b"k", clock.t + 10)
    s.set_expiry(b"k", clock.t + 10_000)      # extended: the first heap entry is now stale
    clock.t += 50
    assert s.sweep() == 0 and s.get(b"k") == b"v"


def test_persist_removes_the_ttl():
    clock = Clock()
    s = Store(now_ms=clock)
    s.put(b"k", b"v")
    s.set_expiry(b"k", clock.t + 10)
    assert s.persist(b"k") and s.ttl_ms(b"k") == -1
    clock.t += 1000
    assert s.get(b"k") == b"v"


def test_ttl_codes():
    clock = Clock()
    s = Store(now_ms=clock)
    assert s.ttl_ms(b"missing") == -2
    s.put(b"k", b"v")
    assert s.ttl_ms(b"k") == -1
    s.set_expiry(b"k", clock.t + 500)
    assert s.ttl_ms(b"k") == 500


def fill(s, n, size=100):
    for i in range(n):
        s.put(b"key%04d" % i, b"x" * size)


def test_lru_evicts_the_least_recently_used_key():
    s = Store(maxmemory=estimate(b"key0000", b"x" * 100) * 5, policy="allkeys-lru")
    fill(s, 5)
    s.get(b"key0000")                 # touch the oldest: it is now the newest
    s.put(b"key9999", b"x" * 100)     # needs room: the coldest key (key0001) must go
    assert s.exists(b"key0000") and not s.exists(b"key0001") and s.exists(b"key9999")
    assert s.evicted_keys == 1


def test_memory_never_exceeds_the_limit_under_a_stream_of_writes():
    limit = 20_000
    s = Store(maxmemory=limit, policy="allkeys-lru")
    rng = random.Random(1)
    for i in range(5000):
        s.put(b"k%d" % rng.randrange(2000), b"v" * rng.randrange(1, 300))
        assert s.used_memory <= limit
    assert s.evicted_keys > 0


def test_noeviction_refuses_the_write_and_changes_nothing():
    s = Store(maxmemory=estimate(b"key0000", b"x" * 100) * 3, policy="noeviction")
    fill(s, 3)
    before = dict(s.data), s.used_memory
    with pytest.raises(OutOfMemory):
        s.put(b"another", b"x" * 100)
    assert (dict(s.data), s.used_memory) == before


def test_volatile_lru_only_evicts_keys_that_have_a_ttl():
    clock = Clock()
    s = Store(maxmemory=estimate(b"key0000", b"x" * 100) * 4, policy="volatile-lru", now_ms=clock)
    fill(s, 4)
    s.set_expiry(b"key0002", clock.t + 10_000)
    s.put(b"new", b"x" * 100)
    assert not s.exists(b"key0002") and s.exists(b"key0000")
    with pytest.raises(OutOfMemory):       # nothing else is evictable now
        s.put(b"new2", b"x" * 400)


def test_growing_a_stored_list_past_the_limit_is_refused_and_leaves_it_unchanged():
    from miniredis import resp
    from miniredis.commands import execute
    s = Store(maxmemory=2000, policy="noeviction")
    assert execute(s, [b"RPUSH", b"l", b"a", b"b"])[0] == resp.integer(2)
    reply, _ = execute(s, [b"RPUSH", b"l", b"x" * 5000])
    assert reply.startswith(b"-OOM")
    assert list(s.get(b"l")) == [b"a", b"b"]      # the failed push did not change the list in place


def test_a_value_larger_than_the_whole_limit_is_refused_even_with_eviction():
    s = Store(maxmemory=1000, policy="allkeys-lru")
    s.put(b"a", b"x" * 100)
    with pytest.raises(OutOfMemory):
        s.put(b"huge", b"x" * 5000)
    assert s.get(b"a") == b"x" * 100 and s.evicted_keys == 0     # the refusal evicted nothing


def test_growing_a_collection_in_place_updates_the_estimate():
    s = Store()
    items = deque([b"a"])
    s.put(b"l", items)
    small = s.used_memory
    items.extend([b"x" * 100] * 10)
    s.changed(b"l")
    assert s.used_memory > small
    s.delete(b"l")
    assert s.used_memory == 0


def test_overwriting_a_key_does_not_leak_memory():
    s = Store()
    for _ in range(100):
        s.put(b"k", b"x" * 1000)
    assert s.used_memory == estimate(b"k", b"x" * 1000)

"""The keyspace: values, expiry, a memory budget and eviction.

Data structures (and why):
  * data      an OrderedDict key -> value. Its order is the LRU order: least recently used first, so reading a key does
              move_to_end(key) (O(1)) and evicting the coldest key is popitem(last=False) (O(1)).
  * expires   a dict key -> deadline (unix milliseconds): O(1) "does this key have a TTL, and has it passed?".
  * heap      a min-heap of (deadline, key) so the background sweep finds the next key to expire without scanning
              everything. Changing a TTL does not remove the old heap entry (that would be O(n)); the sweep checks that
              an entry still matches `expires` and discards stale ones. This is "lazy deletion".

Expiry is both lazy (a key found expired when touched is removed on the spot) and active (a sweep every ~100 ms), so
keys nobody reads again do not pile up.

Memory is an estimate, not sys.getsizeof: an entry costs a fixed overhead plus the bytes it holds, in the spirit of Redis's
own accounting. When a limit is set and a write would exceed it, the chosen policy either refuses the write or evicts keys.
"""
import fnmatch
import heapq
import random
import time
from collections import OrderedDict, deque

POLICIES = ("noeviction", "allkeys-lru", "volatile-lru", "allkeys-random")

KEY_OVERHEAD = 56      # dict slot, key object, bookkeeping
STR_OVERHEAD = 33
ITEM_OVERHEAD = 40     # per list element / hash field / set member


class OutOfMemory(Exception):
    """A write was refused because the memory limit is reached and the policy does not allow eviction."""


def estimate(key, value):
    """Approximate bytes an entry occupies."""
    size = KEY_OVERHEAD + len(key)
    if isinstance(value, bytes):
        return size + STR_OVERHEAD + len(value)
    if isinstance(value, deque):
        return size + 64 + sum(len(v) + ITEM_OVERHEAD for v in value)
    if isinstance(value, dict):
        return size + 232 + sum(len(f) + len(v) + 2 * ITEM_OVERHEAD for f, v in value.items())
    if isinstance(value, set):
        return size + 216 + sum(len(m) + ITEM_OVERHEAD for m in value)
    return size


def type_name(value):
    return {bytes: "string", deque: "list", dict: "hash", set: "set"}.get(type(value), "none")


class Store:
    def __init__(self, maxmemory=0, policy="noeviction", now_ms=None, rng=None):
        self.data = OrderedDict()
        self.expires = {}
        self.heap = []
        self.sizes = {}
        self.used_memory = 0
        self.maxmemory = maxmemory           # bytes; 0 means unlimited
        self.policy = policy
        self.now_ms = now_ms or (lambda: int(time.time() * 1000))
        self.rng = rng or random.Random()
        self.evicted_keys = 0
        self.expired_keys = 0
        self.on_remove = None                # called with the key when it expires or is evicted (the AOF logs a DEL)

    # ------------------------------------------------------------------ reading
    def _expired(self, key):
        deadline = self.expires.get(key)
        return deadline is not None and deadline <= self.now_ms()

    def _drop(self, key, reason=None):
        self.data.pop(key, None)
        self.expires.pop(key, None)
        self.used_memory -= self.sizes.pop(key, 0)
        if reason == "expired":
            self.expired_keys += 1
        elif reason == "evicted":
            self.evicted_keys += 1
        if reason and self.on_remove:
            self.on_remove(key)

    def get(self, key, touch=True):
        """The value, or None if missing or expired (an expired key is deleted here, lazily)."""
        if key not in self.data:
            return None
        if self._expired(key):
            self._drop(key, "expired")
            return None
        if touch:
            self.data.move_to_end(key)
        return self.data[key]

    def exists(self, key):
        return self.get(key, touch=False) is not None

    def keys(self, pattern):
        glob = pattern.decode("latin-1")
        return [k for k in list(self.data) if fnmatch.fnmatchcase(k.decode("latin-1"), glob) and not self._expired(k)]

    def dbsize(self):
        return sum(1 for k in list(self.data) if not self._expired(k))

    # ------------------------------------------------------------------ writing
    def put(self, key, value, keep_ttl=False):
        """Create or replace a key. Make room first, so a refused write changes nothing."""
        self._make_room(key, estimate(key, value))
        self.data[key] = value
        self.data.move_to_end(key)
        if not keep_ttl:
            self.expires.pop(key, None)
        self._resize(key)

    def changed(self, key):
        """Call after mutating a collection in place so the memory estimate follows. May evict other keys."""
        if key in self.data:
            self._resize(key)          # the room was reserved before the change, so this cannot need to evict

    def delete(self, key):
        if self.get(key, touch=False) is None:
            return False
        self._drop(key)
        return True

    def flush(self):
        self.data.clear()
        self.expires.clear()
        self.heap.clear()
        self.sizes.clear()
        self.used_memory = 0

    def _resize(self, key):
        new = estimate(key, self.data[key])
        self.used_memory += new - self.sizes.get(key, 0)
        self.sizes[key] = new

    # ------------------------------------------------------------------ expiry
    def set_expiry(self, key, deadline_ms):
        if key not in self.data:
            return False
        self.expires[key] = deadline_ms
        heapq.heappush(self.heap, (deadline_ms, key))
        return True

    def persist(self, key):
        return self.expires.pop(key, None) is not None

    def ttl_ms(self, key):
        """-2 if the key does not exist, -1 if it has no expiry, else the milliseconds left."""
        if self.get(key, touch=False) is None:
            return -2
        deadline = self.expires.get(key)
        return -1 if deadline is None else max(0, deadline - self.now_ms())

    def sweep(self, limit=1000):
        """Remove keys whose time has come. Returns how many it removed. Called about every 100 ms."""
        now, removed = self.now_ms(), 0
        while self.heap and self.heap[0][0] <= now and removed < limit:
            deadline, key = heapq.heappop(self.heap)
            if self.expires.get(key) == deadline:    # otherwise the TTL changed or the key is gone: a stale entry
                self._drop(key, "expired")
                removed += 1
        return removed

    # ------------------------------------------------------------------ memory limit
    def _make_room(self, writing, new_size):
        """Make sure `writing` can occupy `new_size` bytes, evicting if the policy allows. Raises OutOfMemory otherwise.

        The refusal is decided BEFORE anything is evicted: if the entry alone is larger than the whole budget, or the policy
        cannot free enough, no key is touched. A refused write must change nothing."""
        if not self.maxmemory:
            return
        if new_size > self.maxmemory:
            raise OutOfMemory("OOM command not allowed when used memory > 'maxmemory'")
        victims, freed = [], 0
        need = self.used_memory - self.sizes.get(writing, 0) + new_size - self.maxmemory
        if need > 0:
            for key in self._victim_order(skip=writing):
                victims.append(key)
                freed += self.sizes.get(key, 0)
                if freed >= need:
                    break
            if freed < need:
                raise OutOfMemory("OOM command not allowed when used memory > 'maxmemory'")
        for key in victims:
            self._drop(key, "evicted")

    def reserve(self, key, extra):
        """Call BEFORE growing a stored collection in place: makes room for `extra` more bytes, or raises with nothing changed."""
        if key in self.data:
            self._make_room(key, self.sizes.get(key, 0) + extra)

    def _victim_order(self, skip):
        """Candidates in the order the policy would evict them."""
        if self.policy == "allkeys-lru":
            return (k for k in self.data if k != skip)                        # the first key in order is the coldest
        if self.policy == "volatile-lru":
            return (k for k in self.data if k != skip and k in self.expires)
        if self.policy == "allkeys-random":
            keys = [k for k in self.data if k != skip]
            self.rng.shuffle(keys)
            return iter(keys)
        return iter(())                                                       # noeviction

    def info(self):
        return {
            "used_memory": self.used_memory, "maxmemory": self.maxmemory, "maxmemory_policy": self.policy,
            "evicted_keys": self.evicted_keys, "expired_keys": self.expired_keys,
            "keys": len(self.data), "keys_with_ttl": len(self.expires),
        }

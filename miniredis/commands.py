"""Commands: a table from command name to a function, plus the per-connection Session that adds MULTI/EXEC.

Each command function takes (store, args) where args excludes the command name, and returns the encoded reply, or
(reply, log_args) when the text that must be written to the AOF differs from what the client sent. A relative TTL
("EX 10") is logged as an absolute deadline ("PXAT <unix ms>"), otherwise replaying the file later would restart every
TTL from the moment of the restart.
"""
from collections import deque
from itertools import islice

from . import resp
from .store import ITEM_OVERHEAD, POLICIES, OutOfMemory, Store, type_name

INT_MIN, INT_MAX = -(2**63), 2**63 - 1
WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


class CommandError(Exception):
    pass


COMMANDS = {}   # NAME -> (function, arity, is_write). Arity counts the name: 2 means exactly one argument, -3 means at least two.


def command(name, arity, write=False):
    def register(fn):
        COMMANDS[name] = (fn, arity, write)
        return fn
    return register


def to_int(raw):
    try:
        value = int(raw)
    except (ValueError, TypeError):
        raise CommandError("ERR value is not an integer or out of range") from None
    if not INT_MIN <= value <= INT_MAX:
        raise CommandError("ERR value is not an integer or out of range")
    return value


def typed(store, key, kind, create=None):
    """The value at key if it has the right type, None if missing (or `create()` if given), else a WRONGTYPE error."""
    value = store.get(key)
    if value is None:
        return create() if create else None
    if not isinstance(value, kind):
        raise CommandError(WRONGTYPE)
    return value


def parse_bytes(text):
    units = {"kb": 1024, "mb": 1024**2, "gb": 1024**3, "k": 1000, "m": 1000**2, "g": 1000**3, "b": 1}
    t = text.strip().lower()
    for suffix in sorted(units, key=len, reverse=True):
        if t.endswith(suffix) and t[: -len(suffix)].isdigit():
            return int(t[: -len(suffix)]) * units[suffix]
    if t.isdigit():
        return int(t)
    raise CommandError("ERR argument must be a memory value (like 100mb)")


# ------------------------------------------------------------------------------------------- connection

@command("PING", -1)
def ping(store, a):
    return resp.bulk(a[0]) if a else resp.simple("PONG")


@command("ECHO", 2)
def echo(store, a):
    return resp.bulk(a[0])


@command("SELECT", 2)
def select(store, a):
    if a[0] != b"0":
        raise CommandError("ERR DB index is out of range")  # one database only
    return resp.OK


@command("COMMAND", -1)
def command_cmd(store, a):
    return resp.array([])     # redis-cli asks for this on connect


@command("CLIENT", -2)
def client(store, a):
    return resp.OK


# ----------------------------------------------------------------------------------------------- strings

@command("SET", -3, write=True)
def set_(store, a):
    key, value, opts = a[0], a[1], [o.upper() for o in a[2:]]
    deadline, nx, xx, keep = None, False, False, False
    i = 0
    while i < len(opts):
        o = opts[i]
        if o in (b"EX", b"PX", b"EXAT", b"PXAT"):
            if i + 1 >= len(opts) or deadline is not None:
                raise CommandError("ERR syntax error")
            n = to_int(a[2 + i + 1])
            if n <= 0:
                raise CommandError("ERR invalid expire time in 'set' command")
            now = store.now_ms()
            deadline = {b"EX": now + n * 1000, b"PX": now + n, b"EXAT": n * 1000, b"PXAT": n}[o]
            i += 2
        elif o == b"NX":
            nx, i = True, i + 1
        elif o == b"XX":
            xx, i = True, i + 1
        elif o == b"KEEPTTL":
            keep, i = True, i + 1
        else:
            raise CommandError("ERR syntax error")
    if (nx and xx) or (keep and deadline is not None):
        raise CommandError("ERR syntax error")
    exists = store.exists(key)
    if (nx and exists) or (xx and not exists):
        return resp.NULL
    store.put(key, value, keep_ttl=keep)
    if deadline is not None:
        store.set_expiry(key, deadline)
        return resp.OK, [b"SET", key, value, b"PXAT", str(deadline).encode()]
    return resp.OK, ([b"SET", key, value, b"KEEPTTL"] if keep else [b"SET", key, value])


@command("GET", 2)
def get(store, a):
    value = typed(store, a[0], bytes)
    return resp.bulk(value)


@command("MSET", -3, write=True)
def mset(store, a):
    if len(a) % 2:
        raise CommandError("ERR wrong number of arguments for 'mset' command")
    for i in range(0, len(a), 2):
        store.put(a[i], a[i + 1])
    return resp.OK


@command("MGET", -2)
def mget(store, a):
    return resp.array([resp.bulk(v if isinstance(v, bytes) else None) for v in (store.get(k) for k in a)])


@command("APPEND", 3, write=True)
def append(store, a):
    current = typed(store, a[0], bytes)
    new = (current or b"") + a[1]
    store.put(a[0], new, keep_ttl=True)
    return resp.integer(len(new))


@command("STRLEN", 2)
def strlen(store, a):
    return resp.integer(len(typed(store, a[0], bytes) or b""))


def add(store, key, delta):
    current = typed(store, key, bytes)
    number = to_int(current) if current is not None else 0
    result = number + delta
    if not INT_MIN <= result <= INT_MAX:
        raise CommandError("ERR increment or decrement would overflow")
    store.put(key, str(result).encode(), keep_ttl=True)
    return resp.integer(result)


@command("INCR", 2, write=True)
def incr(store, a):
    return add(store, a[0], 1)


@command("DECR", 2, write=True)
def decr(store, a):
    return add(store, a[0], -1)


@command("INCRBY", 3, write=True)
def incrby(store, a):
    return add(store, a[0], to_int(a[1]))


@command("DECRBY", 3, write=True)
def decrby(store, a):
    return add(store, a[0], -to_int(a[1]))


# ------------------------------------------------------------------------------------------------- keys

@command("DEL", -2, write=True)
def del_(store, a):
    return resp.integer(sum(1 for k in a if store.delete(k)))


@command("EXISTS", -2)
def exists(store, a):
    return resp.integer(sum(1 for k in a if store.exists(k)))


@command("TYPE", 2)
def type_(store, a):
    return resp.simple(type_name(store.get(a[0])))


@command("KEYS", 2)
def keys(store, a):
    return resp.array([resp.bulk(k) for k in store.keys(a[0])])


@command("DBSIZE", 1)
def dbsize(store, a):
    return resp.integer(store.dbsize())


@command("FLUSHALL", -1, write=True)
def flushall(store, a):
    store.flush()
    return resp.OK


def expire_at(store, key, deadline):
    if not store.exists(key):
        return resp.integer(0)
    if deadline <= store.now_ms():
        store.delete(key)         # a deadline in the past deletes the key, as Redis does
        return resp.integer(1), [b"DEL", key]
    store.set_expiry(key, deadline)
    return resp.integer(1), [b"PEXPIREAT", key, str(deadline).encode()]


@command("EXPIRE", 3, write=True)
def expire(store, a):
    return expire_at(store, a[0], store.now_ms() + to_int(a[1]) * 1000)


@command("PEXPIRE", 3, write=True)
def pexpire(store, a):
    return expire_at(store, a[0], store.now_ms() + to_int(a[1]))


@command("EXPIREAT", 3, write=True)
def expireat(store, a):
    return expire_at(store, a[0], to_int(a[1]) * 1000)


@command("PEXPIREAT", 3, write=True)
def pexpireat(store, a):
    return expire_at(store, a[0], to_int(a[1]))


@command("TTL", 2)
def ttl(store, a):
    ms = store.ttl_ms(a[0])
    return resp.integer(ms if ms < 0 else (ms + 500) // 1000)


@command("PTTL", 2)
def pttl(store, a):
    return resp.integer(store.ttl_ms(a[0]))


@command("PERSIST", 2, write=True)
def persist(store, a):
    return resp.integer(1 if store.exists(a[0]) and store.persist(a[0]) else 0)


# ------------------------------------------------------------------------------------------------ lists

def push(store, a, left):
    items = typed(store, a[0], deque, create=deque)
    store.reserve(a[0], sum(len(v) + ITEM_OVERHEAD for v in a[1:]))     # before changing anything: a refused push leaves the list alone
    for v in a[1:]:
        (items.appendleft if left else items.append)(v)
    store.put(a[0], items, keep_ttl=True)
    return resp.integer(len(items))


@command("LPUSH", -3, write=True)
def lpush(store, a):
    return push(store, a, True)


@command("RPUSH", -3, write=True)
def rpush(store, a):
    return push(store, a, False)


def pop(store, a, left):
    items = typed(store, a[0], deque)
    if not items:
        return resp.NULL
    value = items.popleft() if left else items.pop()
    if items:
        store.changed(a[0])
    else:
        store.delete(a[0])       # Redis deletes a collection when it becomes empty
    return resp.bulk(value)


@command("LPOP", 2, write=True)
def lpop(store, a):
    return pop(store, a, True)


@command("RPOP", 2, write=True)
def rpop(store, a):
    return pop(store, a, False)


@command("LLEN", 2)
def llen(store, a):
    return resp.integer(len(typed(store, a[0], deque) or ()))


@command("LRANGE", 4)
def lrange(store, a):
    items = typed(store, a[0], deque) or deque()
    n, start, stop = len(items), to_int(a[1]), to_int(a[2])
    start = max(0, start + n if start < 0 else start)
    stop = min(n - 1, stop + n if stop < 0 else stop)
    if start > stop:
        return resp.array([])
    return resp.array([resp.bulk(v) for v in islice(items, start, stop + 1)])


# ------------------------------------------------------------------------------------------------ hashes

@command("HSET", -4, write=True)
def hset(store, a):
    if len(a) % 2 == 0:
        raise CommandError("ERR wrong number of arguments for 'hset' command")
    h = typed(store, a[0], dict, create=dict)
    store.reserve(a[0], sum(len(a[i]) + len(a[i + 1]) + 2 * ITEM_OVERHEAD for i in range(1, len(a), 2)))
    added = 0
    for i in range(1, len(a), 2):
        added += a[i] not in h
        h[a[i]] = a[i + 1]
    store.put(a[0], h, keep_ttl=True)
    return resp.integer(added)


@command("HGET", 3)
def hget(store, a):
    return resp.bulk((typed(store, a[0], dict) or {}).get(a[1]))


@command("HDEL", -3, write=True)
def hdel(store, a):
    h = typed(store, a[0], dict)
    if not h:
        return resp.integer(0)
    removed = sum(1 for f in a[1:] if h.pop(f, None) is not None)
    if h:
        store.changed(a[0])
    else:
        store.delete(a[0])
    return resp.integer(removed)


@command("HGETALL", 2)
def hgetall(store, a):
    h = typed(store, a[0], dict) or {}
    return resp.array([resp.bulk(x) for pair in h.items() for x in pair])


@command("HLEN", 2)
def hlen(store, a):
    return resp.integer(len(typed(store, a[0], dict) or ()))


@command("HEXISTS", 3)
def hexists(store, a):
    return resp.integer(1 if a[1] in (typed(store, a[0], dict) or {}) else 0)


# -------------------------------------------------------------------------------------------------- sets

@command("SADD", -3, write=True)
def sadd(store, a):
    s = typed(store, a[0], set, create=set)
    store.reserve(a[0], sum(len(m) + ITEM_OVERHEAD for m in a[1:]))
    before = len(s)
    s.update(a[1:])
    store.put(a[0], s, keep_ttl=True)
    return resp.integer(len(s) - before)


@command("SREM", -3, write=True)
def srem(store, a):
    s = typed(store, a[0], set)
    if not s:
        return resp.integer(0)
    before = len(s)
    s.difference_update(a[1:])
    if s:
        store.changed(a[0])
    else:
        store.delete(a[0])
    return resp.integer(before - len(s))


@command("SMEMBERS", 2)
def smembers(store, a):
    return resp.array([resp.bulk(m) for m in sorted(typed(store, a[0], set) or ())])


@command("SISMEMBER", 3)
def sismember(store, a):
    return resp.integer(1 if a[1] in (typed(store, a[0], set) or ()) else 0)


@command("SCARD", 2)
def scard(store, a):
    return resp.integer(len(typed(store, a[0], set) or ()))


# ------------------------------------------------------------------------------------------ server info

@command("INFO", -1)
def info(store, a):
    i = store.info()
    lines = ["# Server", "mini_redis_version:0.1.0", "# Memory", f"used_memory:{i['used_memory']}", f"maxmemory:{i['maxmemory']}",
             f"maxmemory_policy:{i['maxmemory_policy']}", "# Stats", f"evicted_keys:{i['evicted_keys']}", f"expired_keys:{i['expired_keys']}",
             "# Keyspace", f"db0:keys={i['keys']},expires={i['keys_with_ttl']}"]
    return resp.bulk(("\r\n".join(lines) + "\r\n").encode())


@command("CONFIG", -2)
def config(store, a):
    sub = a[0].upper()
    if sub == b"GET" and len(a) == 2:
        name = a[1].decode().lower()
        values = {"maxmemory": str(store.maxmemory), "maxmemory-policy": store.policy}
        return resp.array([x for k, v in values.items() if k == name for x in (resp.bulk(k.encode()), resp.bulk(v.encode()))])
    if sub == b"SET" and len(a) == 3:
        name, value = a[1].decode().lower(), a[2].decode()
        if name == "maxmemory":
            store.maxmemory = parse_bytes(value)
            return resp.OK
        if name == "maxmemory-policy":
            if value not in POLICIES:
                raise CommandError("ERR invalid maxmemory-policy")
            store.policy = value
            return resp.OK
        raise CommandError(f"ERR unsupported CONFIG parameter '{name}'")
    raise CommandError("ERR syntax error")


# --------------------------------------------------------------------------------------------- execution

def lookup(args):
    """(function, is_write) for a command, or raise CommandError for an unknown name or a wrong argument count."""
    name = args[0].upper().decode("latin-1")
    entry = COMMANDS.get(name)
    if entry is None and name not in ("MULTI", "EXEC", "DISCARD", "QUIT"):
        raise CommandError(f"ERR unknown command '{args[0].decode('latin-1')[:64]}'")
    if entry is None:
        return None, False
    fn, arity, write = entry
    if (arity > 0 and len(args) != arity) or (arity < 0 and len(args) < -arity):
        raise CommandError(f"ERR wrong number of arguments for '{name.lower()}' command")
    return fn, write


def execute(store, args):
    """Run one command. Returns (reply_bytes, log_args_or_None). Never raises for client mistakes."""
    try:
        fn, write = lookup(args)
        out = fn(store, args[1:])
    except CommandError as exc:
        return resp.error(str(exc)), None
    except OutOfMemory as exc:
        return resp.error(str(exc)), None
    reply, log = out if isinstance(out, tuple) else (out, args)
    return reply, (log if write else None)


class Session:
    """One client connection's state: the MULTI queue. `aof` (optional) receives every write that succeeded."""

    def __init__(self, store, aof=None):
        self.store, self.aof = store, aof
        self.queue = None      # None outside MULTI, else the list of queued commands
        self.dirty = False     # a queued command was invalid, so EXEC must refuse

    def handle(self, args):
        name = args[0].upper()
        if name == b"MULTI":
            if self.queue is not None:
                return resp.error("ERR MULTI calls can not be nested")
            self.queue, self.dirty = [], False
            return resp.OK
        if name == b"DISCARD":
            if self.queue is None:
                return resp.error("ERR DISCARD without MULTI")
            self.queue = None
            return resp.OK
        if name == b"EXEC":
            return self._exec()
        if self.queue is not None:
            try:
                lookup(args)          # catch unknown commands and wrong arity now, like Redis
            except CommandError as exc:
                self.dirty = True
                return resp.error(str(exc))
            self.queue.append(args)
            return resp.simple("QUEUED")
        return self._run(args)

    def _run(self, args):
        reply, log = execute(self.store, args)
        if log is not None and self.aof is not None and not reply.startswith(b"-"):
            self.aof.append(log)
        return reply

    def _exec(self):
        if self.queue is None:
            return resp.error("ERR EXEC without MULTI")
        queued, dirty, self.queue = self.queue, self.dirty, None
        if dirty:
            return resp.error("EXECABORT Transaction discarded because of previous errors.")
        # Commands are single-threaded and never yield mid-batch, so nothing else can run between these: the batch is atomic.
        return resp.array([self._run(args) for args in queued])

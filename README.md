# mini-redis (Python)

An in-memory key-value store that speaks the Redis protocol (RESP), written in Python to learn how Redis-like systems manage memory, expire keys and survive crashes.

**Status: working, 43 tests passing. Not production software.** Built on 6 December 2026; the planned finish date was 13 December.

```
python -m miniredis --port 6380 --maxmemory 100mb --policy allkeys-lru --aof data.aof --fsync always
# any RESP client can connect (tests use a small built-in one; real redis-cli is not yet verified)
```

## What it supports
Strings (`SET` with `EX/PX/EXAT/PXAT/NX/XX/KEEPTTL`, `GET`, `MSET`, `MGET`, `APPEND`, `STRLEN`, `INCR/DECR/INCRBY/DECRBY`), lists, hashes, sets, `DEL`, `EXISTS`, `TYPE`, `KEYS`, `DBSIZE`, `FLUSHALL`, `EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT/TTL/PTTL/PERSIST`, `MULTI/EXEC/DISCARD`, `INFO`, `CONFIG GET/SET` (`maxmemory`, `maxmemory-policy`), pipelining. One database. No replication, clustering, pub/sub or Lua.

## How it works (the Python internals)
**Parser (`resp.py`).** TCP is a stream, so a command can arrive in pieces or many can arrive at once. The parser keeps a buffer and a cursor and returns a command only when all of it has arrived, otherwise it waits for more bytes. It enforces limits (64 MB per value, 100,000 arguments, 64 KB per line) so a hostile client cannot make the server allocate without bound.

**Server (`server.py`).** One `asyncio` event loop, one thread. Commands run to completion one at a time, so no locks are needed and a `MULTI/EXEC` batch is atomic because nothing can run in the middle. The cost is that one slow command (for example `KEYS` on millions of keys) delays every client, the same trade Redis makes. Replies for a whole pipeline are joined and written once. If a client stops reading, its write buffer grows until asyncio asks us to pause reading from it; past 64 MB it is disconnected.

**Keyspace (`store.py`).** `data` is an `OrderedDict`: its order *is* the LRU order. Reading a key does `move_to_end` (O(1)); evicting the coldest key is `popitem(last=False)` (O(1)). `expires` maps key to deadline; a min-heap of `(deadline, key)` lets a sweep find the next key to expire without scanning. Changing a TTL does not remove the old heap entry (that would be O(n)); the sweep ignores entries that no longer match `expires` ("lazy deletion"). Expiry is both lazy (an expired key found on access is deleted) and active (a sweep about every 100 ms, so keys nobody reads again do not pile up).

**Memory management.** Python does not tell you how much memory a value uses, so each entry is *estimated* (fixed overhead plus its bytes) and a running total is kept. Before a write, the store checks the total against `maxmemory`. Policies: `noeviction` (refuse the write with `-OOM`), `allkeys-lru`, `volatile-lru` (only keys with a TTL), `allkeys-random`. The decision is made *before* anything is evicted or changed, so a refused write changes nothing, including when a push would grow a list in place.

**Persistence (`aof.py`).** Every successful write is appended to a log in RESP form and replayed on start. Relative TTLs (`EX 10`) are logged as absolute deadlines (`PXAT`), otherwise a restart would restart every TTL. Expiry and eviction are logged as `DEL`. A half-written last command from a crash is detected and cut off; a malformed command in the middle of the file is an error with the byte offset, never silently skipped. `rewrite` compacts the file to the shortest commands that rebuild the data and swaps it in with an atomic rename.

## Trade-offs I chose
- **`--fsync always` by default**: every write is fsynced before the next, so a power cut loses nothing acknowledged. It is the slowest mode; `everysec` and `no` are available.
- **`noeviction` default, refuse writes at the limit**: nothing is silently dropped. Opt in to eviction with `--policy`.
- **Memory is an estimate**, not exact process memory. It is consistent and tested to never exceed the limit, but it is not what the operating system reports.

## Measured (single machine, Intel i5-1235U, client and server on the same laptop, `bench.py`)
| | one command at a time | pipelined 50 |
|---|---|---|
| SET | about 41,000 ops/s | about 150,000 ops/s |
| GET | about 46,000 ops/s | about 173,000 ops/s |
| INCR | about 52,000 ops/s | about 165,000 ops/s |

Per-command latency one at a time: p50 about 0.015 ms, p99 about 0.08 ms (benchmark ran without `--aof`, so no fsync cost is included). Real Redis is roughly an order of magnitude faster; this is Python on one thread. Run it yourself: `python -m miniredis --port 6391 &` then `python bench.py 6391 100000 50`.

## Tests
`pytest tests` runs 43 tests: the parser (partial reads, limits, garbage), the store (lazy and active expiry, LRU order, every eviction policy, "memory never exceeds the limit" under random writes, refused writes change nothing), and the server over a real socket (all command families, the real `redis-py` client, pipelining, `MULTI/EXEC`, protocol errors, `-OOM`, AOF restart with TTLs and collections, torn tail, mid-file corruption, rewrite, eviction logged and replayed).

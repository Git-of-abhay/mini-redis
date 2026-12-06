# mini-redis (Python)

An in-memory key-value store that speaks the Redis protocol (RESP), written in Python to learn how Redis-like systems manage memory, expire keys and survive crashes.

**Status: working, 43 tests passing, benchmarked against real Redis below. Not production software.** Built on 6 December 2026; the planned finish date was 13 December.

```
python -m miniredis --port 6380 --maxmemory 100mb --policy allkeys-lru --aof data.aof --fsync always
redis-cli -p 6380 set greeting hello   # any RESP client works: redis-cli and redis-py are both tested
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

## Measured against real Redis (same machine, same tool)
Intel i5-1235U, 16 GB. Real **Redis 7.2.4** (built from the official source) and Mini Redis ran one after the other on the same laptop, with no persistence on either, and were driven by the same `redis-benchmark` tool: 50 clients, 200,000 requests per command. Requests per second:

| | Redis 7.2.4 | Mini Redis | Mini Redis as a share of Redis |
|---|---|---|---|
| SET, one at a time | 227,015 | 118,343 | about 52% |
| GET, one at a time | 235,294 | 131,752 | about 56% |
| INCR, one at a time | 220,022 | 123,839 | about 56% |
| SET, pipelined 50 | 2,739,726 | 248,447 | about 9% |
| GET, pipelined 50 | 3,846,154 | 328,947 | about 9% |
| INCR, pipelined 50 | 3,773,585 | 281,294 | about 7% |

Reading it honestly: with plain request-reply Mini Redis reaches about half of Redis, because the network round trip dominates. Once requests are pipelined the interpreter is the limit and Redis is roughly 10 to 14 times faster. That gap is the cost of Python (one thread, interpreted parsing and dispatch) against optimised C.

Compatibility: the real `redis-cli` and the real `redis-py` client both work (16 commands checked with each, including `MULTI/EXEC`, TTLs, `CONFIG` and `INFO`).

Re-run it yourself: `./verify.sh` (it builds nothing; it needs `redis-benchmark` and `redis-server` on your PATH, for example from a Redis or Valkey package, and starts Mini Redis on a spare port).

## Tests
`pytest tests` runs 43 tests: the parser (partial reads, limits, garbage), the store (lazy and active expiry, LRU order, every eviction policy, "memory never exceeds the limit" under random writes, refused writes change nothing), and the server over a real socket (all command families, the real `redis-py` client, pipelining, `MULTI/EXEC`, protocol errors, `-OOM`, AOF restart with TTLs and collections, torn tail, mid-file corruption, rewrite, eviction logged and replayed).

## About this history
This project was built locally first and published in a few commits on 6 and 7 December 2026, so the public history is short and does not show how long each part took. The evidence is the 43 tests, `./verify.sh` and the benchmark above, not the commit count. Everything after that is committed separately, with real dates.

"""python -m miniredis --port 6380 --maxmemory 100mb --policy allkeys-lru --aof data.aof"""
import argparse
import asyncio

from .aof import FSYNC_MODES, Aof
from .commands import parse_bytes
from .server import Server
from .store import POLICIES, Store


def main():
    p = argparse.ArgumentParser(prog="miniredis")
    p.add_argument("--host", default="127.0.0.1", help="bind address (default: this machine only)")
    p.add_argument("--port", type=int, default=6380)
    p.add_argument("--maxmemory", default="0", help="memory limit, e.g. 100mb (0 = unlimited)")
    p.add_argument("--policy", default="noeviction", choices=POLICIES)
    p.add_argument("--aof", help="append-only file path (omit for no persistence)")
    p.add_argument("--fsync", default="always", choices=FSYNC_MODES, help="always (safest, default), everysec, or no")
    a = p.parse_args()

    store = Store(maxmemory=parse_bytes(a.maxmemory), policy=a.policy)
    aof = None
    if a.aof:
        replayed, torn = Aof.load(a.aof, store)
        print(f"loaded {replayed} commands from {a.aof}" + (f", removed {torn} torn bytes" if torn else ""))
        aof = Aof(a.aof, a.fsync)
        aof.open()

    async def run():
        server = Server(store, aof, a.host, a.port)
        await server.start()
        print(f"mini-redis listening on {server.host}:{server.port}")
        try:
            await asyncio.Event().wait()
        finally:
            await server.stop()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

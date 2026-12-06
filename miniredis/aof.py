"""Append-only file (AOF): durability by logging every write command, then replaying the log on start.

Each successful write is appended in the same RESP format clients use. On start the file is replayed into an empty store.
Three durability levels trade speed for safety (`fsync`):
  always    fsync after every write   (survives a power cut; slowest; the default here)
  everysec  fsync once a second       (loses at most about 1 s of writes in a crash; the usual choice)
  no        leave it to the OS        (fastest; the OS decides when data reaches the disk)

A crash can leave the last command half-written. That torn tail is detected and cut off on load. A malformed command in
the MIDDLE of the file is corruption, not a crash artefact, so loading stops with an error and the byte offset instead of
silently dropping data.

`rewrite()` compacts the file: it writes the shortest set of commands that rebuilds the current data to a temporary
file, fsyncs it, and swaps it in with an atomic rename, so a crash mid-rewrite leaves the old file intact.
"""
import os
from collections import deque

from . import resp
from .commands import execute

FSYNC_MODES = ("always", "everysec", "no")


class AofCorrupt(Exception):
    pass


class Aof:
    def __init__(self, path, fsync="always"):
        if fsync not in FSYNC_MODES:
            raise ValueError(f"fsync must be one of {FSYNC_MODES}")
        self.path, self.fsync = path, fsync
        self.file = None
        self.dirty = False
        self.bytes_written = 0

    def open(self):
        self.file = open(self.path, "ab")

    def append(self, args):
        data = resp.command(args)
        self.file.write(data)
        self.bytes_written += len(data)
        if self.fsync == "always":
            self.sync()
        else:
            self.dirty = True

    def sync(self):
        if self.file and not self.file.closed:
            self.file.flush()
            os.fsync(self.file.fileno())
        self.dirty = False

    def tick(self):
        """Called once a second by the server for the 'everysec' mode."""
        if self.dirty and self.fsync == "everysec":
            self.sync()

    def close(self):
        if self.file and not self.file.closed:
            self.sync()
            self.file.close()

    # ------------------------------------------------------------------------------------------ loading
    @staticmethod
    def load(path, store):
        """Replay the file into `store`. Returns (commands_replayed, torn_bytes_removed)."""
        if not os.path.exists(path):
            return 0, 0
        parser, fed, good, replayed = resp.Parser(), 0, 0, 0
        listener, store.on_remove = store.on_remove, None   # replay must not log or evict through the live hooks
        try:
            with open(path, "rb") as f:
                while chunk := f.read(1 << 20):
                    parser.feed(chunk)
                    fed += len(chunk)
                    try:
                        while (cmd := parser.next_command()) is not None:
                            reply, _ = execute(store, cmd)
                            if reply.startswith(b"-"):
                                raise AofCorrupt(f"{path}: command {replayed + 1} failed on replay: {reply[:80]!r}")
                            replayed += 1
                            good = fed - (len(parser.buf) - parser.pos)
                    except resp.ProtocolError as exc:
                        raise AofCorrupt(f"{path}: malformed data at byte {good}: {exc}") from None
        finally:
            store.on_remove = listener
        torn = os.path.getsize(path) - good
        if torn:
            with open(path, "r+b") as f:     # the incomplete last command of a crash: cut it off
                f.truncate(good)
        return replayed, torn

    # ----------------------------------------------------------------------------------------- rewrite
    def rewrite(self, store):
        """Compact the file to the commands that rebuild `store` as it is now."""
        tmp = self.path + ".rewrite"
        with open(tmp, "wb") as out:
            for key, value in list(store.data.items()):
                if store.exists(key) is False:
                    continue
                if isinstance(value, bytes):
                    out.write(resp.command([b"SET", key, value]))
                elif isinstance(value, deque):
                    items = list(value)
                    for i in range(0, len(items), 500):
                        out.write(resp.command([b"RPUSH", key, *items[i:i + 500]]))
                elif isinstance(value, dict):
                    flat = [x for pair in value.items() for x in pair]
                    for i in range(0, len(flat), 1000):
                        out.write(resp.command([b"HSET", key, *flat[i:i + 1000]]))
                elif isinstance(value, set):
                    members = list(value)
                    for i in range(0, len(members), 500):
                        out.write(resp.command([b"SADD", key, *members[i:i + 500]]))
                deadline = store.expires.get(key)
                if deadline is not None:
                    out.write(resp.command([b"PEXPIREAT", key, str(deadline).encode()]))
            out.flush()
            os.fsync(out.fileno())
        was_open = self.file is not None and not self.file.closed
        if was_open:
            self.file.close()
        os.replace(tmp, self.path)           # atomic: readers see the old file or the new one, never a mix
        if was_open:
            self.open()

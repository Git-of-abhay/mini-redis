"""The network layer: an asyncio TCP server speaking RESP.

One event loop, one thread. Commands run to completion one at a time, which is why no locks are needed anywhere and why a
MULTI/EXEC batch is atomic: nothing else can run in the middle. The price is that one slow command (KEYS on millions of
keys, an AOF rewrite) delays every client, the same trade Redis itself makes.

Per connection there is a Parser (bytes -> commands) and a Session (MULTI state). Replies for a whole pipeline are joined
and written once. If a client stops reading replies, the transport's write buffer grows; past a high-water mark asyncio
tells us to stop reading from that client (`pause_writing`) so it cannot make the server buffer without limit.
"""
import asyncio

from . import resp
from .commands import Session

MAX_WRITE_BUFFER = 64 * 1024 * 1024


class ClientProtocol(asyncio.Protocol):
    def __init__(self, server):
        self.server = server

    def connection_made(self, transport):
        self.transport = transport
        self.server.transports.add(transport)
        self.parser = resp.Parser()
        self.session = Session(self.server.store, self.server.aof)
        self.closing = False
        if self.server.clients >= self.server.maxclients:
            transport.write(resp.error("ERR max number of clients reached"))
            transport.close()
            self.closing = True
            return
        self.server.clients += 1
        self.server.total_connections += 1

    def connection_lost(self, exc):
        self.server.transports.discard(self.transport)
        if not self.closing:
            self.server.clients -= 1
        self.closing = True

    def pause_writing(self):
        self.transport.pause_reading()      # the client is not reading its replies: stop feeding it more work

    def resume_writing(self):
        self.transport.resume_reading()

    def data_received(self, data):
        if self.closing:
            return
        self.parser.feed(data)
        out, quit_after = [], False
        try:
            while (cmd := self.parser.next_command()) is not None:
                if cmd[0].upper() == b"QUIT":
                    out.append(resp.OK)
                    quit_after = True
                    break
                out.append(self.session.handle(cmd))
                self.server.commands_processed += 1
        except resp.ProtocolError as exc:
            out.append(resp.error(f"ERR Protocol error: {exc}"))
            quit_after = True
        if out:
            self.transport.write(b"".join(out))
        if quit_after or self.transport.get_write_buffer_size() > MAX_WRITE_BUFFER:
            self.closing = True
            self.server.clients -= 1
            self.transport.close()


class Server:
    def __init__(self, store, aof=None, host="127.0.0.1", port=6380, maxclients=10000):
        self.store, self.aof, self.host, self.port, self.maxclients = store, aof, host, port, maxclients
        self.clients = 0
        self.total_connections = 0
        self.commands_processed = 0
        self._server = None
        self._tasks = []
        self.transports = set()
        if aof is not None:     # expiry and eviction also change data: log them as DELs so a replay matches
            store.on_remove = lambda key: aof.append([b"DEL", key])

    async def start(self):
        loop = asyncio.get_running_loop()
        self._server = await loop.create_server(lambda: ClientProtocol(self), self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        self._tasks = [asyncio.create_task(self._every(0.1, self.store.sweep))]
        if self.aof is not None:
            self._tasks.append(asyncio.create_task(self._every(1.0, self.aof.tick)))

    @staticmethod
    async def _every(seconds, fn):
        while True:
            await asyncio.sleep(seconds)
            fn()

    async def stop(self):
        for t in self._tasks:
            t.cancel()
        if self._server:
            self._server.close()
            for t in list(self.transports):     # wait_closed() waits for every open connection (Python 3.12+), so close them
                t.close()
            await self._server.wait_closed()
        if self.aof:
            self.aof.close()

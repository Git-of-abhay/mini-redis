"""A running server in a background thread and a tiny RESP client, so tests exercise the real network path."""
import asyncio
import socket
import threading

from miniredis.aof import Aof
from miniredis.server import Server
from miniredis.store import Store


class RunningServer:
    def __init__(self, store=None, aof_path=None, fsync="always", **server_kw):
        self.store = store or Store()
        self.aof = None
        if aof_path:
            Aof.load(aof_path, self.store)
            self.aof = Aof(aof_path, fsync)
            self.aof.open()
        self.server_kw = server_kw

    def __enter__(self):
        self.loop = asyncio.new_event_loop()
        ready = threading.Event()

        def run():
            asyncio.set_event_loop(self.loop)
            self.server = Server(self.store, self.aof, "127.0.0.1", 0, **self.server_kw)
            self.loop.run_until_complete(self.server.start())
            ready.set()
            self.loop.run_forever()

        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()
        ready.wait(10)
        self.port = self.server.port
        return self

    def __exit__(self, *exc):
        asyncio.run_coroutine_threadsafe(self.server.stop(), self.loop).result(10)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(10)

    def client(self):
        return Client(self.port)


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.buf = b""

    def close(self):
        self.sock.close()

    def send_raw(self, data):
        self.sock.sendall(data)

    def _fill(self):
        chunk = self.sock.recv(65536)
        if not chunk:
            raise ConnectionError("closed")
        self.buf += chunk

    def _line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def reply(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return Exception(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            while len(self.buf) < n + 2:
                self._fill()
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return data
        if kind == b"*":
            n = int(rest)
            return None if n < 0 else [self.reply() for _ in range(n)]
        raise AssertionError(f"bad reply {line!r}")

    def cmd(self, *args):
        from miniredis import resp
        self.sock.sendall(resp.command([a if isinstance(a, bytes) else str(a).encode() for a in args]))
        return self.reply()

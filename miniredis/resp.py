"""RESP2, the Redis wire protocol: an incremental parser for requests and encoders for replies.

A request is normally an array of bulk strings:   *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n
A request may also be an "inline" command typed by hand (telnet, netcat):   GET foo\r\n

TCP delivers bytes, not messages: a command can arrive split across reads, and several commands (a pipeline) can arrive
in one read. So the Parser keeps a buffer, parses as many COMPLETE commands as it can, and leaves a partial one in place
until more bytes arrive. Limits on sizes stop a client from making the server buffer without bound.
"""

CRLF = b"\r\n"
MAX_BULK = 64 * 1024 * 1024   # largest single argument
MAX_ARGS = 100_000            # most arguments in one command
MAX_LINE = 64 * 1024          # longest header or inline line


class ProtocolError(Exception):
    """The client sent bytes that are not valid RESP. The connection is closed after replying with the message."""


class Parser:
    def __init__(self):
        self.buf = bytearray()
        self.pos = 0

    def feed(self, data):
        self.buf += data

    def next_command(self):
        """Return the next complete command as a list of bytes, or None if more data is needed. May raise ProtocolError."""
        while True:
            if self.pos >= len(self.buf):
                self._compact()
                return None
            cmd = self._multibulk() if self.buf[self.pos] == 0x2A else self._inline()  # 0x2A is '*'
            if cmd is None:
                self._compact()
                return None
            if cmd:  # a blank line or "*0" is ignored, as Redis does
                self._compact()
                return cmd

    def _compact(self):
        # Drop what was consumed, but not on every command (that would copy the buffer each time).
        if self.pos and (self.pos == len(self.buf) or self.pos > 65536):
            del self.buf[: self.pos]
            self.pos = 0

    def _line_end(self, start):
        end = self.buf.find(CRLF, start)
        if end == -1 and len(self.buf) - start > MAX_LINE:
            raise ProtocolError("too big inline request" if self.buf[start] != 0x2A else "too big mbulk count string")
        return end

    @staticmethod
    def _number(raw, what):
        try:
            return int(raw)
        except ValueError:
            raise ProtocolError(f"invalid {what} length") from None

    def _multibulk(self):
        buf, p = self.buf, self.pos
        end = self._line_end(p)
        if end == -1:
            return None
        count = self._number(buf[p + 1 : end], "multibulk")
        if count > MAX_ARGS:
            raise ProtocolError("invalid multibulk length")
        p = end + 2
        if count <= 0:
            self.pos = p
            return []
        args = []
        for _ in range(count):
            if p >= len(buf):
                return None
            if buf[p] != 0x24:  # '$'
                raise ProtocolError(f"expected '$', got '{chr(buf[p])}'")
            end = self._line_end(p)
            if end == -1:
                return None
            length = self._number(buf[p + 1 : end], "bulk")
            if length < 0 or length > MAX_BULK:
                raise ProtocolError("invalid bulk length")
            start, stop = end + 2, end + 2 + length
            if len(buf) < stop + 2:
                return None
            if buf[stop : stop + 2] != CRLF:
                raise ProtocolError("bulk string is not terminated by CRLF")
            args.append(bytes(buf[start:stop]))
            p = stop + 2
        self.pos = p
        return args

    def _inline(self):
        buf, p = self.buf, self.pos
        end = buf.find(b"\n", p)
        if end == -1:
            if len(buf) - p > MAX_LINE:
                raise ProtocolError("too big inline request")
            return None
        line = bytes(buf[p:end]).rstrip(b"\r")
        self.pos = end + 1
        return line.split()


# ----------------------------------------------------------------------------------------------- replies

def simple(text):
    return b"+" + text.encode() + CRLF


def error(text):
    return b"-" + text.encode() + CRLF


def integer(n):
    return b":" + str(n).encode() + CRLF


def bulk(value):
    """A bytes value, or None for the null bulk string (a missing key)."""
    if value is None:
        return b"$-1\r\n"
    return b"$" + str(len(value)).encode() + CRLF + value + CRLF


def array(items):
    """items: a list of already-encoded replies, or None for the null array."""
    if items is None:
        return b"*-1\r\n"
    return b"*" + str(len(items)).encode() + CRLF + b"".join(items)


def command(args):
    """Encode a command (a list of bytes) as the array of bulk strings that clients and the AOF file use."""
    return b"*" + str(len(args)).encode() + CRLF + b"".join(b"$" + str(len(a)).encode() + CRLF + a + CRLF for a in args)


OK = simple("OK")
NULL = bulk(None)

import pytest

from miniredis import resp


def parse_all(chunks):
    p = resp.Parser()
    out = []
    for c in chunks:
        p.feed(c)
        while (cmd := p.next_command()) is not None:
            out.append(cmd)
    return out


def test_a_simple_command():
    assert parse_all([b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n"]) == [[b"GET", b"foo"]]


def test_pipelined_commands_in_one_read():
    data = resp.command([b"SET", b"a", b"1"]) + resp.command([b"GET", b"a"]) + resp.command([b"PING"])
    assert parse_all([data]) == [[b"SET", b"a", b"1"], [b"GET", b"a"], [b"PING"]]


def test_a_command_split_at_every_byte_still_parses():
    data = resp.command([b"SET", b"key", b"va\r\nlue"])  # the value itself contains CRLF
    assert parse_all([data[i:i + 1] for i in range(len(data))]) == [[b"SET", b"key", b"va\r\nlue"]]


def test_incomplete_command_waits_for_more_bytes():
    p = resp.Parser()
    p.feed(b"*2\r\n$3\r\nGET\r\n$3\r\nfo")
    assert p.next_command() is None
    p.feed(b"o\r\n")
    assert p.next_command() == [b"GET", b"foo"]


def test_binary_safe_values():
    value = bytes(range(256))
    assert parse_all([resp.command([b"SET", b"k", value])]) == [[b"SET", b"k", value]]


def test_inline_commands_and_blank_lines():
    assert parse_all([b"PING\r\n\r\nSET a 1\n"]) == [[b"PING"], [b"SET", b"a", b"1"]]


def test_empty_array_is_ignored():
    assert parse_all([b"*0\r\n" + resp.command([b"PING"])]) == [[b"PING"]]


@pytest.mark.parametrize("data", [
    b"*abc\r\n",                          # count is not a number
    b"*1\r\n:5\r\n",                      # an argument that is not a bulk string
    b"*1\r\n$-5\r\nxx\r\n",               # negative length
    b"*1\r\n$3\r\nabcXY",                 # bulk not terminated by CRLF
    b"*1\r\n$99999999999\r\n",            # larger than the limit
    b"*9999999\r\n",                      # too many arguments
])
def test_invalid_input_raises_protocol_error(data):
    p = resp.Parser()
    p.feed(data)
    with pytest.raises(resp.ProtocolError):
        p.next_command()


def test_an_endless_line_without_newline_is_cut_off():
    p = resp.Parser()
    p.feed(b"x" * (resp.MAX_LINE + 10))
    with pytest.raises(resp.ProtocolError):
        p.next_command()


def test_encoders():
    assert resp.simple("OK") == b"+OK\r\n"
    assert resp.error("ERR bad") == b"-ERR bad\r\n"
    assert resp.integer(-3) == b":-3\r\n"
    assert resp.bulk(b"hi") == b"$2\r\nhi\r\n"
    assert resp.bulk(None) == b"$-1\r\n"
    assert resp.array([resp.integer(1), resp.bulk(b"a")]) == b"*2\r\n:1\r\n$1\r\na\r\n"
    assert resp.array(None) == b"*-1\r\n"
    assert resp.command([b"GET", b"k"]) == b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"


def test_buffer_is_released_after_many_commands():
    p = resp.Parser()
    for _ in range(5000):
        p.feed(resp.command([b"SET", b"k", b"v" * 50]))
        assert p.next_command()
    assert len(p.buf) == 0

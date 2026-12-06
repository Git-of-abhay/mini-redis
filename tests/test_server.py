import os

import pytest

from miniredis.aof import Aof, AofCorrupt
from miniredis.store import Store
from tests.helpers import RunningServer


def test_strings_counters_and_errors_over_the_network():
    with RunningServer() as srv:
        c = srv.client()
        assert c.cmd("PING") == "PONG"
        assert c.cmd("SET", "k", "v") == "OK" and c.cmd("GET", "k") == b"v"
        assert c.cmd("INCR", "n") == 1 and c.cmd("INCRBY", "n", 9) == 10
        assert str(c.cmd("INCR", "k")).startswith("ERR value is not an integer") or "not an integer" in str(c.cmd("INCR", "k"))
        assert "unknown command" in str(c.cmd("NOPE"))
        assert "wrong number of arguments" in str(c.cmd("GET"))
        assert c.cmd("SET", "k", "x", "NX") is None          # NX: key exists, so nothing happens
        assert c.cmd("DEL", "k", "n", "missing") == 2


def test_wrong_type_is_refused():
    with RunningServer() as srv:
        c = srv.client()
        c.cmd("RPUSH", "l", "a")
        assert "WRONGTYPE" in str(c.cmd("GET", "l"))
        assert c.cmd("TYPE", "l") == "list"


def test_lists_hashes_sets():
    with RunningServer() as srv:
        c = srv.client()
        assert c.cmd("RPUSH", "l", "a", "b", "c") == 3 and c.cmd("LPUSH", "l", "z") == 4
        assert c.cmd("LRANGE", "l", 0, -1) == [b"z", b"a", b"b", b"c"] and c.cmd("LPOP", "l") == b"z"
        assert c.cmd("HSET", "h", "f", "1", "g", "2") == 2 and c.cmd("HGET", "h", "g") == b"2" and c.cmd("HLEN", "h") == 2
        assert c.cmd("SADD", "s", "a", "b", "a") == 2 and c.cmd("SISMEMBER", "s", "b") == 1 and c.cmd("SCARD", "s") == 2
        c.cmd("LPOP", "l"), c.cmd("LPOP", "l"), c.cmd("LPOP", "l")
        assert c.cmd("EXISTS", "l") == 0       # an emptied list is deleted, like Redis


def test_pipelined_commands_reply_in_order():
    with RunningServer() as srv:
        c = srv.client()
        from miniredis import resp
        c.send_raw(b"".join(resp.command([b"INCR", b"x"]) for _ in range(200)))
        assert [c.reply() for _ in range(200)] == list(range(1, 201))


def test_multi_exec_runs_together_and_discard_drops():
    with RunningServer() as srv:
        c = srv.client()
        assert c.cmd("MULTI") == "OK" and c.cmd("SET", "a", "1") == "QUEUED" and c.cmd("INCR", "a") == "QUEUED"
        assert c.cmd("EXEC") == ["OK", 2]
        c.cmd("MULTI"); c.cmd("SET", "a", "99")
        assert c.cmd("DISCARD") == "OK" and c.cmd("GET", "a") == b"2"
        c.cmd("MULTI"); assert "unknown command" in str(c.cmd("NOPE"))
        assert "EXECABORT" in str(c.cmd("EXEC"))


def test_ttl_over_the_network():
    import time
    with RunningServer() as srv:
        c = srv.client()
        c.cmd("SET", "t", "v", "PX", 150)
        assert 0 < c.cmd("PTTL", "t") <= 150
        time.sleep(0.4)                       # the 100 ms active sweep removes it even though nobody reads it
        assert srv.store.used_memory == 0 and c.cmd("GET", "t") is None and c.cmd("TTL", "t") == -2


def test_garbage_input_closes_the_connection_with_an_error_and_the_server_survives():
    with RunningServer() as srv:
        bad = srv.client()
        bad.send_raw(b"*1\r\n$abc\r\n")
        assert "Protocol error" in str(bad.reply())
        assert srv.client().cmd("PING") == "PONG"


def test_oom_is_reported_and_reads_still_work():
    with RunningServer(store=Store(maxmemory=400, policy="noeviction")) as srv:
        c = srv.client()
        assert c.cmd("SET", "a", "x" * 50) == "OK"
        assert str(c.cmd("SET", "b", "x" * 500)).startswith("OOM")
        assert c.cmd("GET", "a") == b"x" * 50


def test_aof_survives_a_restart_including_ttl_and_collections(tmp_path):
    path = str(tmp_path / "a.aof")
    with RunningServer(aof_path=path) as srv:
        c = srv.client()
        c.cmd("SET", "s", "1"); c.cmd("INCR", "s"); c.cmd("RPUSH", "l", "a", "b"); c.cmd("HSET", "h", "f", "v")
        c.cmd("SADD", "z", "m"); c.cmd("SET", "gone", "x"); c.cmd("DEL", "gone"); c.cmd("SET", "t", "v", "EX", 1000)
    with RunningServer(aof_path=path) as srv:
        c = srv.client()
        assert c.cmd("GET", "s") == b"2" and c.cmd("LRANGE", "l", 0, -1) == [b"a", b"b"]
        assert c.cmd("HGET", "h", "f") == b"v" and c.cmd("SISMEMBER", "z", "m") == 1
        assert c.cmd("EXISTS", "gone") == 0 and 900_000 < c.cmd("PTTL", "t") <= 1_000_000   # the deadline survived, not restarted


def test_a_torn_last_command_is_cut_off_and_data_before_it_loads(tmp_path):
    path = str(tmp_path / "a.aof")
    with RunningServer(aof_path=path) as srv:
        srv.client().cmd("SET", "k", "v")
    with open(path, "ab") as f:
        f.write(b"*3\r\n$3\r\nSET\r\n$1\r\nx")     # a crash mid-write
    store = Store()
    replayed, torn = Aof.load(path, store)
    assert replayed == 1 and torn > 0 and store.get(b"k") == b"v"
    assert Aof.load(path, Store()) == (1, 0)       # the file is clean now


def test_corruption_in_the_middle_is_an_error_not_silent_data_loss(tmp_path):
    path = str(tmp_path / "a.aof")
    with open(path, "wb") as f:
        f.write(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\nGARBAGE\r\n*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n")
    with pytest.raises(AofCorrupt):
        Aof.load(path, Store())


def test_rewrite_compacts_and_rebuilds_the_same_data(tmp_path):
    path = str(tmp_path / "a.aof")
    with RunningServer(aof_path=path) as srv:
        c = srv.client()
        for _ in range(500):
            c.cmd("INCR", "n")
        c.cmd("RPUSH", "l", "a", "b")
        before = os.path.getsize(path)
        srv.aof.rewrite(srv.store)
        assert os.path.getsize(path) < before / 10
        c.cmd("INCR", "n")                 # appends still work after the swap
    with RunningServer(aof_path=path) as srv:
        assert srv.client().cmd("GET", "n") == b"501" and srv.client().cmd("LLEN", "l") == 2


def test_eviction_is_logged_so_a_replay_matches(tmp_path):
    path = str(tmp_path / "a.aof")
    with RunningServer(store=Store(maxmemory=1200, policy="allkeys-lru"), aof_path=path) as srv:
        c = srv.client()
        for i in range(30):
            c.cmd("SET", f"k{i}", "x" * 50)
        live = sorted(srv.store.data)
        assert srv.store.evicted_keys > 0
    store = Store()
    Aof.load(path, store)
    assert sorted(store.data) == live

"""Throughput and latency against a running server: python bench.py [port] [requests] [pipeline]
Pipelining sends `pipeline` commands before reading replies, the way real clients batch to cut round trips."""
import socket
import sys
import time

from miniredis import resp

port = int(sys.argv[1]) if len(sys.argv) > 1 else 6380
n = int(sys.argv[2]) if len(sys.argv) > 2 else 100_000
depth = int(sys.argv[3]) if len(sys.argv) > 3 else 1


def run(name, make, lines):
    """`lines` = CRLF-terminated lines in one reply: 1 for +OK / :n, 2 for a found bulk string."""
    s = socket.create_connection(("127.0.0.1", port))
    lat, start, i = [], time.perf_counter(), 0
    while i < n:
        batch = min(depth, n - i)
        payload = b"".join(make(i + j) for j in range(batch))
        t = time.perf_counter()
        s.sendall(payload)
        want, seen = batch * lines, 0
        while seen < want:
            seen += s.recv(1 << 20).count(b"\r\n")
        lat.append((time.perf_counter() - t) * 1000)
        i += batch
    wall = time.perf_counter() - start
    lat.sort()
    print(f"{name:10} {n / wall:>10,.0f} ops/s   per-batch p50 {lat[len(lat)//2]:.3f} ms  p99 {lat[int(len(lat)*.99)]:.3f} ms  (pipeline {depth})")
    s.close()


run("SET", lambda i: resp.command([b"SET", b"key:%d" % (i % 10000), b"value"]), 1)
run("GET", lambda i: resp.command([b"GET", b"key:%d" % (i % 10000)]), 2)
run("INCR", lambda i: resp.command([b"INCR", b"counter"]), 1)

#!/usr/bin/env python3
"""A TCP proxy for failure tests: delays every chunk and can rewrite a same-length byte string in the answers.

usage: proxy.py LISTEN_PORT HOST PORT [DELAY_SECONDS [OLD NEW]]
  DELAY_SECONDS  each direction waits this long before forwarding (a slow node)
  OLD NEW        same-length strings; OLD is replaced by NEW in what the node sends back (a replica that
                 reports other ledgers, e.g. 107370001- -> 107380001- in `complete_ledgers`)
"""
import socket
import sys
import threading
import time

listen, host, port = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
delay = float(sys.argv[4]) if len(sys.argv) > 4 else 0.0
old = sys.argv[5].encode() if len(sys.argv) > 5 else None
new = sys.argv[6].encode() if len(sys.argv) > 6 else None
assert old is None or len(old) == len(new), "OLD and NEW must have the same length"


def pipe(src, dst, rewrite):
    try:
        while True:
            b = src.recv(65536)
            if not b:
                break
            if delay:
                time.sleep(delay)
            if rewrite and old:
                b = b.replace(old, new)
            dst.sendall(b)
    except OSError:
        pass
    for s in (src, dst):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", listen))
srv.listen(256)
while True:
    c, _ = srv.accept()
    try:
        u = socket.create_connection((host, port), timeout=10)
    except OSError:
        c.close()
        continue
    threading.Thread(target=pipe, args=(c, u, False), daemon=True).start()
    threading.Thread(target=pipe, args=(u, c, True), daemon=True).start()

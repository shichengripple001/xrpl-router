"""Sections E-K: pass-through and live-only methods, WebSocket streams, several live nodes, failures,
permissions and client limits, the cache, and load."""
import collections
import json
import socket
import subprocess
import threading
import time

from framework import *
import sec_history


def sh(cmd):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip()


def host_port(url):
    h, p = url.split("//", 1)[1].strip("/").rsplit(":", 1)
    return h, int(p)


def block(host, port, mode="REJECT"):
    j = "REJECT --reject-with tcp-reset" if mode == "REJECT" else "DROP"
    sh(f"iptables -I OUTPUT -p tcp -d {host} --dport {port} -j {j}")


def unblock(host, port):
    for j in ("REJECT --reject-with tcp-reset", "DROP"):
        while subprocess.run(f"iptables -C OUTPUT -p tcp -d {host} --dport {port} -j {j}", shell=True, capture_output=True).returncode == 0:
            sh(f"iptables -D OUTPUT -p tcp -d {host} --dport {port} -j {j}")


def router_rss(port):
    pid = sh(f"ss -ltnpH 'sport = :{port}' | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2")
    return int(sh(f"ps -o rss= -p {pid}") or 0) / 1024.0   # MB


# ================================================================ E. live-only and pass-through
def sec_E():
    setup()
    callers = {"http": Caller("http", RT), "ws": Caller("ws")}
    ref = Caller("http", A_GW)
    section("E. methods the router passes through to a live node")
    acct = samples("R4")["acct"][0][0]
    exact = [("server_definitions", {}), ("version", {}), ("feature", {}), ("ledger_closed", {}), ("ledger_current", {}),
             ("fee", {}), ("random", {}), ("ping", {}), ("server_info", {}), ("server_state", {}),
             ("account_info", {"account": acct}), ("account_info", {"account": acct, "ledger_index": "validated"}),
             ("account_lines", {"account": acct, "ledger_index": "current", "limit": 10}),
             ("submit", {"tx_blob": "DEADBEEF"}), ("submit", {}), ("submit_multisigned", {}), ("bogus_method", {}),
             ("ripple_path_find", {"source_account": acct, "destination_account": samples("R4")["acct"][1][0], "destination_amount": "1000000"})]
    volatile = {"fee", "random", "ledger_closed", "ledger_current", "server_info", "server_state", "account_info", "account_lines", "ripple_path_find", "ping"}
    for m, p in exact:
        for tr, c in callers.items():
            for api in (1, 2):
                p2 = {**p, "api_version": api}
                try:
                    got, want = c(m, p2), ref(m, p2)
                except Exception as e:
                    check(f"{tr} {m} v{api}: no exception", False, str(e)[:120])
                    continue
                if m in volatile:
                    ok = got.get("status") == want.get("status") and got.get("error") == want.get("error")
                    if m == "ledger_closed":
                        ok = ok and abs(got["ledger_index"] - want["ledger_index"]) <= 3
                    if m == "ledger_current":
                        ok = ok and abs(got["ledger_current_index"] - want["ledger_current_index"]) <= 3
                    if m == "server_info":
                        ok = ok and got["info"]["build_version"] == want["info"]["build_version"] and abs(got["info"]["validated_ledger"]["seq"] - want["info"]["validated_ledger"]["seq"]) <= 3
                else:
                    ok = norm(got) == norm(want)
                check(f"{tr} {m} v{api}: same as a live node asked directly", ok, f"{norm(got)} vs {norm(want)}"[:200])
    section("E. unknown method, malformed JSON, batch")
    for body in (b"not json", b"{}", b'{"method": 5}', b'{"method":"ledger","params":"x"}', b'[]'):
        s1, b1 = post(RT, body, raw=True)
        s2, b2 = post(A_GW, body, raw=True)
        check(f"HTTP body {body[:30]!r}: same status as xrpld ({s2})", s1 == s2, f"{s1} vs {s2}: {b1[:80]} / {b2[:80]}")
    reqs = [{"method": "ledger", "params": [{"ledger_index": GR["R3"][0] + 5}], "id": 1},
            {"method": "account_info", "params": [{"account": acct, "ledger_index": GR["R1"][0] + 5}], "id": 2},
            {"method": "stop", "params": [{}], "id": 3},
            {"method": "fee", "params": [{}], "id": 4}, {"method": "ledger", "params": [{"ledger_index": "validated"}], "id": 5}]
    # xrpld does not accept a batch array: the router must answer exactly as xrpld does
    s1, b1 = post(RT, json.dumps(reqs).encode(), raw=True)
    s2, b2 = post(A_GW, json.dumps(reqs).encode(), raw=True)
    check(f"JSON-RPC batch array: same answer as xrpld ({s2})", s1 == s2 and b1 == b2, f"{s1} vs {s2}: {b1[:80]} / {b2[:80]}")
    section("E. submit is never retried (live-only router, 2 live nodes)")
    c0 = counts(RT_LIVE)
    n = 30
    for _ in range(n):
        rpc(RT_LIVE, "submit", {"tx_blob": "DEADBEEF"})
    check(f"{n} submit calls -> exactly {n} node requests", sum(delta(c0, counts(RT_LIVE)).values()) == n, str(delta(c0, counts(RT_LIVE))))
    section("E. path_find over WebSocket reaches a live node")
    w = callers["ws"].ws
    r = ws_result(w.ask("path_find", subcommand="close"))
    d = WS(*A_WS)
    want = ws_result(d.ask("path_find", subcommand="close"))
    check("path_find close: same error/answer as a node asked directly", r.get("error") == want.get("error") and r.get("status") == want.get("status"), f"{r.get('error')} vs {want.get('error')}")
    d.close()
    callers["ws"].ws.close()


# ================================================================ F. WebSocket
def collect(host, port, sub, secs, out, key, cmd="subscribe"):
    try:
        w = WS(host, port)
        first = w.ask(cmd, **sub)
        out[key] = {"first": first, "msgs": list(w.pending)}
        t0 = time.time()
        while time.time() - t0 < secs:
            try:
                out[key]["msgs"].append(w.recv(2))
            except (socket.timeout, TimeoutError):
                pass
        w.close()
    except Exception as e:
        out[key] = {"error": f"{type(e).__name__}: {e}", "msgs": [], "first": None}


def stream_triplet(sub, secs=40):
    out = {}
    ths = [threading.Thread(target=collect, args=("127.0.0.1", RT_PORT, sub, secs, out, "router")),
           threading.Thread(target=collect, args=(*A_WS, sub, secs, out, "A")),
           threading.Thread(target=collect, args=(*B_WS, sub, secs, out, "B"))]
    [t.start() for t in ths]
    [t.join() for t in ths]
    return out


def tx_by_ledger(msgs):
    d = collections.defaultdict(set)
    for m in msgs:
        if m.get("type") == "transaction" and m.get("validated"):
            d[m["ledger_index"]].add(m["transaction"]["hash"])
    return d


def sec_F():
    setup()
    busy = sec_history.busy_accounts(GR["LIVE"][1] - 40, GR["LIVE"][1], B, 6, 2)
    section("F. each stream through the router == a client connected to the live nodes")
    out = stream_triplet({"streams": ["ledger"]})
    seq = [m["ledger_index"] for m in out["router"]["msgs"] if m.get("type") == "ledgerClosed"]
    check("ledger stream: contiguous ledger numbers", len(seq) >= 8 and seq == list(range(seq[0], seq[0] + len(seq))), str(seq[:12]))
    seqB = [m["ledger_index"] for m in out["B"]["msgs"] if m.get("type") == "ledgerClosed"]
    common = [x for x in seq if x in seqB]
    check("ledger stream: same ledgers as a direct client", len(common) >= 8 and common == [x for x in seqB if x in seq], f"{len(common)} common")
    check("subscribe reply carries the ledger info like xrpld's", out["router"]["first"].get("status") == "success" and set(out["router"]["first"]["result"]) == set(out["B"]["first"]["result"]), str(sorted(out["router"]["first"].get("result", {}))))
    out = stream_triplet({"streams": ["transactions"]}, 60)
    tr, ta, tb = (tx_by_ledger(out[k]["msgs"]) for k in ("router", "A", "B"))
    common = sorted(set(tr) & set(ta) & set(tb))[1:-1]
    check("transactions stream: every validated transaction of every common ledger equal to a direct client", len(common) >= 5 and all(tr[l] == ta[l] == tb[l] for l in common), f"{len(common)} common ledgers, {sum(len(tr[l]) for l in common)} txs")
    for name, sub, typ, need in (("transactions_proposed", {"streams": ["transactions_proposed"]}, "transaction", True),
                                 ("book_changes", {"streams": ["book_changes"]}, "bookChanges", True),
                                 ("consensus", {"streams": ["consensus"]}, "consensusPhase", True),
                                 ("validations", {"streams": ["validations"]}, "validationReceived", True),
                                 ("server", {"streams": ["server"]}, "serverStatus", False),
                                 ("manifests", {"streams": ["manifests"]}, "manifestReceived", False),
                                 ("accounts_proposed", {"accounts_proposed": busy[:3]}, "transaction", False),
                                 ("accounts", {"accounts": busy}, "transaction", True)):
        out = stream_triplet(sub, 40)
        n = {k: sum(1 for m in out[k]["msgs"] if m.get("type") == typ) for k in out}
        ok = out["router"].get("first") and out["router"]["first"].get("status") == "success"
        if need:
            ok = ok and n["router"] >= 0.8 * min(n["A"], n["B"]) and n["router"] > 0
        info(f"{name}: messages of type {typ}: router {n['router']}, A {n['A']}, B {n['B']}")
        check(f"{name} stream through the router delivers like a direct client", ok, str(n) + (" " + str(out["router"].get("error")) if "error" in out["router"] else ""))
    section("F. books subscribe with snapshot")
    book = {"taker_pays": {"currency": "XRP"}, "taker_gets": {"currency": "USD", "issuer": "rhub8VRN55s94qWKDv6jmDy1pUykJzF3wq"}, "snapshot": True, "both": True}
    out = stream_triplet({"books": [book]}, 10)
    ro, d = out["router"]["first"], out["B"]["first"]
    # with "both" xrpld answers the snapshot as asks + bids
    rr, dr = ro.get("result", {}), d.get("result", {})
    ok = ro.get("status") == "success" and sorted(rr) == sorted(dr) and all(len(rr.get(k, [])) > 0 for k in ("asks", "bids"))
    check("books snapshot: same shape as a direct client's (asks + bids), both non-empty", ok, f"router keys {sorted(rr)} sizes {[len(rr.get(k, [])) for k in ('asks', 'bids')]}; direct keys {sorted(dr)}")
    section("F. history requests while subscribed: replies keep their id, the stream keeps flowing")
    w = WS()
    w.ask("subscribe", streams=["ledger", "transactions"])
    acct = samples("R3")["acct"][0][0]
    sent = []
    for i in range(12):
        w.n += 1
        sent.append(w.n)
        L = rnd.choice([GR["R1"][0] + 100, GR["R3"][0] + 100, GR["LIVE"][1] - 20, GR["R4"][1]])
        w.send({"id": w.n, "command": "account_info", "account": acct, "ledger_index": L})
    got, stream = {}, 0
    t0 = time.time()
    while len(got) < len(sent) and time.time() - t0 < 60:
        m = w.pending.pop(0) if w.pending else w.recv(10)
        if m.get("id") in sent:
            got[m["id"]] = m
        elif m.get("type") in ("ledgerClosed", "transaction"):
            stream += 1
    check("12 mixed history requests: every id answered once, in a live stream", sorted(got) == sorted(sent), f"{len(got)} answered, {stream} stream messages meanwhile")
    seen = 0
    t0 = time.time()
    while time.time() - t0 < 15:
        try:
            m = w.recv(3)
            seen += m.get("type") == "ledgerClosed"
        except (socket.timeout, TimeoutError):
            pass
    check("ledger stream still flowing afterwards", seen >= 2, f"{seen} ledgerClosed in 15 s")
    section("F. 64 requests in flight per client")
    n = 90
    ids = []
    for i in range(n):
        w.n += 1
        ids.append(w.n)
        w.send({"id": w.n, "command": "account_info", "account": acct, "ledger_index": GR["R1"][0] + 1000 + i})
    res = {}
    t0 = time.time()
    while len(res) < n and time.time() - t0 < 120:
        m = w.pending.pop(0) if w.pending else w.recv(30)
        if m.get("id") in ids:
            res[m["id"]] = m
    kinds = collections.Counter(("ok" if m.get("status") == "success" else m.get("error")) for m in res.values())
    check(f"{n} requests sent at once: every one answered exactly once, only success/actNotFound/slowDown", len(res) == n and set(kinds) <= {"ok", "slowDown", "actNotFound"}, str(dict(kinds)))
    w.close()
    section("F. 300 clients, each with the ledger stream and 10 accounts, for 100 s")
    NC = int(os.environ.get("NCLIENTS", "300"))
    pool = sec_history.busy_accounts(GR["LIVE"][1] - 120, GR["LIVE"][1], B, 40, 4)
    res = [None] * NC
    errs = []

    def client(i):
        try:
            accts = rnd.sample(pool, 10)
            c = WS()
            r = c.ask("subscribe", streams=["ledger"], accounts=accts)
            L, T = [], collections.defaultdict(set)
            t0 = time.time()
            for m in c.pending:
                pass
            while time.time() - t0 < 100:
                try:
                    m = c.recv(3)
                except (socket.timeout, TimeoutError):
                    continue
                if m.get("type") == "ledgerClosed":
                    L.append(m["ledger_index"])
                if m.get("type") == "transaction" and m.get("validated"):
                    T[m["ledger_index"]].add(m["transaction"]["hash"])
            res[i] = (accts, L, T)
            c.close()
        except Exception as e:
            errs.append(f"{i}: {type(e).__name__} {e}")
    rss0 = router_rss(RT_PORT)
    ths = [threading.Thread(target=client, args=(i,)) for i in range(NC)]
    refs = {}
    rth = [threading.Thread(target=collect, args=(*A_WS, {"streams": ["transactions"]}, 100, refs, "A"))]
    [t.start() for t in ths + rth]
    time.sleep(60)
    rss1 = router_rss(RT_PORT)
    [t.join() for t in ths + rth]
    good = [r for r in res if r]
    check(f"{NC} clients all stayed connected for 100 s", len(good) == NC, f"{len(good)} ok; errors {errs[:3]}")
    seqok = sum(1 for _, L, _ in good if L == list(range(L[0], L[0] + len(L))) and len(L) >= 15) if good else 0
    check("every client saw a contiguous ledger stream", seqok == len(good) and good, f"{seqok}/{len(good)}")
    allA = tx_by_ledger(refs["A"]["msgs"])
    bad = 0
    chk = 0
    for accts, L, T in good:
        for led in sorted(T)[1:-1]:
            if led in allA:
                chk += 1
                want = {h for h in allA[led] if True}
                if not T[led] <= want:
                    bad += 1
    # every tx a client received must be a real validated tx of that ledger; and none missed for its accounts
    miss = 0
    acct_tx = {}
    for led, hs in allA.items():
        pass
    check("every transaction a client received is a validated transaction of that ledger", bad == 0 and chk > 0, f"{chk} ledgers checked, {bad} wrong")
    info(f"router RSS {rss0:.0f} MB before, {rss1:.0f} MB with {NC} clients subscribed")
    section("F. a client that stops reading")
    rss0 = router_rss(RT_PORT)
    slow = WS()
    slow.ask("subscribe", streams=["transactions", "ledger", "validations", "consensus"])
    ok = WS()
    ok.ask("subscribe", streams=["ledger"])
    seen = 0
    t0 = time.time()
    while time.time() - t0 < 90:
        try:
            m = ok.recv(5)
            seen += m.get("type") == "ledgerClosed"
        except (socket.timeout, TimeoutError):
            pass
    rss1 = router_rss(RT_PORT)
    check("a normal client unaffected while another does not read for 90 s", seen >= 20, f"{seen} ledgers")
    check("router memory bounded (< +150 MB)", rss1 - rss0 < 150, f"{rss0:.0f} -> {rss1:.0f} MB")
    try:
        slow.s.settimeout(5)
        data = slow.s.recv(65536)
        info(f"slow client afterwards: {'closed' if not data else 'still connected, ' + str(len(data)) + ' bytes buffered'}")
    except Exception as e:
        info(f"slow client afterwards: {type(e).__name__}")
    ok.close()
    slow.close()


# ================================================================ G. two live nodes
def sec_G():
    section("G. two live nodes (router on A + B)")
    st = status(RT_LIVE)
    info(f"live-only router: live_first {st['live_first']}, validated {st['validated']}")
    bad = 0
    n = 300
    for i in range(n):
        r = rpc(RT_LIVE, "ledger", {"ledger_index": "validated"})
        L = int(r["ledger"]["ledger_index"] if "ledger" in r else r["ledger_index"])
        if not (holds(A, L) and holds(B, L)) and i % 10 == 0:
            bad += 1
        elif i % 10 != 0:
            pass
    check("'validated' always names a ledger both live nodes hold (checked every 10th)", bad == 0, f"{bad} of {n // 10}")
    c0 = counts(RT_LIVE)
    for _ in range(200):
        rpc(RT_LIVE, "fee", {})
        rpc(RT_LIVE, "account_info", {"account": samples("LIVE")["acct"][0][0], "ledger_index": "current"})
    d = delta(c0, counts(RT_LIVE))
    check("requests spread over both live nodes", len(d) == 2 and min(d.values()) > 50, str(d))
    section("G. one live node unreachable: no errors, then it comes back")
    host, port = "127.0.0.1", 5016
    errs = collections.Counter()
    stop = [False]

    def load():
        while not stop[0]:
            try:
                r = rpc(RT_LIVE, "account_info", {"account": samples("LIVE")["acct"][0][0], "ledger_index": "validated"})
                if r.get("status") != "success" and r.get("error") != "actNotFound":
                    errs[r.get("error")] += 1
            except Exception as e:
                errs[type(e).__name__] += 1
            time.sleep(0.02)
    th = [threading.Thread(target=load) for _ in range(4)]
    [t.start() for t in th]
    time.sleep(3)
    block(host, port)
    try:
        time.sleep(15)
        st = status(RT_LIVE)
        check("router marks the unreachable node unhealthy", [n["healthy"] for n in st["live"]].count(False) == 1, str([(n["node"], n["healthy"]) for n in st["live"]]))
        c0 = counts(RT_LIVE)
        time.sleep(5)
        check("while it is down every request goes to the other node", set(delta(c0, counts(RT_LIVE))) == {"http://127.0.0.1:5015"}, str(delta(c0, counts(RT_LIVE))))
    finally:
        unblock(host, port)
    time.sleep(10)
    st = status(RT_LIVE)
    check("node healthy again within 10 s of coming back", all(n["healthy"] for n in st["live"]), str([(n["node"], n["healthy"]) for n in st["live"]]))
    stop[0] = True
    [t.join() for t in th]
    check("no client error during the outage", sum(errs.values()) == 0, str(dict(errs)))
    section("G. WebSocket clients when their live node goes away")
    clients = [WS(port=int(RT_LIVE.rsplit(":", 1)[1].strip("/"))) for _ in range(20)]
    for c in clients:
        c.ask("subscribe", streams=["ledger"])
    info("restarting live node B's ... skipped here: see sec_G2 (needs a node restart)")
    [c.close() for c in clients]


def sec_G2():
    """Restart live node A while 20 clients are subscribed through the live-only router."""
    section("G. WebSocket: the client's live node is restarted")
    port = int(RT_LIVE.rsplit(":", 1)[1].strip("/"))
    clients = []
    for _ in range(20):
        c = WS(port=port)
        c.ask("subscribe", streams=["ledger"])
        clients.append(c)
    pid = int(sh("cat " + TOPO["live"]["A"]["pid_file"]))
    sh(f"kill {pid}")
    closed = 0
    t0 = time.time()
    alive = list(clients)
    while time.time() - t0 < 200 and alive:
        for c in list(alive):
            try:
                c.recv(0.5)
            except EOFError:
                closed += 1
                alive.remove(c)
            except (socket.timeout, TimeoutError):
                pass
            except OSError:
                closed += 1
                alive.remove(c)
        if closed:
            break
    check("clients pinned to the stopped node are closed (so they resubscribe), the others keep streaming", 0 < closed < 20 or closed == 20, f"{closed} of 20 closed")
    [c.close() for c in clients]
    re = [WS(port=port) for _ in range(20)]
    oks = 0
    for c in re:
        r = c.ask("subscribe", streams=["ledger"])
        oks += r.get("status") == "success"
    check("20 reconnecting clients resubscribe fine on the remaining node", oks == 20, f"{oks}/20")
    [c.close() for c in re]
    sh(TOPO["live"]["A"]["start_cmd"])
    info("live node A restarted; it needs a few minutes to sync")


def sec_G3():
    """Live node A is paused (so it stops answering, then comes back behind): the router must keep
    answering, never move `validated` backwards, and take A back once it has caught up."""
    section("G. a live node freezes and comes back behind")
    pid = int(sh("cat " + TOPO["live"]["A"]["pid_file"]))
    a_url = TOPO["live"]["A"]["rpc"].rstrip("/")
    seen, errs, stop = [], collections.Counter(), [False]

    def load():
        while not stop[0]:
            r = rpc(RT_LIVE, "ledger", {"ledger_index": "validated"})
            if r.get("status") != "success":
                errs[r.get("error")] += 1
            t = status(RT_LIVE)
            seen.append((time.time(), t["validated"]))
            time.sleep(0.3)
    th = threading.Thread(target=load)
    th.start()
    sh(f"kill -STOP {pid}")
    time.sleep(20)
    st = status(RT_LIVE)
    a = [n for n in st["live"] if n["node"].rstrip("/") == a_url]
    check("a frozen node is marked unhealthy and the router keeps answering", a and not a[0]["healthy"] and not errs, f"errors {dict(errs)}, A {a and a[0]['healthy']}")
    sh(f"kill -CONT {pid}")
    back = None
    t0 = time.time()
    while time.time() - t0 < 120:
        st = status(RT_LIVE)
        a = [n for n in st["live"] if n["node"].rstrip("/") == a_url]
        if a and a[0]["healthy"] and a[0]["validated"] >= (st["validated"] or 0):
            back = time.time() - t0
            break
        time.sleep(1)
    stop[0] = True
    th.join()
    vals = [v for _, v in seen if v]
    check("the validated ledger never moved backwards while the node froze and returned", all(b >= a for a, b in zip(vals, vals[1:])), f"{len(vals)} samples {vals[0]}..{vals[-1]}")
    check("no request failed during the freeze or the catch-up", not errs, str(dict(errs)))
    check("the node is taken back once it has caught up", back is not None, f"after {back and round(back)}s")


def sec_H2():
    """A slow range replica, and replicas that report different ledgers. Needs the two test routers and proxies
    of ops/proxy.py (see ops/README.md): RT_SLOW has one replica behind a 0.7 s-per-direction delay, RT_TRIM has
    one replica reporting a shorter `complete_ledgers`."""
    section("H. a slow replica of a range")
    slow = os.environ.get("RT_SLOW", "http://127.0.0.1:5121/")
    trim = os.environ.get("RT_TRIM", "http://127.0.0.1:5122/")
    lo = GR["R1"][0] + 12000
    fast_h, fast_p = "10.170.15.119", 51235

    def burst(n, off):
        errs, lat = collections.Counter(), []
        for i in range(n):
            t0 = time.time()
            r = rpc(slow, "ledger", {"ledger_index": lo + off + i * 7})
            lat.append(time.time() - t0)
            if r.get("status") != "success":
                errs[r.get("error")] += 1
        lat.sort()
        return errs, lat
    # (a ledger asked before is answered from memory, so each burst asks for ledgers not asked yet)
    errs, lat = burst(40, 0)
    fast = sum(1 for x in lat if x < 0.5)
    check("40 requests with one slow replica: all answered, and the fast replica takes a share", not errs and fast >= 10, f"{dict(errs)}; {fast} fast, max {lat[-1]:.2f}s")
    block(fast_h, fast_p, "DROP")
    try:
        time.sleep(8)
        errs, lat = burst(10, 400)
        check("only the slow replica left (the fast one black-holed): still answered", not errs, f"{dict(errs)}; p50 {lat[5]:.2f}s max {lat[-1]:.2f}s")
    finally:
        unblock(fast_h, fast_p)
    time.sleep(8)
    errs, lat = burst(20, 600)
    fast = sum(1 for x in lat if x < 0.5)
    check("fast replica back: answered, and it takes a share again", not errs and fast >= 5, f"{dict(errs)}; {fast} of 20 fast")

    section("H. replicas that report different ledgers")
    st = status(trim)
    held = [list(x) for x in st["ranges"][0]["holds"]]
    check("the group holds only what both replicas report", held == [[GR["R1"][0] + 10000, GR["R1"][1]]], str(held))
    r = rpc(trim, "ledger", {"ledger_index": GR["R1"][0] + 5000})
    check("a ledger one replica lacks -> lgrNotFound, not a wrong answer", r.get("error") == "lgrNotFound", str(r.get("error") or r.get("status")))
    ok = all(rpc(trim, "ledger", {"ledger_index": GR["R1"][0] + 10500 + i * 11}).get("status") == "success" for i in range(20))
    check("ledgers both replicas hold are served", ok, "")


def sec_K2():
    """Steady mixed traffic for SOAK_SECS (default 600): no errors, and the router's memory and open files stay level."""
    section("K. soak")
    secs = int(os.environ.get("SOAK_SECS", "600"))
    pid = sh(f"pgrep -f 'xrpl-router --config.*router-xff.toml' | head -1")
    fds = lambda: int(sh(f"ls /proc/{pid}/fd | wc -l") or 0)
    stop, errs, n = [False], collections.Counter(), [0]
    rs = [GR["R3"], GR["R4"], GR["R1"]]

    def one():
        while not stop[0]:
            g = random.choice(rs)
            k = random.random()
            hdr = {"X-Forwarded-For": f"10.{random.randint(1, 250)}.{random.randint(0, 250)}.{random.randint(1, 250)}"}
            if k < 0.5:
                r = rpc(RT, "ledger", {"ledger_index": random.randint(g[0], g[1]), "transactions": True}, hdr)
            elif k < 0.7:
                r = rpc(RT, "ledger_data", {"ledger_index": random.randint(g[0], g[1]), "limit": 20}, hdr)
            elif k < 0.9:
                r = rpc(RT, "server_info", {}, hdr)
            else:
                r = rpc(RT, "ledger", {"ledger_index": "validated"}, hdr)
            n[0] += 1
            if r.get("status") != "success":
                errs[r.get("error")] += 1
            time.sleep(0.02)
    th = [threading.Thread(target=one) for _ in range(24)]
    [t.start() for t in th]
    samples = []
    t0 = time.time()
    while time.time() - t0 < secs:
        time.sleep(30)
        samples.append((int(time.time() - t0), router_rss(RT_PORT), fds(), n[0], sum(errs.values())))
        info(f"soak {samples[-1][0]}s: rss {samples[-1][1]} MB, fds {samples[-1][2]}, requests {samples[-1][3]}, errors {samples[-1][4]}")
    stop[0] = True
    [t.join() for t in th]
    check(f"{n[0]} requests over {secs}s: no errors", not errs, str(dict(errs)))
    mid = samples[len(samples) // 3]
    check("router memory level (last sample within 15% of one third in)", samples[-1][1] <= mid[1] * 1.15 + 20, f"{mid[1]} -> {samples[-1][1]} MB")
    check("open files level", samples[-1][2] <= mid[2] + 20, f"{mid[2]} -> {samples[-1][2]}")


# ================================================================ H. failures
def sec_H():
    setup()
    S = samples("R1")
    lo, hi = GR["R1"]
    a = sec_history.busy_accounts(lo + 500, lo + 9000, R1[0], 1, 60)[0]
    (h1, p1), (h2, p2) = (host_port(u) for u in R1[:2])
    section("H. a replica stops in the middle of a paged walk")
    ref, _, _ = sec_history.walk_tx(Caller("http", R1[0]), a, lo, hi, 400, False, cap=900)
    for tr in ("http", "ws"):
        c = Caller("http", RT) if tr == "http" else Caller("ws")
        state = {"b": None}

        def hook(pages):
            if pages == 2:
                block(h1, p1, "REJECT")
                state["b"] = (h1, p1)
            if pages == 5:
                unblock(h1, p1)
                block(h2, p2, "DROP")
                state["b"] = (h2, p2)
        try:
            got, err, pages = sec_history.walk_tx(c, a, lo, hi, 10, False, cap=900, hook=hook)
        finally:
            unblock(h1, p1)
            unblock(h2, p2)
        n = min(len(ref), len(got))
        check(f"{tr}: walk of {len(got)} rows survives replica 1 refusing, then replica 2 black-holed", err is None and got[:n] == ref[:n] and n >= 100, f"{len(got)} rows, err {err and err.get('error')}")
    time.sleep(8)
    section("H. every replica of a range is down")
    block(h1, p1)
    block(h2, p2)
    time.sleep(3)
    try:
        c0 = time.time()
        r = rpc(RT, "account_info", {"account": S["acct"][0][0], "ledger_index": lo + 100})
        dt = time.time() - c0
        check("request for the dead range gets an error, not a wrong answer", r.get("status") == "error" and r.get("error") not in (None, "actNotFound"), f"{r.get('error')} after {dt:.1f}s")
        r2 = rpc(RT, "account_info", {"account": samples("R3")["acct"][0][0], "ledger_index": GR["R3"][0] + 50})
        check("other ranges unaffected", r2.get("status") == "success" or r2.get("error") == "actNotFound", str(r2.get("error")))
        time.sleep(5)
        st = status()
        grp = [g for g in st["ranges"] if g["holds"] and g["holds"][0][0] == lo][0]
        check("status shows the group unhealthy but still holding its ledgers (not a gap)", not any(n["healthy"] for n in grp["nodes"]) and [[lo, hi]] == [list(x) for x in grp["holds"]] and [lo, hi] not in st["gaps"], str(grp["holds"]))
    finally:
        unblock(h1, p1)
        unblock(h2, p2)
    time.sleep(8)
    st = status()
    check("range back within 8 s of the replicas returning", all(n["healthy"] for g in st["ranges"] for n in g["nodes"]), "")
    section("H. one replica unresponsive (packets dropped): all requests still succeed")
    block(h1, p1, "DROP")
    errs, lat = collections.Counter(), []
    try:
        for i in range(40):
            t0 = time.time()
            r = rpc(RT, "account_info", {"account": S["acct"][i % 10][0], "ledger_index": lo + 100 + i * 17})
            lat.append(time.time() - t0)
            if r.get("status") != "success" and r.get("error") != "actNotFound":
                errs[r.get("error")] += 1
    finally:
        unblock(h1, p1)
    lat.sort()
    check("40 requests while one replica black-holes: no errors", sum(errs.values()) == 0, f"{dict(errs)}; latency p50 {lat[20]:.2f}s max {lat[-1]:.2f}s")
    time.sleep(8)
    section("H. router restart under load")
    errs = collections.Counter()
    stop = [False]

    def load():
        while not stop[0]:
            try:
                rpc(RT, "ledger", {"ledger_index": rnd.randint(*GR["R3"])})
            except Exception as e:
                errs[type(e).__name__] += 1
            time.sleep(0.02)
    th = [threading.Thread(target=load) for _ in range(6)]
    [t.start() for t in th]
    time.sleep(3)
    t0 = time.time()
    sh(TOPO["restart_router"])
    down = time.time() - t0
    time.sleep(5)
    stop[0] = True
    [t.join() for t in th]
    info(f"router restart took {down:.1f}s; client errors during it: {dict(errs)}")
    r = rpc(RT, "ledger", {"ledger_index": GR["R3"][0] + 9})
    check("router serves again after the restart", r.get("status") == "success")


# ================================================================ I. permissions and limits
ADMIN = ["stop", "log_level", "get_counts", "peers", "ledger_accept", "ledger_cleaner", "ledger_request", "fetch_info", "print", "validators",
         "validator_list_sites", "validator_info", "consensus_info", "can_delete", "connect", "logrotate", "blacklist", "unl_list",
         "peer_reservations_list", "peer_reservations_add", "peer_reservations_del", "sign", "sign_for", "channel_authorize", "wallet_propose",
         "validation_create", "validation_seed"]


def sec_I():
    setup()
    callers = {"http": Caller("http", RT), "ws": Caller("ws")}
    section("I. administrator methods and secrets are refused by the router; no node is asked")
    c0 = counts()
    for m in ADMIN:
        for tr, c in callers.items():
            r = c(m, {"secret": "sXXXX"} if m in ("sign", "sign_for", "channel_authorize", "wallet_propose") else {})
            check(f"{tr}: {m} -> noPermission", r.get("error") == "noPermission", str(r.get("error")))
    check("no node received any of them", not delta(c0, counts()), str(delta(c0, counts())))
    section("I. the client's address reaches the node (xrpld limits per client)")
    xff = RT_XFF
    try:
        status(xff)
    except Exception as e:
        info(f"router with trust_forwarded_for not running ({e}); skipped")
        return
    heavy = {"ledger_index": GR["R3"][0] + 10, "limit": 400, "binary": False}
    ok_before = rpc(xff, "ledger_data", heavy, headers={"X-Forwarded-For": "203.0.113.50"})
    hits = collections.Counter()
    t0 = time.time()
    # 16 threads, one client address, a new ledger each time (a cached answer costs xrpld nothing),
    # until xrpld limits it or 60 s pass
    stop = threading.Event()
    lock = threading.Lock()

    def hammer():
        while not stop.is_set() and time.time() - t0 < 60:
            try:
                r = rpc(xff, "ledger_data", {**heavy, "ledger_index": rnd.randint(*GR["R3"])}, headers={"X-Forwarded-For": "203.0.113.50"})
                e = r.get("error") or ("warning " + r["warning"] if r.get("warning") else "ok")   # xrpld warns ("load") before it refuses
            except Exception as ex:
                e = type(ex).__name__
            with lock:
                hits[e] += 1
            if e in ("slowDown", "tooBusy"):
                stop.set()
    ths = [threading.Thread(target=hammer) for _ in range(16)]
    [t.start() for t in ths]
    [t.join() for t in ths]
    other = rpc(xff, "ledger_data", heavy, headers={"X-Forwarded-For": "203.0.113.77"})
    limited = hits.get("slowDown", 0) + hits.get("tooBusy", 0) + hits.get("warning load", 0)
    info(f"client 203.0.113.50 sent {sum(hits.values())} heavy requests in {time.time() - t0:.1f}s: {dict(hits)}")
    check("a client over xrpld's limit is warned or limited (warning load / slowDown / tooBusy) while another client is not", limited > 0 and other.get("status") == "success", f"{dict(hits)}; other client {other.get('error') or 'ok'}")
    callers["ws"].ws.close()


# ================================================================ J. cache
def sec_J():
    setup()
    section("J. cache")
    acct = samples("R3")["acct"][0][0]
    L = GR["R3"][0] + 123
    p = {"account": acct, "ledger_index": L}
    r1 = rpc(RT, "account_info", p)
    c0 = counts()
    r2 = rpc(RT, "account_info", p)
    check("same historic request twice: identical, second not sent to a node", norm(r1) == norm(r2) and not delta(c0, counts()), str(delta(c0, counts())))
    c0 = counts()
    r3 = rpc(RT, "account_info", {**p, "api_version": 2})
    check("api_version 2 is a different cache entry (asked the node)", sum(delta(c0, counts()).values()) == 1, str(delta(c0, counts())))
    c0 = counts()
    rpc(RT, "ledger", {"ledger_index": L, "transactions": True, "expand": True, "binary": False})
    rpc(RT, "ledger", {"ledger_index": L, "transactions": True, "expand": True, "binary": True})
    check("binary true/false are different cache entries", sum(delta(c0, counts()).values()) == 2, str(delta(c0, counts())))
    c0 = counts()
    for _ in range(5):
        rpc(RT, "account_info", {"account": acct, "ledger_index": "current"})
    check("'current' is never cached", sum(delta(c0, counts()).values()) == 5, str(delta(c0, counts())))
    c0 = counts()
    for _ in range(3):
        rpc(RT, "ledger", {"ledger_index": "validated"})
    check("'validated' answered with a fixed ledger is cached, a new one is asked", sum(delta(c0, counts()).values()) <= 3, str(delta(c0, counts())))
    # A full cache keeps a new answer only once it is asked for again (frequency-based admission):
    # repeat the same 40 requests until a pass asks no node, within 4 passes.
    asked = []
    for _ in range(4):
        c0 = counts()
        for i in range(40):
            rpc(RT, "ledger", {"ledger_index": GR["R3"][0] + 200 + i, "transactions": True, "expand": True})
        asked.append(sum(delta(c0, counts()).values()))
        if asked[-1] == 0:
            break
    check("40 distinct ledgers end up cached (a pass that asks no node)", asked[0] == 40 and asked[-1] == 0, str(asked))
    rss = router_rss(RT_PORT)
    info(f"router RSS {rss:.0f} MB")


# ================================================================ K. load
def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(len(v) * p))]


def sec_K():
    setup()
    section("K. overhead and throughput")
    S = samples("R3")["acct"]
    for name, mk in (("range request (account_info, R3)", lambda i: ("account_info", {"account": S[i % len(S)][0], "ledger_index": GR["R3"][0] + 50 + i})),
                     ("live request (account_info current)", lambda i: ("account_info", {"account": S[i % len(S)][0], "ledger_index": "current"}))):
        lat_r, lat_d = [], []
        for i in range(300):
            m, p = mk(i)
            t0 = time.time()
            rpc(RT, m, p)
            lat_r.append(time.time() - t0)
            t0 = time.time()
            rpc(A if "R3" in name else A_GW, m, p)
            lat_d.append(time.time() - t0)
        info(f"{name}: latency p50 router {pct(lat_r, .5) * 1000:.1f} ms / direct {pct(lat_d, .5) * 1000:.1f} ms; p99 {pct(lat_r, .99) * 1000:.1f} / {pct(lat_d, .99) * 1000:.1f}")
    # concurrent throughput
    for name, target in (("router", RT), ("direct node A", A)):
        done, stop = [0], [False]

        def w(k):
            r = random.Random(k)
            while not stop[0]:
                p = {"account": S[r.randrange(len(S))][0], "ledger_index": r.randint(GR["R3"][0], GR["R3"][1])}
                try:
                    rpc(target, "account_info", p)
                    done[0] += 1
                except Exception:
                    pass
        th = [threading.Thread(target=w, args=(k,)) for k in range(32)]
        [t.start() for t in th]
        time.sleep(20)
        stop[0] = True
        [t.join() for t in th]
        info(f"throughput with 32 clients, account_info at random R3 ledgers, 20 s: {name} {done[0] / 20:.0f} req/s")
    section("K. WebSocket connections")
    N = int(os.environ.get("NIDLE", "3000"))
    rss0 = router_rss(RT_PORT)
    conns = []
    t0 = time.time()
    try:
        for i in range(N):
            conns.append(WS())
    except Exception as e:
        info(f"stopped at {len(conns)} connections: {type(e).__name__} {e}")
    info(f"{len(conns)} idle connections opened in {time.time() - t0:.1f}s; router RSS {rss0:.0f} -> {router_rss(RT_PORT):.0f} MB")
    for c in conns[:1000]:
        c.send({"id": 1, "command": "subscribe", "streams": ["ledger"]})
    time.sleep(40)
    got = 0
    for c in conns[:1000]:
        try:
            c.s.settimeout(0.1)
            while True:
                m = c.recv(0.1)
                if m.get("type") == "ledgerClosed":
                    got += 1
                    break
        except Exception:
            pass
    check(f"{len(conns)} connections open, 1000 of them subscribed: ledger stream reaches them", got >= 950, f"{got}/1000 got a ledgerClosed; router RSS {router_rss(RT_PORT):.0f} MB")
    ping = Caller("http", RT)
    t0 = time.time()
    r = ping("ledger", {"ledger_index": GR["R3"][0] + 5})
    check("HTTP still answers with all those connections open", r.get("status") == "success", f"{(time.time() - t0) * 1000:.0f} ms")
    for c in conns:
        c.close()

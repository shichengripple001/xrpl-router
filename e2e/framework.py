#!/usr/bin/env python3
"""Shared by every end-to-end test (see TESTPLAN.md): the deployment under test, HTTP and WebSocket
clients, pass/fail bookkeeping, the reference node for each group, and sampling of real ledgers."""
import random
import base64, collections, hashlib, json, os, random, re, socket, struct, subprocess, sys, threading, time, urllib.error, urllib.request, zlib

# The nodes and routers under test are described in topology.json (see topology.example.json); it is
# not in git, because it holds the addresses of one particular deployment.
HERE = os.path.dirname(os.path.abspath(__file__))
TOPO = json.load(open(os.environ.get("E2E_TOPOLOGY", os.path.join(HERE, "topology.json"))))
RT = os.environ.get("RT", TOPO["routers"]["main"])               # router: one live node + every range group, forwards client addresses
RT_PORT = int(RT.rsplit(":", 1)[1].strip("/"))
RT_LIVE = os.environ.get("RT_LIVE", TOPO["routers"]["live_only"])  # router: both live nodes, no ranges
RT_XFF = os.environ.get("RT_XFF", TOPO["routers"]["main"])
# Live nodes. The reference ("oracle") is the ordinary port: an admin port skips limit clamping.
A, B = TOPO["live"]["A"]["rpc"], TOPO["live"]["B"]["rpc"]
A_ADM, B_ADM = TOPO["live"]["A"]["admin"], TOPO["live"]["B"]["admin"]
A_GW, B_GW = A, B
A_WS, B_WS = tuple(TOPO["live"]["A"]["ws"]), tuple(TOPO["live"]["B"]["ws"])
# Range groups: R1 has two replicas; R3 and R4 are adjacent to each other and to the live window.
R1, R2, R3, R4 = (TOPO["ranges"][g]["nodes"] for g in ("R1", "R2", "R3", "R4"))
if os.environ.get("R1_NODES"):          # compare range 1 with chosen replicas only (a like-for-like reference in version tests)
    R1 = os.environ["R1_NODES"].split(",")
GR = {g: tuple(TOPO["ranges"][g]["ledgers"]) for g in ("R1", "R2", "R3", "R4")}
GR["LIVE"] = (0, 0)
# Optional extra accounts / books / AMMs known to exist in range 1.
SAMPLES = json.load(open(TOPO["extra_samples"])) if TOPO.get("extra_samples") and os.path.exists(TOPO["extra_samples"]) else {}
RES = []
SEC = ["-"]
rnd = random.Random(int(os.environ.get("SEED", "7")))


def section(name):
    SEC[0] = name
    print(f"\n=== {name}", flush=True)


def check(name, ok, detail=""):
    ok = bool(ok)
    RES.append((SEC[0], name, ok))
    print(("PASS " if ok else "FAIL ") + name + (f"  [{detail}]" if detail else ""), flush=True)
    return ok


def info(msg):
    print("INFO " + msg, flush=True)


# ---------------------------------------------------------------- transports
def fakeip():
    """xrpld charges load per forwarded client address: every test request gets its own, so the shared 127.0.0.1 is never throttled."""
    return "10.%d.%d.%d" % (random.randrange(1, 255), random.randrange(0, 256), random.randrange(1, 255))


def post(url, body, timeout=120, headers=None, raw=False):
    for attempt in range(6):
        try:
            headers = headers if headers and "X-Forwarded-For" in headers else {**(headers or {}), "X-Forwarded-For": fakeip()}
            data = body if isinstance(body, bytes) else json.dumps(body).encode()
            req = urllib.request.Request(url, data, {"Content-Type": "application/json", **(headers or {})})
            resp = urllib.request.urlopen(req, timeout=timeout)
            b = resp.read()
            return (resp.status, b) if raw else json.loads(b)
        except urllib.error.HTTPError as e:
            if raw:
                return e.code, e.read()
            if e.code in (429, 503) and attempt < 5:
                time.sleep(1 + attempt)
                continue
            raise


def rpc(url, m, p, headers=None):
    r = post(url, {"method": m, "params": [p]}, headers=headers)
    return r["result"] if "result" in r else r


def pick(urls):
    return rnd.choice(urls)


class WS:
    def __init__(self, host="127.0.0.1", port=RT_PORT, xff=None, timeout=30):
        self.s = socket.create_connection((host, port), timeout=timeout)
        k = base64.b64encode(os.urandom(16)).decode()
        hdr = f"X-Forwarded-For: {xff or fakeip()}\r\n"
        self.s.send(f"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {k}\r\nSec-WebSocket-Version: 13\r\n{hdr}\r\n".encode())
        r = b""
        while b"\r\n\r\n" not in r:
            c = self.s.recv(1)
            if not c:
                raise EOFError("closed in handshake")
            r += c
        assert b" 101 " in r.split(b"\r\n")[0], r
        self.n = 0
        self.pending = []

    def send(self, obj):
        d = json.dumps(obj).encode()
        h = bytearray([0x81])
        n = len(d)
        m = os.urandom(4)
        if n < 126:
            h.append(0x80 | n)
        elif n < 65536:
            h.append(0x80 | 126)
            h += struct.pack(">H", n)
        else:
            h.append(0x80 | 127)
            h += struct.pack(">Q", n)
        self.s.sendall(bytes(h) + m + bytes(b ^ m[i % 4] for i, b in enumerate(d)))

    def _n(self, n):
        b = b""
        while len(b) < n:
            c = self.s.recv(n - len(b))
            if not c:
                raise EOFError("closed")
            b += c
        return b

    def recv(self, timeout=30):
        self.s.settimeout(timeout)
        buf = b""                      # a message may come in several frames (xrpld fragments large ones)
        while True:
            h = self._n(2)
            fin = h[0] & 0x80
            op = h[0] & 15
            n = h[1] & 127
            if n == 126:
                n = struct.unpack(">H", self._n(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._n(8))[0]
            d = self._n(n)
            if op == 8:
                raise EOFError("closed by peer")
            if op in (1, 0):
                buf += d
                if fin:
                    return json.loads(buf)

    def ask(self, cmd, timeout=60, **kw):
        self.n += 1
        i = self.n
        self.send({"id": i, "command": cmd, **kw})
        while True:
            m = self.recv(timeout)
            if m.get("id") == i:
                return m
            self.pending.append(m)

    def close(self):
        try:
            self.s.close()
        except Exception:
            pass


def ws_result(m):
    """Flatten a WebSocket reply to the same shape as the HTTP `result`."""
    if m.get("status") == "success":
        r = dict(m["result"])
        r["status"] = "success"
        return r
    return {"status": "error", **{k: m[k] for k in ("error", "error_code", "error_message") if k in m}}


class Caller:
    """Uniform call(method, params) -> flat result, over HTTP or one WebSocket."""

    def __init__(self, kind, url=None, ws_host=None, ws_port=None, xff=None):
        self.kind = kind
        if kind == "http":
            self.url = url
        else:
            self.ws = WS(ws_host or "127.0.0.1", ws_port or RT_PORT, xff=xff)
        self.name = kind

    def fresh(self):
        """A new WebSocket client (new address): xrpld limits load per client, so each long walk
        gets its own, as separate real clients would."""
        if self.kind == "ws":
            try:
                self.ws.s.close()
            except Exception:
                pass
            self.ws = WS("127.0.0.1", RT_PORT)

    def __call__(self, m, p):
        if self.kind == "http":
            return rpc(self.url, m, p)
        return ws_result(self.ws.ask(m, **p))


def DROPKEYS(r):
    return {k: v for k, v in r.items() if k not in ("warnings", "request", "id", "type", "status", "warning")}


def norm(r):
    if r.get("status") == "error" or "error" in r:
        return {"error": r.get("error")}
    return DROPKEYS(r)


def status(rt=RT):
    return json.load(urllib.request.urlopen(rt + "status", timeout=30))


def counts(rt=RT):
    st = status(rt)
    d = {n["node"]: n["requests"] for n in st["live"]}
    for g in st["ranges"]:
        for n in g["nodes"]:
            d[n["node"]] = n["requests"]
    return d


def delta(before, after):
    return {k: after[k] - before.get(k, 0) for k in after if after[k] != before.get(k, 0)}


def holds(url, L):
    i = rpc(url, "server_info", {})["info"]["complete_ledgers"]
    for part in i.split(","):
        if "-" in part:
            a, b = part.split("-")
            if int(a) <= L <= int(b):
                return True
        elif part.isdigit() and int(part) == L:
            return True
    return False


def oracle(g, L=None):
    if g == "R1":
        return pick(R1)
    if g == "R2":
        return R2[0]
    if g in ("R3", "R4"):
        return A
    if L is not None and holds(A, L):
        return A
    return B


def group_of(L):
    for g in ("R1", "R2", "R3", "R4", "LIVE"):
        lo, hi = GR[g]
        if lo <= L <= hi:
            return g
    return None


def setup():
    st = status()
    GR["LIVE"] = (st["live_first"], st["validated"] - 6)
    info(f"router: live from {st['live_first']}, validated {st['validated']}, gaps {st['gaps']}")
    return st


# ---------------------------------------------------------------- sampling from the real ledgers
def cur(a):
    return {"currency": a["currency"], "issuer": a["issuer"]} if isinstance(a, dict) else {"currency": "XRP"}


def scan(url, ledgers):
    S = collections.defaultdict(list)
    for led in ledgers:
        r = rpc(url, "ledger", {"ledger_index": led, "transactions": True, "expand": True})
        if "ledger" not in r:
            continue
        for t in r["ledger"]["transactions"]:
            meta = t.get("metaData") or {}
            if meta.get("TransactionResult") != "tesSUCCESS":
                continue
            S["tx"].append((t["hash"], led, meta.get("TransactionIndex")))
            for k in ("Account", "Destination"):
                if t.get(k):
                    S["acct"].append((t[k], led))
            if isinstance(t.get("Amount"), dict) and t["Amount"].get("issuer"):   # not an MPT amount
                S["issuer"].append((t["Amount"]["issuer"], led))
            tt = t["TransactionType"]
            if tt == "OfferCreate" and all(not isinstance(t[k], dict) or "issuer" in t[k] for k in ("TakerPays", "TakerGets")):
                S["book"].append((cur(t["TakerPays"]), cur(t["TakerGets"]), led))
            if tt.startswith("AMM") and t.get("Asset") and t.get("Asset2"):
                S["amm"].append((t["Asset"], t["Asset2"], led))
            if tt == "Payment" and t.get("Destination"):
                S["pay"].append((t["Account"], t["Destination"], led))
            for n in meta.get("AffectedNodes", []):
                for kind in ("CreatedNode", "ModifiedNode"):
                    if kind in n:
                        nd = n[kind]
                        typ = nd["LedgerEntryType"]
                        if kind == "CreatedNode":
                            S["created"].append((typ, nd["LedgerIndex"], led))
                            if typ == "NFTokenOffer":
                                S["nftoffer"].append((nd["LedgerIndex"], nd["NewFields"].get("NFTokenID"), led))
                        if typ == "NFTokenPage":
                            f = nd.get("NewFields") or nd.get("FinalFields") or {}
                            for tok in f.get("NFTokens", []):
                                S["nft"].append((tok["NFToken"]["NFTokenID"], led))
    for k in S:
        seen, out = set(), []
        for x in S[k]:
            key = json.dumps(x, sort_keys=True)
            if key not in seen:
                seen.add(key)
                out.append(x)
        S[k] = out
    return S


_samples = {}


def samples(g):
    if g in _samples:
        return _samples[g]
    lo, hi = GR[g]
    r = random.Random(zlib.crc32(g.encode()) + int(os.environ.get("SEED", "7")))   # the same ledgers every run (str hashes differ per process)
    leds = [lo + 3, hi - 3] + r.sample(range(lo + 5, hi - 5), 14)
    if g == "R1":
        S = scan(R1[0], leds)
        for a, L in SAMPLES.get("account", []):
            S["acct"].append((a, L))
        for p, gt, L in SAMPLES.get("book", []):
            S["book"].append((p, gt, L))
        for x1, x2, L in SAMPLES.get("amm", []):
            S["amm"].append((x1, x2, L))
    else:
        S = scan(oracle(g, hi), leds)
    _samples[g] = S
    info(f"samples {g}: " + ", ".join(f"{k}={len(v)}" for k, v in sorted(S.items())))
    return S


def L_after(g, at):
    lo, hi = GR[g]
    return rnd.randint(min(max(at, lo), hi), hi)

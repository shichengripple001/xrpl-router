#!/usr/bin/env python3
"""The xrpld behaviour the router depends on, checked against one real node with a few real queries.

Run it against every new xrpld version before that version serves behind the router.

usage: contract.py NODE_URL [--throttle]

NODE_URL is the node's ordinary (non-admin) HTTP port, the one the router uses; the machine running
this must be listed under that port's `secure_gateway`, as the router is. `--throttle` also drives one
forwarded client address over xrpld's load limit (about a minute of heavy requests).

Everything is found on the node itself (its ledgers, a busy account), so it works on a live node and
on a range node. Exit status 0 when every check passes.
"""
import concurrent.futures
import json
import random
import sys
import time
import urllib.error
import urllib.request

URL = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("-") else sys.exit(__doc__)
THROTTLE = "--throttle" in sys.argv
FAILED = []


def fake_ip():
    """A forwarded client address of its own for each request, so the checks never share a load budget."""
    return "10.%d.%d.%d" % (random.randrange(1, 255), random.randrange(256), random.randrange(1, 255))


def post(body, ip=None):
    """-> (http status, parsed JSON or None, raw body)"""
    data = body if isinstance(body, bytes) else json.dumps(body).encode()
    req = urllib.request.Request(URL, data, {"Content-Type": "application/json", "X-Forwarded-For": ip or fake_ip()})
    try:
        r = urllib.request.urlopen(req, timeout=60)
        status, raw = r.status, r.read()
    except urllib.error.HTTPError as e:
        status, raw = e.code, e.read()
    try:
        return status, json.loads(raw), raw
    except ValueError:
        return status, None, raw


def call(method, params, ip=None):
    status, js, raw = post({"method": method, "params": [params]}, ip)
    return (js or {}).get("result", {"_http": status, "_raw": raw[:80].decode("latin1")})


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"   [{detail}]" if detail else ""), flush=True)
    if not ok:
        FAILED.append(name)


def tx_index(row):
    """The transaction's index in its ledger, the way the router reads it from each row format."""
    meta = row.get("meta", row.get("meta_blob"))
    if isinstance(meta, dict):
        return meta.get("TransactionIndex")
    if isinstance(meta, str) and meta[:4].upper() == "201C":
        return int(meta[4:12], 16)
    return None


def row_ledger(row):
    return row.get("ledger_index") or row.get("tx", {}).get("ledger_index") or row.get("tx_json", {}).get("ledger_index")


# ------------------------------------------------------------------ what the node holds
info = call("server_info", {}).get("info", {})
complete = info.get("complete_ledgers", "")
print(f"node {URL}: xrpld {info.get('build_version')}, complete_ledgers {complete}, state {info.get('server_state')}")
spans = []
for part in str(complete).split(","):
    a, _, b = part.strip().partition("-")
    if a.isdigit():
        spans.append((int(a), int(b or a)))
check("server_info: complete_ledgers is a list of ledger ranges", bool(spans), str(complete)[:60])
vseq = info.get("validated_ledger", {}).get("seq")
check("server_info: validated_ledger.seq is a number, or absent on a node that only holds history",
      vseq is None or isinstance(vseq, int), str(vseq))
if not spans:
    sys.exit(1)
lo, hi = spans[-1]
hi = min(hi, vseq or hi)
lo = max(lo, hi - 3000)

# a busy account in those ledgers
counts = {}
for led in range(hi - 40, hi - 5, 5):
    for t in call("ledger", {"ledger_index": led, "transactions": True, "expand": True}).get("ledger", {}).get("transactions", []):
        counts[t["Account"]] = counts.get(t["Account"], 0) + 1
acct = max(counts, key=counts.get) if counts else None
check("a ledger with expanded transactions can be read", acct is not None)
if not acct:
    sys.exit(1)
base = {"account": acct, "ledger_index_min": lo, "ledger_index_max": hi, "forward": True}
total = len(call("account_tx", {**base, "limit": 400}).get("transactions", []))
print(f"account {acct}: at least {total} transactions in ledgers {lo}-{hi}")

# ------------------------------------------------------------------ account_tx: limits
r = call("account_tx", {**base, "limit": 2})
check("account_tx: a limit under 10 is raised to 10 for an ordinary client",
      r.get("limit") == 10 and (len(r["transactions"]) == 10 or total < 10), f"limit {r.get('limit')}, {len(r.get('transactions', []))} rows")
r = call("account_tx", {**base, "limit": 300})
check("account_tx: one page holds at most 200 rows for an ordinary client (and gives a marker when cut)",
      len(r["transactions"]) <= 200 and (total < 200 or (len(r["transactions"]) == 200 and r.get("marker"))),
      f"{len(r['transactions'])} rows, marker {r.get('marker')}")
r = call("account_tx", {**base, "limit": 0})
check("account_tx: limit 0 is refused or defaulted, not an empty success with a marker",
      "error" in r or len(r.get("transactions", [])) > 0, str(r.get("error") or len(r.get("transactions", []))))

# ------------------------------------------------------------------ account_tx: the marker
p1 = call("account_tx", {**base, "limit": 10})
m = p1.get("marker")
check("account_tx: marker is {ledger, seq}, two numbers",
      isinstance(m, dict) and isinstance(m.get("ledger"), int) and isinstance(m.get("seq"), int), str(m))
if isinstance(m, dict):
    whole = call("account_tx", {**base, "limit": 20})["transactions"]
    nxt = whole[10]
    check("account_tx: the marker is the first row NOT returned (its ledger and transaction index)",
          (m["ledger"], m["seq"]) == (row_ledger(nxt), tx_index(nxt)), f"marker {m}, next row {row_ledger(nxt)}/{tx_index(nxt)}")
    p2 = call("account_tx", {**base, "limit": 10, "marker": m})
    first = p2["transactions"][0]
    check("account_tx: resuming from a marker starts WITH the marker's row (nothing skipped or repeated)",
          (row_ledger(first), tx_index(first)) == (m["ledger"], m["seq"])
          and [t["tx"]["hash"] for t in p1["transactions"] + p2["transactions"]] == [t["tx"]["hash"] for t in whole],
          f"page 2 starts at {row_ledger(first)}/{tx_index(first)}")
    r = call("account_tx", {**base, "limit": 10, "marker": {"ledger": m["ledger"], "seq": m["seq"] + 50000}})
    check("account_tx: a marker that names no real row gives an empty page with no marker (so the router never invents one)",
          r.get("transactions") == [] and not r.get("marker"), f"{len(r.get('transactions', []))} rows, marker {r.get('marker')}")
    back = call("account_tx", {**base, "forward": False, "limit": 10})
    mb = back.get("marker")
    whole_b = call("account_tx", {**base, "forward": False, "limit": 20})["transactions"]
    check("account_tx: the same marker rule newest-first",
          isinstance(mb, dict) and (mb["ledger"], mb["seq"]) == (row_ledger(whole_b[10]), tx_index(whole_b[10])), str(mb))

# ------------------------------------------------------------------ account_tx: row formats the router reads
ref = [(row_ledger(t), tx_index(t)) for t in call("account_tx", {**base, "limit": 10})["transactions"]]
for api, binary, field in ((1, False, "meta"), (2, False, "meta"), (1, True, "meta"), (2, True, "meta_blob")):
    rows = call("account_tx", {**base, "limit": 10, "api_version": api, "binary": binary}).get("transactions", [])
    got = [(row_ledger(t), tx_index(t)) for t in rows]
    check(f"account_tx api v{api} binary={binary}: every row gives its ledger and its transaction index (in `{field}`)",
          got == ref and all(field in t for t in rows), f"{got[:2]} vs {ref[:2]}; fields {sorted(rows[0]) if rows else None}")

# ------------------------------------------------------------------ answers the router decides on
r = call("account_info", {"account": acct, "ledger_index": hi})
check("a historic answer carries status success, validated true and its ledger_index",
      r.get("status") == "success" and r.get("validated") is True and r.get("ledger_index") == hi, str({k: r.get(k) for k in ("status", "validated", "ledger_index")}))
r = call("account_info", {"account": acct, "ledger_index": max(1, spans[0][0] - 1)}) if spans[0][0] > 1 else {"error": "lgrNotFound"}
check("a ledger the node does not hold -> lgrNotFound", r.get("error") == "lgrNotFound", str(r.get("error")))
r = call("ledger", {"ledger_hash": "AB" * 32})
check("an unknown ledger hash -> lgrNotFound", r.get("error") == "lgrNotFound", str(r.get("error")))
r = call("tx", {"transaction": "CD" * 32})
check("an unknown transaction -> txnNotFound", r.get("error") == "txnNotFound", str(r.get("error")))
h = p1["transactions"][0]["tx"]["hash"]
r = call("tx", {"transaction": h})
check("tx by hash: validated true and a ctid", r.get("validated") is True and isinstance(r.get("ctid"), str), str(r.get("ctid")))
if isinstance(r.get("ctid"), str):
    c = int(r["ctid"], 16)
    check("ctid holds the ledger sequence where the router reads it (bits 32..59)",
          c >> 60 == 0xC and (c >> 32) & 0x0FFFFFFF == r.get("ledger_index"), r["ctid"])
    r2 = call("tx", {"ctid": r["ctid"]})
    check("tx by ctid finds the same transaction", r2.get("hash") == h, str(r2.get("error")))

# ------------------------------------------------------------------ HTTP-level behaviour
status, js, raw = post({"method": "peers", "params": [{}]})
check("an administrator method on the ordinary port -> bare HTTP 403 (the router turns it into noPermission)",
      status == 403 and js is None, f"{status} {raw[:40]!r}")
status, js, raw = post({"method": "no_such_method", "params": [{}]})
check("an unknown method -> HTTP 200 with error unknownCmd", status == 200 and js and js["result"].get("error") == "unknownCmd", f"{status}")
status, js, raw = post(b"this is not json")
check("a body that is not JSON -> HTTP 400 (the router passes such bodies through)", status == 400, f"{status} {raw[:40]!r}")
status, js, raw = post(b"[]")
check("a JSON array (batch) -> HTTP 400: xrpld has no batch requests", status == 400, f"{status} {raw[:40]!r}")

# ------------------------------------------------------------------ load is charged to the forwarded client address
if THROTTLE:
    import multiprocessing as mp
    heavy_ip = "203.0.113.50"
    t0 = time.time()

    def hammer_proc(stop, out):
        """One process, 16 threads: a single Python process cannot send fast enough to pass the limit."""
        seen = {}

        def one(_):
            while not stop.is_set() and time.time() - t0 < 90:
                status, js, raw = post({"method": "ledger_data", "params": [{"ledger_index": random.randint(lo, hi), "limit": 256}]}, heavy_ip)
                k = "503 overloaded" if status == 503 and b"overloaded" in raw else "warning" if js and js.get("result", {}).get("warning") == "load" else str(status)
                seen[k] = seen.get(k, 0) + 1
                if k == "503 overloaded":
                    stop.set()
        with concurrent.futures.ThreadPoolExecutor(16) as ex:
            list(ex.map(one, range(16)))
        out.put(seen)
    stop, out = mp.Event(), mp.Queue()
    procs = [mp.Process(target=hammer_proc, args=(stop, out)) for _ in range(8)]
    [p.start() for p in procs]
    seen = {}
    for _ in procs:
        for k, v in out.get().items():
            seen[k] = seen.get(k, 0) + v
    [p.join() for p in procs]
    check("a forwarded client over the load limit gets a bare HTTP 503 'Server is overloaded' (the router turns it into slowDown)",
          seen.get("503 overloaded", 0) > 0, f"{seen} in {time.time() - t0:.0f}s")
    other = call("ledger_data", {"ledger_index": hi, "limit": 5})
    check("another forwarded address is served at the same time: load is charged per X-Forwarded-For address",
          other.get("status") == "success", str(other.get("error") or other.get("_http")))
else:
    print("SKIP load limit per forwarded address (run with --throttle)")

print(f"\n{'CONTRACT HOLDS' if not FAILED else 'CONTRACT BROKEN'}: {len(FAILED)} failed")
for f in FAILED:
    print("FAILED " + f)
sys.exit(1 if FAILED else 0)

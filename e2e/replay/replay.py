#!/usr/bin/env python3
"""Replay recorded requests (pull_logs.py output) against the router, and compare with a reference node.

usage: replay.py REQUESTS.jsonl ROUTER_URL REFERENCE_URL [--scale=0.25] [--max=60000] [--threads=64] [--repeat=1] [--compare=yes|no]
  Requests are sent in recorded order, at SCALE times the recorded rate, each with a random X-Forwarded-For
  (the router and nodes must trust the sender). Never replayed: submit, subscribe, and the administrator methods.
  A request that names a ledger by number or hash is also sent to the reference node and the answers compared;
  the others (newest ledger) change with time, so only the outcome (success or the error name) is compared.
  Ledgers the reference lacks (not held by either side) are counted separately, not as differences.
"""
import collections, concurrent.futures, json, random, sys, threading, time, urllib.request

SKIP = {"submit", "submit_multisigned", "subscribe", "unsubscribe", "stop", "peers", "sign", "sign_for", "wallet_propose",
        "log_level", "get_counts", "ledger_accept", "ledger_cleaner", "ledger_request", "connect", "validation_create",
        "channel_authorize", "feature", "can_delete", "logrotate", "fetch_info", "print", "validators", "consensus_info"}
args = [a for a in sys.argv[1:] if not a.startswith("--")]
opt = {a.split("=")[0]: a.split("=")[1] for a in sys.argv[1:] if a.startswith("--") and "=" in a}
path, router, ref = args[0], args[1].rstrip("/") + "/", args[2].rstrip("/") + "/"
scale, limit, threads = float(opt.get("--scale", 0.25)), int(opt.get("--max", 60000)), int(opt.get("--threads", 64))
repeat, compare = int(opt.get("--repeat", 1)), opt.get("--compare", "yes") == "yes"
# Clio-only methods: the router needs the NFT service for them, so a plain xrpld reference cannot answer them.
NFT_SERVICE = {"nft_info", "nfts_by_issuer", "nft_history"}
VOLATILE = {"validated", "warnings", "warning", "load_factor", "time"}


def send(url, method, params, ip):
    body = json.dumps({"method": method, "params": [params or {}]}).encode()
    req = urllib.request.Request(url, body, {"Content-Type": "application/json", "X-Forwarded-For": ip})
    t0 = time.time()
    try:
        raw = urllib.request.urlopen(req, timeout=30).read()
        r = json.loads(raw).get("result", {})
    except urllib.error.HTTPError as e:
        r = {"status": "error", "error": f"http{e.code}"}
    except Exception as e:
        r = {"status": "error", "error": type(e).__name__}
    return r, time.time() - t0


def names_ledger(params):
    p = params or {}
    li = p.get("ledger_index", p.get("ledger"))
    return "ledger_hash" in p or (isinstance(li, int)) or (isinstance(li, str) and li.isdigit())


def strip(x):
    if isinstance(x, dict):
        return {k: strip(v) for k, v in x.items() if k not in VOLATILE}
    if isinstance(x, list):
        return [strip(v) for v in x]
    return x


reqs = [json.loads(l) for l in open(path)]
reqs = sorted((r for r in reqs if r["method"] and r["method"] not in SKIP), key=lambda r: r["ts"])
if len(reqs) > limit:
    reqs = sorted(random.Random(1).sample(reqs, limit), key=lambda r: r["ts"])
span = reqs[-1]["ts"] - reqs[0]["ts"] + 1
reqs = [dict(r, ts=r["ts"] + i * span) for i in range(repeat) for r in reqs]   # --repeat: play the sample again, to run longer
t_start, ts0 = time.time(), reqs[0]["ts"]
out = collections.defaultdict(collections.Counter)
lat, diffs, lock = [], [], threading.Lock()
samples = collections.defaultdict(list)
per_method = collections.defaultdict(list)


def one(r):
    delay = (r["ts"] - ts0) / 1e9 / scale - (time.time() - t_start)
    if delay > 0:
        time.sleep(delay)
    ip = f"10.{random.randint(1,250)}.{random.randint(0,250)}.{random.randint(1,250)}"
    a, dt = send(router, r["method"], r["params"], ip)
    out_a = "success" if a.get("status") == "success" else a.get("error", "?")
    with lock:
        lat.append(dt)
        per_method[r["method"]].append(dt)
        out[r["method"]]["router " + out_a] += 1
        if out_a in ("unknownCmd", "tooBusy", "noNetwork", "slowDown") and len(samples[(r["method"], out_a)]) < 2:
            samples[(r["method"], out_a)].append((json.dumps(r["params"])[:160], round(dt, 2)))
    if compare and names_ledger(r["params"]):
        b, _ = send(ref, r["method"], r["params"], ip)
        out_b = "success" if b.get("status") == "success" else b.get("error", "?")
        with lock:
            if out_b in ("lgrNotFound", "ledgerNotFound") or out_a == "lgrNotFound":
                out[r["method"]]["ledger not on both sides (skipped)"] += 1
            elif r["method"] in NFT_SERVICE:
                out[r["method"]]["needs the NFT service (not compared)"] += 1
            elif out_a != out_b or (out_a == "success" and strip(a) != strip(b)):
                out[r["method"]]["DIFFERENT"] += 1
                if sum(1 for d in diffs if d[0] == r["method"]) < 3 and r["method"] not in NFT_SERVICE:
                    diffs.append((r["method"], r["params"], out_a, out_b, (json.dumps(strip(a))[:300], json.dumps(strip(b))[:300])))
            else:
                out[r["method"]]["same as reference"] += 1


with concurrent.futures.ThreadPoolExecutor(threads) as ex:
    list(ex.map(one, reqs))
lat.sort()
print("per method (router, ms): " + "; ".join(f"{m} n={len(v)} mean {1000*sum(v)/len(v):.1f} p50 {1000*sorted(v)[len(v)//2]:.1f} p99 {1000*sorted(v)[int(len(v)*.99)]:.1f}" for m, v in sorted(per_method.items(), key=lambda kv: -len(kv[1]))[:12]))
print("mean all methods (ms): %.1f" % (1000*sum(lat)/len(lat)))
print(f"{len(reqs)} requests in {time.time() - t_start:.0f}s at {scale}x; router latency p50 {lat[len(lat)//2]*1000:.0f} ms, p99 {lat[int(len(lat)*.99)]*1000:.0f} ms")
tot = collections.Counter()
for m, c in sorted(out.items(), key=lambda kv: -sum(kv[1].values())):
    print(f"{m:22s} " + ", ".join(f"{k}: {v}" for k, v in c.most_common()))
    tot.update(c)
print("\nTOTAL " + ", ".join(f"{k}: {v}" for k, v in tot.most_common() if not k.startswith("router ")))
errs = {k: v for k, v in tot.items() if k.startswith("router ") and k != "router success"}
print("router outcomes that are not success: " + str(errs))
for d in diffs:
    print("DIFF", d)
for k, v in samples.items():
    print("SAMPLE", k, v)

"""Sections B, C, D: paging markers, `account_tx` across node groups, and lookups by hash."""
import collections
import json

from framework import *


# ================================================================ B. paging markers other than account_tx
def walk_list(call, method, params, key, pages_cap=60, limit=10):
    """Walk a marker-paged method to the end (or the page cap); returns (items, error, pages, ledgers_seen)."""
    out, mk, pages, leds = [], None, 0, set()
    while pages < pages_cap:
        p = {**params, "limit": limit}
        if mk:
            p["marker"] = mk
        r = call(method, p)
        pages += 1
        if r.get("status") != "success":
            return out, r.get("error"), pages, leds
        items = r.get(key, [])
        out += [it.get("index") or it.get("nft_id") or it.get("NFTokenID") or json.dumps(it, sort_keys=True) if isinstance(it, dict) else it for it in items]
        leds.add(r.get("ledger_index") or r.get("ledger_current_index"))
        mk = r.get("marker")
        if not mk:
            break
    return out, None, pages, leds


def sec_B():
    setup()
    PAGED = [("account_lines", "lines"), ("account_objects", "account_objects"), ("account_offers", "offers"),
             ("account_channels", "channels"), ("account_nfts", "account_nfts")]
    for g in ("R1", "R2", "R3", "R4", "LIVE"):
        section(f"B. paging in {g}")
        S = samples(g)
        lo, hi = GR[g]
        L = rnd.randint(lo, hi)
        callers = {"http": Caller("http", RT), "ws": Caller("ws")}
        found = {m: 0 for m, _ in PAGED}
        # accounts with many objects at ledger L (found with the oracle)
        cand = [a for a, _ in rnd.sample(S["acct"], min(60, len(S["acct"])))]
        for m, key in PAGED:
            tried = 0
            for a in cand:
                ref, err, pages, _ = walk_list(Caller("http", oracle(g, L)), m, {"account": a, "ledger_index": L}, key, pages_cap=40, limit=400)
                if err or len(ref) < 25 or len(ref) > 1500:   # a limit-10 walk is capped at 200 pages
                    continue
                for tr, c in callers.items():
                    got, err2, pg, leds = walk_list(c, m, {"account": a, "ledger_index": L}, key, pages_cap=200, limit=10)
                    check(f"{g} {m} {tr}: {len(ref)} items walked at limit 10 == oracle walked at limit 400 ({pg} pages)",
                          err2 is None and got == ref and leds <= {L}, f"{len(got)} vs {len(ref)} err {err2} ledgers {leds}")
                found[m] += 1
                tried += 1
                if tried >= 2:
                    break
            if not found[m]:
                info(f"{g} {m}: no account with 25+ items found in the sample")
        # ledger_data over the state of the ledger
        ref, err, _, _ = walk_list(Caller("http", oracle(g, L)), "ledger_data", {"ledger_index": L}, "state", pages_cap=4, limit=400)
        for tr, c in callers.items():
            got, err2, pg, leds = walk_list(c, "ledger_data", {"ledger_index": L}, "state", pages_cap=16, limit=100)
            n = min(len(ref), len(got))
            check(f"{g} ledger_data {tr}: first {n} state entries at limit 100 == oracle at limit 400", n >= 1000 and got[:n] == ref[:n] and leds <= {L}, f"got {len(got)} ref {len(ref)} err {err2}")
        # NFT offers
        for nid, at in S["nft"][:2]:
            for m, key in (("nft_buy_offers", "offers"), ("nft_sell_offers", "offers")):
                ref, err, _, _ = walk_list(Caller("http", oracle(g, L)), m, {"nft_id": nid, "ledger_index": L_after(g, at)}, key, limit=400)
        callers["ws"].ws.close()


# ================================================================ C. account_tx
def rowkey(r, api, binary):
    if binary:
        return (r.get("tx_blob"), r.get("ledger_index"), r.get("meta_blob") or r.get("meta"))
    if api == 1:
        t = r["tx"]
        return (t["hash"], t["ledger_index"], json.dumps(r.get("meta"), sort_keys=True))
    return (r["hash"], r["ledger_index"], json.dumps(r.get("meta"), sort_keys=True))


def row_ledger(k):
    return k[1]


def walk_tx(call, acct, lo, hi, limit, fwd, api=1, binary=False, cap=6000, marker=None, hook=None):
    out, mk, pages = [], marker, 0
    if hasattr(call, "fresh"):
        call.fresh()
    while len(out) < cap:
        p = {"account": acct, "ledger_index_min": lo, "ledger_index_max": hi, "limit": limit, "forward": fwd, "api_version": api, "binary": binary}
        if mk:
            p["marker"] = mk
        r = call("account_tx", p)
        pages += 1
        if r.get("status") != "success":
            return out, r, pages
        out += [rowkey(t, api, binary) for t in r["transactions"]]
        mk = r.get("marker")
        if hook:
            hook(pages)
        if not mk:
            break
    return out[:cap], None, pages


def busy_accounts(lo, hi, url, n=5, step=8):
    c = collections.Counter()
    for led in range(lo, hi + 1, step):
        r = rpc(url, "ledger", {"ledger_index": led, "transactions": True, "expand": True})
        for t in r.get("ledger", {}).get("transactions", []):
            c[t["Account"]] += 1
    return [a for a, _ in c.most_common(n)]


def sec_C():
    st = setup()
    top = st["validated"] - 6
    ref_http = Caller("http", A)
    spans = [  # name, lo, hi, oracle url
        ("inside R3", GR["R3"][0] + 499, GR["R3"][0] + 1799),
        ("R3 -> R4", GR["R3"][1] - 400, GR["R4"][0] + 400),
        ("R4 -> live", GR["R4"][1] - 300, GR["R4"][1] + 300),
        ("R3 -> R4 -> live", GR["R3"][1] - 150, GR["R4"][1] + 150),
    ]
    callers = {"http": Caller("http", RT), "ws": Caller("ws")}
    for name, lo, hi in spans:
        section(f"C. account_tx {name} [{lo}..{hi}]")
        accts = busy_accounts(lo, hi, A, 4, 6)
        for a in accts:
            for fwd in (False, True):
                ref, err, _ = walk_tx(ref_http, a, lo, hi, 400, fwd)
                for limit in (1 if len(ref) < 30 else 10, 10, 13, 50, 200, 400):
                    for tr, c in callers.items():
                        got, err2, pages = walk_tx(c, a, lo, hi, limit, fwd)
                        check(f"{a[:8]} {'oldest' if fwd else 'newest'}-first limit {limit} {tr}: {len(ref)} rows == oracle", err2 is None and got == ref and err is None, f"{len(got)} rows, {pages} pages, err {err2 and err2.get('error')}")
        # api 2 and binary, over both transports
        for a in accts[:2]:
            for api, binary in ((2, False), (1, True), (2, True)):
                ref, err, _ = walk_tx(ref_http, a, lo, hi, 400, False, api, binary)
                for tr, c in callers.items():
                    got, err2, pages = walk_tx(c, a, lo, hi, 13, False, api, binary)
                    check(f"{a[:8]} api v{api} binary={binary} limit 13 {tr}: {len(ref)} rows == oracle", err2 is None and got == ref, f"{len(got)} rows err {err2 and err2.get('error')}")
        # page that ends exactly at a group boundary
        for bname, b in (("R3|R4", GR["R3"][1]), ("R4|live", GR["R4"][1])):
            if not lo < b < hi:
                continue
            for a in accts:
                for fwd in (True, False):
                    for api, binary in ((1, False), (2, False), (1, True), (2, True)):
                        ref, err, _ = walk_tx(ref_http, a, lo, hi, 400, fwd, api, binary)
                        k = sum(1 for r in ref if (row_ledger(r) <= b)) if fwd else sum(1 for r in ref if row_ledger(r) > b)
                        if not (10 <= k < len(ref) and k <= 200):   # xrpld gives an ordinary client 10..200 rows a page
                            continue
                        for tr, c in callers.items():
                            p = {"account": a, "ledger_index_min": lo, "ledger_index_max": hi, "limit": k, "forward": fwd, "api_version": api, "binary": binary}
                            r1 = c("account_tx", p)
                            ok = r1.get("status") == "success" and len(r1["transactions"]) == k and r1.get("marker")
                            r2 = c("account_tx", {**p, "marker": r1.get("marker")}) if ok else {}
                            rows = [rowkey(t, api, binary) for t in r1.get("transactions", []) + r2.get("transactions", [])] if ok else []
                            nxt_ok = ok and r2.get("transactions") and ((row_ledger(rowkey(r2["transactions"][0], api, binary)) > b) if fwd else (row_ledger(rowkey(r2["transactions"][0], api, binary)) <= b))
                            check(f"{bname}: {a[:8]} {'oldest' if fwd else 'newest'}-first page of exactly {k} rows ends at the boundary, next page continues (api v{api} binary={binary} {tr})",
                                  ok and nxt_ok and rows == ref[:len(rows)], f"r1 {r1.get('error') or 'ok'} marker {r1.get('marker')} r2 {r2.get('error') or 'ok'}")
                        break
                    else:
                        continue
                    break
    # markers are interchangeable between the router and a node
    section("C. a marker from the oracle resumes through the router (and the other way round)")
    a = busy_accounts(GR["R4"][1] - 200, GR["R4"][1] + 200, A, 1, 5)[0]
    lo, hi = GR["R4"][1] - 400, GR["R4"][1] + 400
    p = {"account": a, "ledger_index_min": lo, "ledger_index_max": hi, "limit": 20, "forward": False}
    r_or = rpc(A, "account_tx", p)
    r_rt = rpc(RT, "account_tx", p)
    check("first page equal (router vs oracle)", [rowkey(t, 1, False) for t in r_or["transactions"]] == [rowkey(t, 1, False) for t in r_rt["transactions"]])
    check("marker equal", r_or.get("marker") == r_rt.get("marker"), f"{r_or.get('marker')} vs {r_rt.get('marker')}")
    n1 = rpc(RT, "account_tx", {**p, "marker": r_or["marker"]})
    n2 = rpc(A, "account_tx", {**p, "marker": r_or["marker"]})
    check("oracle marker resumes through the router", [rowkey(t, 1, False) for t in n1["transactions"]] == [rowkey(t, 1, False) for t in n2["transactions"]])
    n3 = rpc(A, "account_tx", {**p, "marker": r_rt["marker"]})
    check("router marker resumes on the oracle", [rowkey(t, 1, False) for t in n3["transactions"]] == [rowkey(t, 1, False) for t in n2["transactions"]])
    # whole history: -1/-1
    section("C. ledger_index_min/max -1: whole history stops with lgrNotFound at the first hole")
    # a moderately active account (the busiest has far too many rows to walk the whole history)
    mid = busy_accounts(GR["R3"][0], GR["R3"][0] + 400, A, 60, 10)
    a = mid[-1]
    info(f"hole walk account {a}")
    for tr, c in callers.items():
        for lo_, hi_ in ((-1, -1), (-1, hi), (GR["R2"][0], -1)):
            rows, err, pages = walk_tx(c, a, lo_, hi_, 400, False, cap=200000)
            floor = GR["R3"][0]
            # The reference must end at the same newest ledger as the router's walk: new ledgers close
            # while the test runs.
            newest = row_ledger(rows[0]) if rows else top
            ref, _, _ = walk_tx(ref_http, a, GR["R3"][0], max(top, newest), 400, False, cap=200000) if lo_ == -1 and hi_ == -1 else (None, None, None)
            ok = err is not None and err.get("error") == "lgrNotFound"
            if ref is not None:
                ok = ok and rows == ref[:len(rows)] and all(row_ledger(r) >= floor for r in rows) and len(rows) > 0
            check(f"{tr}: min {lo_} max {hi_} newest-first: rows as far as the hole, then lgrNotFound", ok, f"{len(rows)} rows, err {err and err.get('error')}")
    # spans over the holes between R1, R2, R3
    section("C. spans touching a hole")
    for tr, c in callers.items():
        r = c("account_tx", {"account": a, "ledger_index_min": GR["R2"][1] - 10, "ledger_index_max": GR["R2"][1] + 100, "limit": 50})
        check(f"{tr}: span reaching the gap after R2 -> lgrNotFound", r.get("error") == "lgrNotFound", str(r.get("error")))
    # a quiet account and unknown account
    section("C. accounts with nothing / unknown")
    for tr, c in callers.items():
        r = c("account_tx", {"account": "rrrrrrrrrrrrrrrrrrrrrhoLvTp", "ledger_index_min": GR["R3"][0], "ledger_index_max": GR["R3"][1], "limit": 10})
        ref = rpc(A, "account_tx", {"account": "rrrrrrrrrrrrrrrrrrrrrhoLvTp", "ledger_index_min": GR["R3"][0], "ledger_index_max": GR["R3"][1], "limit": 10})
        check(f"{tr}: account that does not exist: same answer as the oracle", norm(r) == norm(ref), f"{norm(r)} vs {norm(ref)}"[:200])
    # range 1 and range 2 alone (replicas alternate)
    for g, urls in (("R1", R1), ("R2", R2)):
        section(f"C. account_tx inside {g}")
        lo, hi = GR[g]
        accts = busy_accounts(lo + 500, min(hi, lo + 9000), urls[0], 3, 60) if g == "R1" else busy_accounts(lo, hi, urls[0], 3, 10)
        for a in accts:
            for fwd in (False, True):
                ref, err, _ = walk_tx(Caller("http", urls[0]), a, lo, hi, 400, fwd, cap=900)
                for limit in (10, 13, 50):
                    for tr, c in callers.items():
                        got, err2, pages = walk_tx(c, a, lo, hi, limit, fwd, cap=900)
                        n = min(len(ref), len(got))
                        check(f"{g} {a[:8]} {'oldest' if fwd else 'newest'}-first limit {limit} {tr}: first {n} rows == oracle", n > 0 and got[:n] == ref[:n] and err2 is None, f"{len(got)} rows {err2 and err2.get('error')}")
    callers["ws"].ws.close()


# ================================================================ D. lookups by hash
def ctid(ledger, index, network=0):
    v = (0xC << 60) | ((ledger & 0xFFFFFFF) << 32) | ((index & 0xFFFF) << 16) | (network & 0xFFFF)
    return f"{v:016X}"


def sec_D():
    setup()
    callers = {"http": Caller("http", RT), "ws": Caller("ws")}
    for g in ("R1", "R2", "R3", "R4", "LIVE"):
        section(f"D. tx and ledger lookups in {g}")
        S = samples(g)
        txs = rnd.sample(S["tx"], min(5, len(S["tx"])))
        for h, led, idx in txs:
            for api in (1, 2):
                for binary in (False, True):
                    p = {"transaction": h, "binary": binary, "api_version": api}
                    ref = rpc(oracle(g, led), "tx", p)
                    for tr, c in callers.items():
                        got = c("tx", p)
                        check(f"tx {h[:8]} {tr} api v{api} binary={binary}: == oracle", norm(got) == norm(ref) and ref.get("status") == "success", str(norm(got))[:150])
            if idx is not None:
                cid = ctid(led, idx)
                ref = rpc(oracle(g, led), "tx", {"ctid": cid})
                for tr, c in callers.items():
                    got = c("tx", {"ctid": cid})
                    check(f"tx by ctid {cid} {tr}: == oracle", norm(got) == norm(ref) and ref.get("status") == "success", str(norm(got))[:150])
        # the second lookup comes from the location cache
        h, led, idx = txs[0]
        rpc(RT, "tx", {"transaction": h})
        c0 = counts()
        rpc(RT, "tx", {"transaction": h})
        check("the same lookup again does not ask any node (answer cache)", not delta(c0, counts()), str(delta(c0, counts())))
        c0 = counts()
        rpc(RT, "tx", {"transaction": h, "binary": True})
        d = delta(c0, counts())
        # At most the one node that holds it (none if an earlier run left the answer in the cache).
        check("another form of a found lookup asks at most the node that holds it, never every group (location cache)", sum(d.values()) <= 1, str(d))
        for L in rnd.sample(range(*[GR[g][0], GR[g][1] + 1]), 3):
            ref = rpc(oracle(g, L), "ledger", {"ledger_index": L})
            h = ref["ledger_hash"]
            for tr, c in callers.items():
                got = c("ledger", {"ledger_hash": h})
                check(f"ledger by hash {h[:8]} ({L}) {tr}: == oracle", norm(got) == norm(ref), str(norm(got))[:120])
    section("D. lookups that must fail like xrpld")
    zero = "0" * 64
    for tr, c in callers.items():
        for p in ({"transaction": zero}, {"transaction": zero, "min_ledger": GR["R3"][0], "max_ledger": GR["R3"][1]},
                  {"transaction": "XYZ"}, {"ctid": "C000000000000000"}, {"ctid": "nonsense"}, {}):
            ref = rpc(A, "tx", p)
            got = c("tx", p)
            check(f"{tr}: tx {json.dumps(p)[:70]} -> {ref.get('error')}", got.get("error") == ref.get("error") and (got.get("searched_all") == ref.get("searched_all") or ref.get("error") != "txnNotFound"), f"{got.get('error')}/{got.get('searched_all')} vs {ref.get('error')}/{ref.get('searched_all')}")
        got = c("ledger", {"ledger_hash": zero})
        check(f"{tr}: ledger by an unknown hash -> lgrNotFound", got.get("error") == "lgrNotFound", str(got.get("error")))
    callers["ws"].ws.close()

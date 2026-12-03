"""Section A: every ledger-scoped method goes to the node group that holds the ledger, and the answer
equals the reference node's, over HTTP and WebSocket, api v1 and v2."""
import collections
import json

from framework import *


def build_cases(g, n=6):
    S = samples(g)
    lo, hi = GR[g]
    out = []
    accts = rnd.sample(S["acct"], min(n, len(S["acct"])))
    for a, at in accts:
        L = L_after(g, at)
        base = {"account": a, "ledger_index": L}
        out += [("account_info", dict(base)), ("account_info", {**base, "signer_lists": True}),
                ("account_lines", {**base, "limit": 10}), ("account_objects", {**base, "limit": 10}),
                ("account_objects", {**base, "limit": 10, "type": "offer"}), ("account_offers", {**base, "limit": 10}),
                ("account_channels", {**base, "limit": 10}), ("account_currencies", dict(base)),
                ("account_nfts", {**base, "limit": 10}), ("noripple_check", {**base, "role": "user", "limit": 10}),
                ("ledger_entry", {"account_root": a, "ledger_index": L})]
    for a, b, at in rnd.sample(S["pay"], min(3, len(S["pay"]))):
        out.append(("deposit_authorized", {"source_account": a, "destination_account": b, "ledger_index": L_after(g, at)}))
    for iss, at in rnd.sample(S["issuer"], min(2, len(S["issuer"]))):
        out.append(("gateway_balances", {"account": iss, "ledger_index": L_after(g, at), "strict": True}))
    for pays, gets, at in rnd.sample(S["book"], min(4, len(S["book"]))):
        L = L_after(g, at)
        out.append(("book_offers", {"taker_pays": pays, "taker_gets": gets, "limit": 20, "ledger_index": L}))
        out.append(("book_offers", {"taker_pays": gets, "taker_gets": pays, "limit": 20, "ledger_index": L}))
    for x1, x2, at in rnd.sample(S["amm"], min(3, len(S["amm"]))):
        out.append(("amm_info", {"asset": x1, "asset2": x2, "ledger_index": L_after(g, at)}))
    for typ, idx, at in rnd.sample(S["created"], min(8, len(S["created"]))):
        out.append(("ledger_entry", {"index": idx, "ledger_index": L_after(g, at)}))
    for h, at, i in rnd.sample(S["tx"], min(3, len(S["tx"]))):
        out.append(("transaction_entry", {"tx_hash": h, "ledger_index": at}))
    for nid, at in rnd.sample(S["nft"], min(2, len(S["nft"]))):
        L = L_after(g, at)
        out += [("nft_buy_offers", {"nft_id": nid, "ledger_index": L}), ("nft_sell_offers", {"nft_id": nid, "ledger_index": L})]
    for nid_ofr in rnd.sample(S["nftoffer"], min(2, len(S["nftoffer"]))):
        L = L_after(g, nid_ofr[2])
        out += [("nft_sell_offers", {"nft_id": nid_ofr[1], "ledger_index": L}), ("nft_buy_offers", {"nft_id": nid_ofr[1], "ledger_index": L})]
    for L in [lo, hi] + rnd.sample(range(lo, hi + 1), 3):
        out += [("ledger", {"ledger_index": L}), ("ledger", {"ledger_index": L, "transactions": True}),
                ("ledger", {"ledger_index": L, "transactions": True, "expand": True}),
                ("ledger", {"ledger_index": L, "transactions": True, "expand": True, "owner_funds": True}),
                ("ledger_data", {"ledger_index": L, "limit": 20}), ("book_changes", {"ledger_index": L})]
    L = rnd.randint(lo, hi)
    h = rpc(oracle(g, L), "ledger", {"ledger_index": L}).get("ledger_hash")
    if h:
        out += [("ledger", {"ledger_hash": h}), ("ledger", {"ledger_hash": h, "transactions": True, "expand": True}),
                ("ledger_data", {"ledger_hash": h, "limit": 10}),
                ("account_info", {"account": accts[0][0], "ledger_hash": h}),
                ("account_info", {"account": accts[0][0], "ledger_index": str(L)})]
    return out


def compare_group(g, ncases=6, variants=((1, "http"), (2, "http"), (1, "ws"), (2, "ws")), cases=None, label="A"):
    section(f"{label}. ledger-scoped methods in {g} {GR[g]}")
    cases = cases if cases is not None else build_cases(g, ncases)
    callers = {"http": Caller("http", RT), "ws": Caller("ws")}
    per = collections.defaultdict(lambda: [0, 0, 0, []])    # method -> total, mismatches, successes, examples
    for m, p in cases:
        for api, tr in variants:
            p2 = {**p, "api_version": api}
            L = p.get("ledger_index") if isinstance(p.get("ledger_index"), int) else None
            try:
                ref = rpc(oracle(g, L), m, p2)
                got = callers[tr](m, p2)
            except Exception as e:
                per[m][0] += 1
                per[m][1] += 1
                per[m][3].append(f"{tr} v{api}: exception {type(e).__name__}: {str(e)[:100]}")
                if tr == "ws":
                    callers["ws"] = Caller("ws")
                continue
            e = per[m]
            e[0] += 1
            if ref.get("status") == "success":
                e[2] += 1
            if norm(ref) != norm(got):
                e[1] += 1
                if len(e[3]) < 2:
                    e[3].append(f"{tr} v{api} {json.dumps(p)[:140]} router={json.dumps(norm(got))[:160]} oracle={json.dumps(norm(ref))[:160]}")
    for m, (tot, bad, ok, ex) in sorted(per.items()):
        check(f"{g} {m}: router == oracle over HTTP+WS, api v1+v2 ({tot} comparisons, {ok} with a successful answer)",
              bad == 0, f"{bad} differ; {ex[0] if ex else ''}")
        if ok == 0:
            info(f"{g} {m}: the oracle never answered successfully, only errors were compared")
    callers["ws"].ws.close()


def sec_A():
    setup()
    for g in ("R1", "R2", "R3", "R4", "LIVE"):
        compare_group(g)
    # routing: which node answered
    section("A. which node answers")
    st = status()
    live_url = st["live"][0]["node"]
    cases = [("R1", GR["R1"][0], {n["node"] for n in st["ranges"][0]["nodes"]}), ("R1", GR["R1"][1], {n["node"] for n in st["ranges"][0]["nodes"]})]
    for rg in st["ranges"]:
        lo, hi = rg["holds"][0]
        nodes = {n["node"] for n in rg["nodes"]}
        for L in (lo, hi):
            c0 = counts()
            r = rpc(RT, "ledger", {"ledger_index": L})
            d = delta(c0, counts())
            check(f"ledger {L} (range {lo}-{hi}) answered by one node of its group", r.get("ledger_index") in (L, str(L)) and len(d) == 1 and set(d) <= nodes, str(d))
    for L in (st["live_first"], st["live_first"] + 1, st["validated"] - 10):
        c0 = counts()
        r = rpc(RT, "ledger", {"ledger_index": L})
        d = delta(c0, counts())
        check(f"ledger {L} (live window) answered by the live node", r.get("ledger_index") in (L, str(L)) and set(d) == {live_url}, str(d))
    section("A. ledgers no node holds: lgrNotFound, over HTTP and WS, nothing asked")
    holes = [GR["R1"][0] - 1, GR["R1"][1] + 1, (GR["R1"][1] + GR["R2"][0]) // 2, GR["R2"][0] - 1, GR["R2"][1] + 1,
             (GR["R2"][1] + GR["R3"][0]) // 2, GR["R3"][0] - 1]
    callers = {"http": Caller("http", RT), "ws": Caller("ws")}
    acct = samples("R3")["acct"][0][0]
    for L in holes:
        for tr, c in callers.items():
            c0 = counts()
            r = c("account_info", {"account": acct, "ledger_index": L})
            check(f"{tr}: ledger {L} -> lgrNotFound, no node asked", r.get("error") == "lgrNotFound" and not delta(c0, counts()), f"{r.get('error')} {delta(c0, counts())}")
    section("A. ledger given in other forms")
    for tr, c in callers.items():
        for sel in ("validated", "closed", "current"):
            r = c("ledger", {"ledger_index": sel})
            check(f"{tr}: ledger_index {sel!r} answered", r.get("status") == "success", str(r.get("error")))
        r = c("account_info", {"account": acct})
        check(f"{tr}: no ledger named -> live node", r.get("status") == "success" or r.get("error") == "actNotFound", str(r.get("error")))
        for bad in ("nonsense", -5, 1.5, {"a": 1}):
            r = c("ledger", {"ledger_index": bad})
            ref = rpc(A, "ledger", {"ledger_index": bad})
            check(f"{tr}: ledger_index {bad!r} gives xrpld's own error", r.get("error") == ref.get("error") and r.get("status") == "error", f"{r.get('error')} vs {ref.get('error')}")
        r = c("ledger", {"ledger_hash": "ZZ"})
        ref = rpc(A, "ledger", {"ledger_hash": "ZZ"})
        check(f"{tr}: malformed ledger_hash gives xrpld's own error", r.get("error") == ref.get("error"), f"{r.get('error')} vs {ref.get('error')}")
    callers["ws"].ws.close()

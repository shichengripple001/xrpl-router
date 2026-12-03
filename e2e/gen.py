"""Generated requests from real ledgers: every parameter variant of every ledger-scoped method the
router routes, filled with accounts, books, AMMs, NFTs and ledger objects found in each range.

Used two ways:
- section A2: router == reference node, over HTTP and WS, api v1 and v2
- section V:  old xrpld == new xrpld on the same ledgers (version diff), every difference listed
"""
import collections
import json
import os

from framework import *
from sec_routing import compare_group

OBJECT_TYPES = ["offer", "state", "ticket", "check", "escrow", "payment_channel", "deposit_preauth",
                "signer_list", "nft_offer", "nft_page", "did", "amm", "oracle", "credential",
                "mpt_issuance", "mptoken", "vault", "bridge", "permissioned_domain", "delegate"]
LEDGER_DATA_TYPES = ["account", "offer", "state", "amm", "directory", "nft_page", "check", "ticket",
                     "escrow", "payment_channel", "fee", "hashes", "amendments"]
BAD_ACCOUNT = "rNOTANACCOUNTxxxxxxxxxxxxxxxxxxxx"
UNFUNDED = "rrrrrrrrrrrrrrrrrrrrBZbvji"          # valid address, never funded


def owned_objects(url, accts, L, per=8):
    """Real ledger objects of these accounts at L, by type (ledger_entry selectors are built from them)."""
    out = collections.defaultdict(list)
    for a in accts:
        r = rpc(url, "account_objects", {"account": a, "ledger_index": L, "limit": 200})
        for o in r.get("account_objects", []):
            t = o.get("LedgerEntryType")
            if len(out[t]) < per:
                out[t].append(o)
    return out


def typed_selectors(objs):
    """ledger_entry selectors of each kind xrpld accepts, from real objects."""
    sel = []
    for o in objs.get("Offer", [])[:3]:
        sel += [{"offer": {"account": o["Account"], "seq": o["Sequence"]}}, {"offer": o["index"]}]
    for o in objs.get("RippleState", [])[:3]:
        lo, hi = o["LowLimit"]["issuer"], o["HighLimit"]["issuer"]
        sel.append({"ripple_state": {"accounts": [lo, hi], "currency": o["Balance"]["currency"]}})
    for o in objs.get("Ticket", [])[:2]:
        sel.append({"ticket": {"account": o["Account"], "ticket_seq": o["TicketSequence"]}})
    for o in objs.get("DepositPreauth", [])[:2]:
        if o.get("Authorize"):
            sel.append({"deposit_preauth": {"owner": o["Account"], "authorized": o["Authorize"]}})
    for o in objs.get("Check", [])[:2]:
        sel.append({"check": o["index"]})
    for o in objs.get("PayChannel", [])[:2]:
        sel.append({"payment_channel": o["index"]})
    for o in objs.get("Escrow", [])[:2]:
        sel.append({"escrow": o["index"]})
    for o in objs.get("NFTokenPage", [])[:2]:
        sel.append({"nft_page": o["index"]})
    for o in objs.get("DID", [])[:2]:
        sel.append({"did": o["Account"]})
    for o in objs.get("Oracle", [])[:2]:
        sel.append({"oracle": {"account": o["Owner"], "oracle_document_id": o["OracleDocumentID"]}})
    for o in objs.get("MPToken", [])[:2]:
        sel.append({"mptoken": {"mpt_issuance_id": o["MPTokenIssuanceID"], "account": o["Account"]}})
    for o in objs.get("SignerList", [])[:1]:
        sel.append({"index": o["index"]})
    for t, os_ in objs.items():                 # every type also by plain index
        for o in os_[:1]:
            sel.append({"index": o["index"]})
    return sel


def full_cases(g, n=8):
    S = samples(g)
    lo, hi = GR[g]
    ref = oracle(g, hi)
    out = []
    accts = rnd.sample(S["acct"], min(n, len(S["acct"])))
    Lmid = rnd.randint(lo, hi)
    objs = owned_objects(ref, [a for a, _ in accts] + [i for i, _ in S["issuer"][:4]], Lmid)
    peers = [b for _, b, _ in S["pay"]]
    for k, (a, at) in enumerate(accts):
        L = L_after(g, at)
        b = {"account": a, "ledger_index": L}
        out += [
            ("account_info", dict(b)), ("account_info", {**b, "signer_lists": True}),
            ("account_info", {**b, "strict": True}), ("account_info", {**b, "queue": True}),
            ("account_lines", {**b, "limit": 10}), ("account_lines", {**b, "limit": 1}),
            ("account_lines", {**b, "limit": 1000}), ("account_lines", {**b, "ignore_default": True}),
            ("account_offers", {**b, "limit": 10}), ("account_channels", {**b, "limit": 10}),
            ("account_currencies", dict(b)), ("account_currencies", {**b, "strict": True}),
            ("account_nfts", {**b, "limit": 20}), ("account_objects", {**b, "limit": 10}),
            ("account_objects", {**b, "deletion_blockers_only": True}),
            ("noripple_check", {**b, "role": "user", "limit": 10}),
            ("noripple_check", {**b, "role": "gateway", "transactions": True, "limit": 10}),
            ("gateway_balances", dict(b)),
            ("ledger_entry", {"account_root": a, "ledger_index": L}),
            ("ledger_entry", {"account_root": a, "ledger_index": L, "binary": True}),
            ("ledger_entry", {"directory": {"owner": a}, "ledger_index": L}),
        ]
        if peers:
            out.append(("account_lines", {**b, "peer": peers[k % len(peers)]}))
            out.append(("account_channels", {**b, "destination_account": peers[k % len(peers)]}))
        if k == 0:
            out += [("account_objects", {**b, "type": t, "limit": 20}) for t in OBJECT_TYPES]
            out += [("account_lines", {**b, "limit": v}) for v in (0, -1, "x", 401)]
    # errors xrpld gives for bad input, at a historic ledger
    out += [("account_info", {"account": BAD_ACCOUNT, "ledger_index": hi}),
            ("account_info", {"account": UNFUNDED, "ledger_index": hi}),
            ("account_lines", {"account": UNFUNDED, "ledger_index": hi}),
            ("account_objects", {"account": accts[0][0], "ledger_index": hi, "type": "nonsense"}),
            ("ledger_entry", {"ledger_index": hi}),
            ("ledger_entry", {"index": "00" * 32, "ledger_index": hi}),
            ("ledger_entry", {"offer": {"account": accts[0][0]}, "ledger_index": hi})]
    for sel in typed_selectors(objs):
        out.append(("ledger_entry", {**sel, "ledger_index": Lmid}))
        out.append(("ledger_entry", {**sel, "ledger_index": Lmid, "binary": True}))
    for a, b2, at in rnd.sample(S["pay"], min(3, len(S["pay"]))):
        out.append(("deposit_authorized", {"source_account": a, "destination_account": b2, "ledger_index": L_after(g, at)}))
    for iss, at in rnd.sample(S["issuer"], min(2, len(S["issuer"]))):
        L = L_after(g, at)
        out += [("gateway_balances", {"account": iss, "ledger_index": L, "strict": True}),
                ("gateway_balances", {"account": iss, "ledger_index": L, "hotwallet": [p for p in peers[:2]]})]
    for pays, gets, at in rnd.sample(S["book"], min(4, len(S["book"]))):
        L = L_after(g, at)
        bk = {"taker_pays": pays, "taker_gets": gets, "ledger_index": L}
        out += [("book_offers", {**bk, "limit": 20}), ("book_offers", {**bk, "limit": 1}),
                ("book_offers", {**bk, "limit": 400}),
                ("book_offers", {**bk, "limit": 20, "taker": accts[0][0]}),
                ("book_offers", {"taker_pays": gets, "taker_gets": pays, "ledger_index": L, "limit": 20})]
    for x1, x2, at in rnd.sample(S["amm"], min(3, len(S["amm"]))):
        L = L_after(g, at)
        out.append(("amm_info", {"asset": x1, "asset2": x2, "ledger_index": L}))
        r = rpc(ref, "amm_info", {"asset": x1, "asset2": x2, "ledger_index": L})
        acc = r.get("amm", {}).get("account")
        if acc:
            out += [("amm_info", {"amm_account": acc, "ledger_index": L}),
                    ("ledger_entry", {"amm": {"asset": x1, "asset2": x2}, "ledger_index": L})]
    for h, at, i in rnd.sample(S["tx"], min(4, len(S["tx"]))):
        out += [("transaction_entry", {"tx_hash": h, "ledger_index": at}),
                ("transaction_entry", {"tx_hash": h, "ledger_index": at, "binary": True})]
    for nid, at in rnd.sample(S["nft"], min(3, len(S["nft"]))):
        L = L_after(g, at)
        out += [("nft_buy_offers", {"nft_id": nid, "ledger_index": L}),
                ("nft_sell_offers", {"nft_id": nid, "ledger_index": L, "limit": 50})]
    for L in [lo, hi] + rnd.sample(range(lo, hi + 1), 3):
        out += [("ledger", {"ledger_index": L}),
                ("ledger", {"ledger_index": L, "transactions": True}),
                ("ledger", {"ledger_index": L, "transactions": True, "expand": True}),
                ("ledger", {"ledger_index": L, "transactions": True, "expand": True, "binary": True}),
                ("ledger", {"ledger_index": L, "transactions": True, "expand": True, "owner_funds": True}),
                ("ledger", {"ledger_index": L, "diff": True}),
                ("ledger_header", {"ledger_index": L}),
                ("book_changes", {"ledger_index": L})]
    L = rnd.randint(lo, hi)
    out += [("ledger_data", {"ledger_index": L, "limit": 20, "type": t}) for t in LEDGER_DATA_TYPES]
    out += [("ledger_data", {"ledger_index": L, "limit": 20}),
            ("ledger_data", {"ledger_index": L, "limit": 5, "binary": True}),
            ("ledger_data", {"ledger_index": L, "limit": 2048})]
    first = rpc(ref, "ledger_data", {"ledger_index": L, "limit": 20})
    if first.get("marker"):
        out.append(("ledger_data", {"ledger_index": L, "limit": 20, "marker": first["marker"]}))
    h = rpc(ref, "ledger", {"ledger_index": L}).get("ledger_hash")
    if h:
        out += [("ledger", {"ledger_hash": h}), ("ledger_data", {"ledger_hash": h, "limit": 10}),
                ("account_info", {"account": accts[0][0], "ledger_hash": h}),
                ("ledger_entry", {"account_root": accts[0][0], "ledger_hash": h})]
    # ledger named as a numeric string
    out.append(("account_info", {"account": accts[0][0], "ledger_index": str(L)}))
    return out


# ---------------------------------------------------------------- A2: router == reference node
def sec_A2():
    setup()
    for g in ("R1", "R2", "R3", "R4", "LIVE"):
        cases = full_cases(g)
        info(f"{g}: {len(cases)} generated requests, {len(set(m for m, _ in cases))} methods")
        compare_group(g, cases=cases, label="A2")


# ---------------------------------------------------------------- V: old xrpld == new xrpld
def first_diff(a, b, path=""):
    if type(a) != type(b):
        return path or "/", a, b
    if isinstance(a, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                return f"{path}/{k}", a.get(k, "<absent>"), b.get(k, "<absent>")
            d = first_diff(a[k], b[k], f"{path}/{k}")
            if d:
                return d
    elif isinstance(a, list):
        if len(a) != len(b):
            return f"{path}[len]", len(a), len(b)
        for i, (x, y) in enumerate(zip(a, b)):
            d = first_diff(x, y, f"{path}[{i}]")
            if d:
                return d
    elif a != b:
        return path or "/", a, b
    return None


# What the router reads in an answer: a difference here can change routing or paging.
ROUTER_PATHS = ("/ledger_index", "/ledger_hash", "/validated", "/marker", "/transactions",
                "/meta", "/meta_blob", "/info/complete_ledgers", "/info/validated_ledger", "/error", "/status")


def sec_V():
    """Old vs new xrpld on the same ledgers: OLD_URL and NEW_URL (default: range 1's two replicas)."""
    old = os.environ.get("OLD_URL", R1[0])
    new = os.environ.get("NEW_URL", R1[1])
    setup()
    section(f"V. old xrpld {old} vs new xrpld {new}, same ledgers (range 1)")
    vo = rpc(old, "server_info", {})["info"]["build_version"]
    vn = rpc(new, "server_info", {})["info"]["build_version"]
    info(f"versions: old {vo}, new {vn}")
    cases = full_cases("R1")
    # plus the methods with history: account_tx and tx by hash
    S = samples("R1")
    lo, hi = GR["R1"]
    for a, _ in rnd.sample(S["acct"], 4):
        for api in (1, 2):
            for binary in (False, True):
                cases.append(("account_tx", {"account": a, "ledger_index_min": lo, "ledger_index_max": hi,
                                             "limit": 20, "api_version": api, "binary": binary}))
    for h, at, i in rnd.sample(S["tx"], 4):
        cases += [("tx", {"transaction": h}), ("tx", {"transaction": h, "binary": True}),
                  ("tx", {"ctid": ctid_of(at, i)})]
    diffs = collections.defaultdict(list)
    n = 0
    for m, p in cases:
        for api in (1, 2):
            p2 = {"api_version": api, **p}
            a = norm(rpc(old, m, p2))
            b = norm(rpc(new, m, p2))
            n += 1
            d = first_diff(a, b)
            if d:
                diffs[(m, d[0].split("[")[0])].append((api, p, d))
    router_hit = {k for k in diffs if any(k[1].startswith(r) for r in ROUTER_PATHS)}
    info(f"{n} requests compared, {sum(len(v) for v in diffs.values())} differ, in {len(diffs)} (method, field) groups")
    for (m, path), ex in sorted(diffs.items()):
        api, p, d = ex[0]
        mark = "ROUTER-READ " if (m, path) in router_hit else ""
        info(f"{mark}{m} {path}: {len(ex)}x, e.g. api v{api} {json.dumps(p)[:120]}: old={json.dumps(d[1])[:100]} new={json.dumps(d[2])[:100]}")
    check("no difference between the versions in a field the router reads", not router_hit,
          ", ".join(f"{m} {p}" for m, p in sorted(router_hit)))


def ctid_of(led, idx, net=0):
    return f"{(0xC << 60) | (led << 32) | (idx << 16) | net:016X}"

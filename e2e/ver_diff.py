#!/usr/bin/env python3
"""What changed in xrpld's client API between two source trees, and what of it the router must look at.

usage: ver_diff.py OLD_SRC NEW_SRC

Reports
- methods added / removed / changed role (the handler table)
- JSON field names added / removed (jss.h)
- RPC source files changed, with the ones the router depends on marked
- new field names that look like they select a ledger (the one change that can break routing)
"""
import difflib
import os
import re
import sys

# Code whose behaviour the router relies on: ledger selection, account_tx paging, tx lookup,
# server_info's complete_ledgers / validated_ledger, and the limits the router mirrors.
ROUTER_READS = [
    "AccountTx", "Tx.cpp", "LedgerHandler", "RPCHelpers", "RPCLedgerHelpers", "ServerInfo",
    "Tuning.h", "Handler.cpp", "RPCHandler", "ServerHandler", "Role.cpp", "CTID",
]
LEDGER_WORDS = re.compile(r"ledger_(index|hash|seq|sequence)|^ledger$|_ledger$|^ledger_", re.I)


def find(root, name):
    for d, _, files in os.walk(root):
        if "/.build" in d or "/.git" in d:
            continue
        if name in files:
            return os.path.join(d, name)
    return None


def handlers(root):
    """method -> role, from xrpld's handler table."""
    p = find(root, "Handler.cpp")
    text = open(p).read() if p else ""
    # Method names may be string literals or constants from MethodNames.h (newer versions).
    consts = {}
    mn = find(root, "MethodNames.h")
    if mn:
        for c, v in re.findall(r'(k\w+)\s*\{\s*"([^"]+)"\s*\}', open(mn).read()):
            consts[c] = v
    out = {}
    # Table entries: positional `{"name", byRef(...), Role::X` or designated `.name = …, .role = Role::X`.
    for m in re.finditer(r'\{\s*"([a-z_]+)"\s*,\s*byRef\([^)]*\)\s*,\s*Role::([A-Z_]+)', text):
        out[m.group(1)] = m.group(2)
    for m in re.finditer(r'\.name\s*=\s*(?:"([a-z_]+)"|(?:\w+::)*(k\w+))(.*?)\.role\s*=\s*Role::([A-Z_]+)', text, re.S):
        name = m.group(1) or consts.get(m.group(2), m.group(2))
        out[name] = m.group(4)
    return out, p


def jss(root):
    p = find(root, "jss.h")
    text = open(p).read() if p else ""
    names = set(re.findall(r"^\s*JSS\(\s*([A-Za-z0-9_]+)\s*\)", text, re.M))
    names |= set(re.findall(r'^\s*JSS_\w*\(\s*\w+\s*,\s*"([^"]+)"', text, re.M))
    return names, p


def rpc_files(root):
    out = {}
    for d, _, files in os.walk(root):
        if "/.build" in d or "/.git" in d or "/test" in d:
            continue
        if not re.search(r"/rpc(/|$)", d) and not any(f.startswith(("Tuning", "jss")) for f in files):
            continue
        for f in files:
            if f.endswith((".cpp", ".h")):
                full = os.path.join(d, f)
                out[os.path.relpath(full, root)] = full
    return out


def main(old, new):
    ho, _ = handlers(old)
    hn, _ = handlers(new)
    print(f"# xrpld API diff\n\nold: {old}\nnew: {new}\n")
    print("## Methods (handler table)\n")
    added = sorted(set(hn) - set(ho))
    removed = sorted(set(ho) - set(hn))
    role = sorted(m for m in set(ho) & set(hn) if ho[m] != hn[m])
    print(f"- added ({len(added)}): {', '.join(added) or 'none'}")
    print(f"- removed ({len(removed)}): {', '.join(removed) or 'none'}")
    print(f"- role changed ({len(role)}): " + (", ".join(f"{m} {ho[m]}->{hn[m]}" for m in role) or "none"))
    print(f"- old {len(ho)} methods, new {len(hn)}\n")
    jo, _ = jss(old)
    jn, _ = jss(new)
    ja, jr = sorted(jn - jo), sorted(jo - jn)
    print("## JSON field names (jss.h)\n")
    print(f"- added ({len(ja)}): {', '.join(ja) or 'none'}")
    print(f"- removed ({len(jr)}): {', '.join(jr) or 'none'}")
    flag = [n for n in ja if LEDGER_WORDS.search(n)]
    print(f"- **added names that may select a ledger: {', '.join(flag) or 'none'}**\n")
    fo, fn = rpc_files(old), rpc_files(new)
    print("## RPC source files\n")
    changed = []
    for rel in sorted(set(fo) | set(fn)):
        a = open(fo[rel]).read().splitlines() if rel in fo else []
        b = open(fn[rel]).read().splitlines() if rel in fn else []
        if a == b:
            continue
        n = sum(1 for l in difflib.unified_diff(a, b, lineterm="", n=0) if l[:1] in "+-" and l[:3] not in ("+++", "---"))
        state = "added" if rel not in fo else "removed" if rel not in fn else f"{n} lines"
        mark = any(k in rel for k in ROUTER_READS)
        changed.append((mark, rel, state))
    for mark, rel, state in sorted(changed, key=lambda x: (not x[0], x[1])):
        print(f"- {'**ROUTER DEPENDS** ' if mark else ''}{rel}: {state}")
    print(f"\n{len(changed)} files changed, {sum(1 for c in changed if c[0])} of them ones the router depends on.")
    print("\nReview every **ROUTER DEPENDS** file and every flagged field before deploying the new version.")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])

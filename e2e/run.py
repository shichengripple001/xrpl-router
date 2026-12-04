#!/usr/bin/env python3
"""Run sections of the end-to-end tests (see TESTPLAN.md).

usage: run.py all | SECTION [SECTION ...]
  A routing   B paging   C account_tx   D lookups by hash   E pass-through   F WebSocket streams
  G two live nodes   H failures   I permissions and limits   J cache   K load
  A2 generated requests   V old xrpld == new xrpld   G2 restart of a live node (run it last)  G3 a live node freezes and returns  K2 soak (SOAK_SECS)  H2 slow replica, replicas that disagree (needs ops/proxy.py)
'all' is A-K. Environment: RT (router), SEED (sample), R1_NODES, OLD_URL / NEW_URL (for V).
"""
import os
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def main(want):
    import framework, gen, sec_history, sec_live, sec_routing
    sections = {"A": sec_routing.sec_A, "B": sec_history.sec_B, "C": sec_history.sec_C, "D": sec_history.sec_D,
                "E": sec_live.sec_E, "F": sec_live.sec_F, "G": sec_live.sec_G, "G2": sec_live.sec_G2, "G3": sec_live.sec_G3, "H2": sec_live.sec_H2, "K2": sec_live.sec_K2,
                "H": sec_live.sec_H, "I": sec_live.sec_I, "J": sec_live.sec_J, "K": sec_live.sec_K,
                "A2": gen.sec_A2, "V": gen.sec_V}
    if want == ["all"]:
        want = ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K"]
    unknown = [k for k in want if k not in sections]
    if unknown:
        sys.exit(f"unknown section(s): {' '.join(unknown)}\n{__doc__}")
    for k in want:
        t0 = time.time()
        try:
            sections[k]()
        except Exception:
            framework.check(f"section {k} ran to the end", False, "CRASH")
            traceback.print_exc(file=sys.stdout)
        print(f"--- section {k} took {time.time() - t0:.0f}s", flush=True)
    tot = {}
    for sec, name, ok in framework.RES:
        t = tot.setdefault(sec.split(".")[0], [0, 0])
        t[0] += ok
        t[1] += 1
    passed, total = sum(a for a, _ in tot.values()), sum(b for _, b in tot.values())
    print("\nSUMMARY " + ", ".join(f"{k}: {a}/{b}" for k, (a, b) in sorted(tot.items())) + f"   total {passed}/{total}")
    for sec, name, ok in framework.RES:
        if not ok:
            print("FAILED " + sec + " | " + name)
    return 0 if passed == total else 1


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1:]))

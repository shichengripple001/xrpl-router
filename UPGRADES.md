# Upgrading xrpld behind the router

The router passes almost everything through to xrpld untouched, so most xrpld changes need nothing
from it. It depends on a small set of xrpld behaviours; this is how to check them for a new version.

## What the router depends on

| Behaviour | Where it matters | In the public docs? |
|---|---|---|
| A request names its ledger with `ledger_index` / `ledger_hash` | Choosing the node group | Yes |
| `server_info`: `complete_ledgers`, `validated_ledger.seq`, `server_state` | Health and what each node holds | Yes |
| `account_tx` marker = `{ledger, seq}` of the first row **not** returned; resuming starts with that row; a marker that names no row gives an empty page | Joining pages across node groups | No: the docs leave the marker's meaning undefined on purpose |
| `account_tx` page for an ordinary client: at least 10 rows, at most 200 | Knowing when a page is full | No: "the server is not required to honor this value" |
| Each `account_tx` row gives its ledger and its transaction index (`meta.TransactionIndex`, or the first field of binary `meta` / `meta_blob`) | Building a marker at a group boundary | Fields yes, the binary layout no |
| A CTID holds the ledger sequence in bits 32–59 | `tx` by CTID goes to one group | Yes |
| Errors `lgrNotFound`, `txnNotFound` | Searching the groups by hash | Yes |
| An administrator method on an ordinary port: bare HTTP 403 | Passed on as `noPermission` | Not found |
| A client over its load limit: bare HTTP 503 "Server is overloaded", `warning: load` before it | Passed on as `slowDown`, no retry | Yes |
| Load is charged to the `X-Forwarded-For` address when the caller is a `secure_gateway` | Per-client limits through the router | Not found |
| Malformed JSON and a JSON array: HTTP 400 | Passed through | Partly |
| `--archive --ledger N --force_ledger_present_range A,B` starts a range node on an imported database | Range nodes | Our patch |

The two that are not specified (`account_tx` marker and limits) have been stable for years and every
paging client relies on them, so a change is unlikely; the check is cheap.

## For each new xrpld release (about an hour)

1. **Contract check**, against the new binary on a copy of a range database (never the only copy):

   ```
   python3 e2e/contract.py http://NEW-NODE:PORT/ --throttle
   ```

   About 25 real queries that check every row of the table above. `e2e/ops/swap_to.sh` restarts a
   range node on another binary and records the database files before and after.
2. **End-to-end suite once, with the new version in the mix**: `python3 e2e/run.py all` and `A2`
   through a router whose range group runs the new version, then (when the release runs on mainnet)
   with a live node on it. Optional: `run.py V` lists every difference between the old and the new
   version on the same ledgers.
3. **Read the release's section of xrpld's `API-CHANGELOG.md`.**

All clean: upgrade the range nodes first (one replica at a time), then the live nodes.
Run step 2 again after an amendment activates on mainnet: that is when ledger contents change, and
nodes still on a version without the amendment stop serving.

## Dry run: 3.4.1 → develop 3.5.0-b0 (2026-12-03)

| Step | Result |
|---|---|
| Contract check on 3.4.1 (live node, two range nodes) and on 3.5.0-b0 (range node) | holds on all |
| Range node restarted on 3.5.0-b0 on its own database | ready in 171 s, 27.2 GB (3.4.1: about 28 GB); database file sizes unchanged |
| Old vs new on the same ledgers, 742 requests | 0 differences |
| Source: method table and field names (`e2e/ver_diff.py`) | 70 methods in both, none added or removed, no role change; 3 new field names, none selecting a ledger |
| Suite (A, B, C, D, A2) through a router with one replica of a group on each version (the state during a rolling upgrade) | 1,128 checks, all pass |
| Suite (A, B, C, D, A2) through a router with a whole group on the new version, checked against that node | 1,122 checks, all pass |

A live node on develop could not be tested: develop is amendment-blocked on mainnet.

## Tools

- `e2e/contract.py` — the contract check.
- `e2e/run.py` — the suite (`TESTPLAN.md`).
- `e2e/ver_diff.py OLD_SRC NEW_SRC` — methods and field names that differ between two source trees
  (a report; it depends on xrpld's source layout).
- `e2e/probe_methods.py BINARY NODE_URL` — the methods a built xrpld accepts, found by asking a
  running node about every name in the binary (no dependence on the source layout).

# Router end-to-end test plan

Goal: prove that every request a client can send, over JSON-RPC and over WebSocket, gets the same
answer through the router as from one xrpld that holds all the ledgers involved, and that the router
fails safely (an error, never a wrong or silently incomplete answer).

## Reference ("oracle")

A router answer is compared with an answer from a real xrpld, never with s2 (Clio, different marker).

| Ledgers asked about | Reference |
|---|---|
| Inside one range group | A node of that group, asked directly over HTTP |
| Range group → live boundary | The live node, while it still holds the range's ledgers (it must keep them) |
| Across two range groups | Each group asked directly, results joined by the test (stitching is exactly what the router must do) |
| Errors | xrpld's own error for the same request (`lgrNotFound`, `txnNotFound`, `actNotFound`, `invalidParams`, `unknownCmd`…) |

Comparison drops only `warnings`, `request`, `id`, `type`, `status` wrapper fields.
Every case runs with `api_version` 1 and 2, and where the method has it, `binary` true and false.

## Topology

The tests need range groups with these properties, and two live nodes. The addresses of a deployment
go in `e2e/topology.json` (not in git; `e2e/topology.example.json` shows the shape).

| Group | What it is for |
|---|---|
| R1 | Two replicas of the same ledgers: failover, replicas that disagree, old-vs-new version comparison |
| R2 | A group with a hole before and after it: gap cases |
| R3, R4 | Adjacent to each other, and R4 adjacent to the live window: range → range and range → live with no hole |
| Live A, B | Two live nodes. The main router uses B only, so the R4 → live boundary is exact; a second router uses A and B for the live-failover cases. A is also the reference for R3, R4 and the live window, because it holds those ledgers too |

Every node runs a stable xrpld release (range nodes with the `--archive` patch). The reference is
always a node's ordinary port: an admin port skips xrpld's limit clamping and load limits.

## Running

On a machine that reaches every node (the tests block ports with iptables and restart a router, so run
them as root on the router's test machine):

```
cd e2e
python3 run.py all            # sections A-K
python3 run.py A2             # generated requests (every parameter variant, from real ledgers)
python3 run.py G2             # restarts live node A: run it last
python3 contract.py NODE_URL [--throttle]   # the xrpld behaviour the router depends on, on one node
OLD_URL=... NEW_URL=... python3 run.py V    # old xrpld == new xrpld on the same ledgers
```

`RT=` chooses the router, `SEED=` the random sample (default 7, so a run repeats exactly),
`R1_NODES=` the replicas used as R1's reference. Each test request carries its own
`X-Forwarded-For` address, as separate clients would: xrpld charges load per client address.
Run one section group at a time on a router: B, D, I and J count the requests each node received, and
another run's traffic through the same router breaks those counts.

**Gate and report.** A failed check in A, B, C, D, E, J, A2, V or `contract.py` is a wrong answer and
blocks a release. F, G, H, I and K depend on timing and load; they pass or fail too, but read their
numbers (latency, memory, connections) as a report.

## Results (2026-12-03, router as restructured that day, xrpld 3.4.1 on every node)

| Section | Checks | Result |
|---|---|---|
| A. Routing by ledger, every ledger-scoped method, HTTP + WS, api v1 + v2 | 137 | pass |
| B. Paging markers other than `account_tx` | 86 | pass |
| C. `account_tx` | 518 | pass |
| D. Lookups by hash | 304 | pass |
| E. Live-only and pass-through | 80 | pass |
| F. WebSocket streams, 300 clients, slow client | 21 | pass |
| G. Two live nodes | 6 | pass |
| H. Failures (replica down mid-walk, group down, router restart under load) | 8 | pass |
| I. Permissions, client address, per-client load limit | 56 | pass |
| J. Cache | 6 | pass |
| K. Overhead and connections | 2 | pass |
| **A–K** | **1,224** | **all pass** |
| A2. Generated requests: 1,728 requests, 20 methods, 5 groups, 4 variants each | 96 | pass |
| `contract.py` on a live node, a range node, and both versions below | all | pass |
| V. xrpld 3.4.1 vs 3.5.0-b0 on the same ledgers: 742 requests | 1 | pass, 0 differences |

Numbers from K: the router adds 0.2–1.5 ms to a request (p50 1.3 ms through the router vs 2.2 ms
direct on one run: within noise), throughput with 32 clients 2,733 req/s through the router vs 2,755
direct; 3,000 WebSocket connections with 1,000 subscribed all get the ledger stream; router memory
about 0.5 GB after 26,000 heavy cached answers with `immutable_mb = 256`, about 1.2 GB with 3,000
connections.

Not run yet: G2 (restart of a live node), a live node that lags (SIGSTOP), a slow range node (tc
delay), replicas that report different ledgers, a soak of several hours, two routers behind a load
balancer, old mainnet ledgers, and L (replay of real traffic: needs request logs).

### What the tests found

In the router (all fixed, each with a test):
- A node's "503 Server is overloaded" for a client over its load limit was reported as `noNetwork`
  and retried on other replicas; it is now xrpld's `slowDown`, final.
- A body the router cannot read (bad JSON, a batch array, no `method`) got the router's own answer;
  it now goes to a live node unread and the client gets xrpld's exact status and body.
- The router stopped at about 500 WebSocket clients (two sockets per client, soft limit 1024); it
  now raises its open-files limit at start.
- A WebSocket client whose one connection attempt to a live node timed out was dropped; three rounds
  now.
- The cache held parsed answers several times larger than the size it counted (2.6 GB with
  `immutable_mb = 256`); it now holds the JSON text.
- In api v2 binary mode an `account_tx` page ending exactly at a group boundary failed (`meta_blob`
  was not read). Found by review, not by the tests; a test now covers it.

In the deployment:
- With `trust_forwarded_for` off every client shares one xrpld load budget, and once xrpld refuses
  that address the router's own health polls keep it refused. Behind a load balancer it must be on.
- Live xrpld nodes need a high open-files limit too (one connection per WebSocket client).

## Cases

Each line runs over HTTP **and** over WebSocket (WS through one router connection, interleaved with
an active `ledger` subscription so routed replies and stream messages share the socket).

### A. Routing by ledger, every ledger-scoped method
For each method below: a random ledger in range 1, in range 2, in the live window; the first and last
ledger of each group; one ledger either side of each gap; ledger given as number, numeric string,
`ledger_hash`, `validated`, `closed`, `current`, nothing.

`account_info`, `account_lines`, `account_objects` (with `type` filter), `account_offers`,
`account_channels`, `account_currencies`, `account_nfts`, `gateway_balances`, `noripple_check`,
`deposit_authorized`, `ledger` (plain, `transactions`, `expand`, `owner_funds`), `ledger_entry`
(each selector type), `ledger_data`, `book_offers`, `book_changes`, `amm_info`, `nft_buy_offers`,
`nft_sell_offers`, `get_aggregate_price`, `vault_info`, `transaction_entry`, `ripple_path_find`
(with `ledger_index`).

Expected: identical to the reference; `lgrNotFound` in a gap; invalid ledger values give xrpld's own
`invalidParams`.

### B. Paging markers other than `account_tx`
Walk to the end, limit 10 and 200, in range 1, range 2 and live: `account_lines`, `account_objects`,
`account_offers`, `account_channels`, `account_nfts`, `ledger_data` (whole state of a ledger, at
least 50k entries), `book_offers`, `nft_buy_offers`. Each page names the same numeric ledger.
Expected: the same rows in the same order as the reference walk; every page goes to the same group.

### C. `account_tx`
For 5 accounts busy at each boundary and 5 quiet ones:
- inside one group; range → live; range → range (no gap); range → gap → range
- `ledger_index_min/max` = `-1/-1` (whole history), `-1/N`, `N/-1`, single `ledger_index`, `ledger_hash`
- `forward` true/false; limit 1, 10, 13, 200, 400, above 400 (clamped)
- a page ending **exactly** on every boundary (router builds the marker)
- resume with a marker taken from the reference node (markers are interchangeable)
- `binary` true with `api_version` 1 **and 2** (v2 binary rows carry `meta_blob`, not `meta`)
- `api_version` 2 JSON rows (`tx_json`, `hash`, `ledger_index` at the row level)
- account with no transactions; account that does not exist (`actNotFound`)

Expected: the joined rows equal the reference; never a skipped ledger: a page reaching a gap answers
`lgrNotFound`.

### D. Lookups by hash
- `tx` by hash for one transaction in each group, plus one only the live node has
- `tx` unknown everywhere → `txnNotFound`; with `min_ledger`/`max_ledger` → `searched_all` as xrpld
- `tx` by `ctid` in each group; malformed hash/ctid → xrpld's error
- `ledger` by hash in each group; unknown hash → `lgrNotFound`
- repeat each lookup: the second answer comes from the location cache and is identical
- `binary` and `api_version` 2 variants

### E. Live-only and pass-through
`submit` (a malformed blob and a well-formed but unfunded one: the error must be xrpld's, the router
must not retry `submit`), `submit_multisigned`, `fee`, `server_info`, `server_state`,
`ledger_current`, `ledger_closed`, `ping`, `random`, `server_definitions`, `feature` (non-admin form),
`version`, `manifest`, `path_find` (WS), an unknown method (`unknownCmd` from xrpld), malformed JSON,
a JSON array (batch) body (HTTP).

Expected: same as asking the live node, including xrpld's HTTP 400 for malformed JSON and for a
batch array (xrpld has no batch requests).

### F. WebSocket specifics
- every stream: `ledger`, `transactions`, `transactions_proposed`, `validations`, `manifests`,
  `book_changes`, `server`, `consensus`, `accounts`, `accounts_proposed`, `books` (with `snapshot`
  and `both`) — the same messages as a client connected to the live node directly, over 5 minutes
- history requests while subscribed: each reply carries the client's `id`, nothing from the stream is
  lost or reordered
- 64 concurrent routed requests on one socket, then 65+ → `slowDown` for the extra ones
- 500 simultaneous clients, each subscribed to 10 accounts, for 10 minutes: no message lost
  (compare with a direct connection to the live node for 20 of them)
- a client that stops reading: the router does not grow its memory; xrpld drops the slow client
- the client's live node restarted: the client socket is closed, it reconnects and resubscribes
- `account_history_tx_stream`: works for the live window; documented as not covering ranges

### G. Multiple live nodes (needs a second live node)
- `validated` (HTTP) never names a ledger one live node lacks: alternate nodes for 10k requests
- one live node falls behind or is stopped: no errors, requests move to the other
- live window start follows `online_delete` on the live nodes (`live_first` moves; no request goes to
  a live node for a ledger it deleted)

### H. Failure handling
- a range replica stopped mid-walk of `account_tx` / `ledger_data`: the walk finishes on the other
  replica with the same rows
- every replica of a group down: requests for it fail with an error (`noNetwork`), others unaffected;
  `/status` shows the group down, not as a gap
- a range node answering slowly (tc delay 5 s): the router times out and retries the other replica
- a range node restarted with a **different** range: routing follows its new `complete_ledgers`
  within one poll; replicas that disagree → the group serves only the intersection
- router restarted under load: HTTP clients see connection errors only during the restart; WS
  clients reconnect
- all 3 range nodes rolled one at a time under mixed HTTP+WS load: zero errors (HTTP done; add WS)

### I. Permissions and limits
- every administrator method over HTTP and WS → `noPermission`, and no node is asked (node counters)
- `X-Forwarded-For`: the live node and a range node see the client's address (in their debug log),
  with `trust_forwarded_for` on and off
- one client over xrpld's per-IP limit gets `slowDown` / `tooBusy`; another client at the same time is
  unaffected (xrpld charges per forwarded IP)

### J. Cache
- the same historic request twice: identical, second from cache (node counter unchanged)
- same request with `api_version` 1 vs 2, `binary` true vs false: different cache entries
- `current`/`closed`/open-ledger requests are never cached; `validated` answered with an explicit
  ledger is cached under that number
- cache size limit: fill beyond `immutable_mb`, RSS stays bounded

### K. Load and overhead
- router latency overhead vs direct node, p50/p99, 200 req/s mixed history load
- WS: 5k idle connections + 1k subscribed on one router; CPU and memory
- one router replica behind an NLB: health check on `/status`, idle timeout above client ping

### A2. Generated requests
`e2e/gen.py` samples real accounts, books, AMMs, NFTs and ledger objects from each group's ledgers and
builds every parameter variant of every ledger-scoped method (each `account_objects` type, each
`ledger_entry` selector, limits at and past the edges, binary forms, `ledger_data` types and a marker
resume, peer and destination filters, bad input). Router == reference node, HTTP and WS, api v1 and v2.

### V. Old xrpld == new xrpld
The generated requests, `account_tx` in its four row formats and `tx` by hash and CTID, sent to two
xrpld versions that hold the same ledgers (R1's two replicas). Every difference is listed; one in a
field the router reads fails.

### L. Replay of real traffic
Take a sample of real Clio request logs (methods and parameters only), replay them against the
router and against s2/Clio, and diff. Expect known Clio differences (marker off by one, Clio-only
methods, `nft_*`); every other difference is a bug in one of the two.

## Exit criteria

- A–K and A2 pass over HTTP and WS, api v1 and v2, against stable-release xrpld on every node (done)
- H passes with zero wrong answers (errors are allowed only where the case says so) (done)
- K numbers recorded (done); the cases listed under "Not run yet"; L differences explained

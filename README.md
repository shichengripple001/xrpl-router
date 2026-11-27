# xrpl-router

A request router for serving XRP Ledger history from stock `xrpld` nodes.

The router sits in front of two kinds of `xrpld` node:

- **Live nodes**: normal peer-to-peer `xrpld`, keeping recent history. They serve the newest ledgers,
  requests that name no ledger, and `submit`, `subscribe` and path finding.
- **Range nodes**: `xrpld` started with `--archive` on a fixed, already-imported range of ledgers.
  Each range node group serves one slice of history.

Clients see one JSON-RPC and WebSocket endpoint with the normal `xrpld` API.

```
cargo build --release
./target/release/xrpl-router --config router.toml     # see router.example.toml
curl localhost:5006/status                            # what the router sees: nodes, ranges, gaps
```

## What the router does

It is a transparent proxy. It reads each request's method and ledger, answers only what a live node
cannot, and passes everything else straight through, so xrpld's own answers, limits and permissions
apply. It needs no method table: a method xrpld adds later just works.

| Request | Handling |
|---|---|
| A ledger in the live window, or no ledger, `current`, `closed` | A live node |
| A ledger older than the live window | The range group whose nodes report holding it |
| `validated` (HTTP) | Rewritten to the newest ledger every healthy live node has, so two nodes never disagree |
| `ledger_hash` | The live nodes are asked, then every range at once; the answer is remembered |
| A ledger no node holds | `lgrNotFound`; the hole is listed under `gaps` in `/status` |
| `account_tx` | Walks the node groups newest to oldest (or oldest to newest with `forward`), fills `limit`, and pages with xrpld's own `marker`. A page that reaches a hole answers `lgrNotFound` instead of skipping it |
| `tx` by hash | Live nodes first, then every range at once; the group that has it is remembered. A `ctid` names its ledger, so only that group is asked |
| `ping`, `server_info`, `server_state`, `fee`, `ledger_current`, `ledger_closed` | Answered by the router, refreshed once per `cache.ttl_ms` |
| `nft_info`, `nfts_by_issuer`, `nft_history` | NFT service, if configured |
| xrpld's administrator-only methods (`stop`, `log_level`, `peers`, `get_counts`, …) and the ones that take a secret key (`sign`, `sign_for`, `channel_authorize`) | Refused by the router with `noPermission`; no node is asked |
| Everything else (`submit`, `subscribe`, `path_find`, …) | A live node, untouched. `submit` is never retried on another node |

Answers about a validated ledger, and `tx` answers, never change, so they are kept in memory (size
limit `cache.immutable_mb`). The open ledger is never cached.

**What a range group holds is not configured.** The router reads each node's `complete_ledgers`; a
group holds what all its nodes hold. Appending a chunk and restarting the replicas one at a time
changes the routing by itself.

### `account_tx`

xrpld's marker is `{ledger, seq}` of the first row *not* returned, and it resumes only at a row that
exists, so the router never invents one. It uses the marker a node returns. When a node group ends
exactly at the limit, it reads the first row of the next group and builds the marker from it.
Binary mode is handled too (the `TransactionIndex` is read from the metadata blob). `limit` is
clamped to xrpld's 10..=400 for an ordinary client so the router knows the page size.

### WebSocket

Each client gets one upstream connection to a live node, and messages go both ways untouched.
Subscriptions of every kind (`ledger`, `transactions`, `accounts`, `books`, `path_find`, …) are the
node's business. The router answers a message itself only when a live node cannot (the same rules as
the table above, for example `account_tx`, or `account_info` at an old ledger), and replies in
xrpld's WebSocket format. At most 64 such requests per client are in flight; the rest get `slowDown`.
If the client's node goes away, its subscriptions are gone, so the client is closed and reconnects.
A slow client never makes the router queue its stream: it stops reading from the node until the
client catches up, and the node applies its own slow-client rule.

### Permissions and limits

The router is an **ordinary client** of the nodes, not an administrator. On every xrpld, list the
router's address (or subnet) under `secure_gateway`, and do not list it under `admin`:

```
[port_rpc]
port = 51234
ip = 0.0.0.0
protocol = http,ws
admin = 127.0.0.1
secure_gateway = 10.0.1.0/24      # the routers
```

The router sends the client's address in `X-Forwarded-For`, so xrpld enforces its own per-client
limits, `tooBusy` and permissions exactly as for a direct client. xrpld refuses an administrator's
command to an ordinary client with a bare HTTP 403; the router passes that on as `noPermission`.
It also refuses administrator-only methods itself, so a node that lists the router under `admin` by
mistake still cannot be stopped through it. Set `trust_forwarded_for = true`
only behind a load balancer: the client address is then the last `X-Forwarded-For` entry, the one the
balancer added.

## Running it

Two or more routers behind an NLB or ALB. They keep no state that matters; a WebSocket client is
pinned to one router and reconnects if it restarts. Raise the file limit for many connections and set
the balancer's idle timeout above the clients' ping interval.

- **Range nodes**: `xrpld --archive --ledger <last> --force_ledger_present_range <first>,<last>` on a
  database loaded from the archive chunks, `log_level` at `warning`. `--archive` is the small patch
  that gives such a node a multi-threaded job queue (stock `--standalone` has one thread).
- **Live nodes**: stock stable `xrpld`, with `online_delete` keeping at least two chunks of history, so
  no ledger is missed between a new chunk being published and the range being added.

## Tests

```
cargo test        # a fake xrpld with xrpld's account_tx paging rules; no network needed
```

The tests cover routing by ledger and by what the nodes report, the live/range overlap, a gap,
`account_tx` paging newest-first and oldest-first across three node groups (including a group that
ends exactly at the limit and a page that reaches a hole), `tx` and `ledger_hash` lookups, caching,
failover, the client address reaching the nodes, and the WebSocket proxy (pass-through, routing of
history requests, closing when the node goes away).

## Limits

- **Not yet run against full-size range nodes** or a stable-release `--archive` build.
- `s2.ripple.com` is a Clio server, so its paging marker differs from xrpld's by one; the router's
  marker handling follows xrpld's source and the fake node.
- No TLS, authentication or rate limiting of its own: terminate TLS at the load balancer. Upstream
  `wss://` is not supported.
- `account_history_tx_stream` only covers what a live node holds.
- WebSocket capacity of a live node (connections and subscriptions) is not measured yet.
- `path_find` over WebSocket and the NFT service are not provided by the router.

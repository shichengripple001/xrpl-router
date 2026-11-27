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

| Request | Handling |
|---|---|
| Ledger-scoped methods (`account_info`, `book_offers`, `amm_info`, `account_lines`, `ledger`, `ledger_entry`, …) | Reads `ledger_index` / `ledger_hash`, sends the request to the live nodes or the range that holds that ledger, body unchanged |
| `validated` | Rewritten to the explicit ledger number the router knows (the newest ledger every healthy live node has), so a client never sees time go backwards between two nodes |
| No ledger, `current`, `closed` | Live nodes |
| `ledger_hash` | The live nodes are asked, then every range at once; the answer is remembered |
| A ledger that no node group holds | `lgrNotFound`; the hole is listed under `gaps` in `/status` |
| `account_tx` | Walks the node groups newest to oldest (or oldest to newest with `forward`), fills `limit`, and pages with xrpld's own `marker` |
| `tx` by hash | Live nodes first, then every range at once; the group that has it is remembered. A `ctid` names its ledger, so only that group is asked |
| `ping` | Answered by the router |
| `server_info`, `server_state`, `fee`, `ledger_current`, `ledger_closed` | Fetched once, reused for `cache.ttl_ms` |
| `submit`, `simulate`, `ripple_path_find`, `feature`, `manifest`, … | Live nodes. `submit` is never retried on another node |
| `nft_info`, `nfts_by_issuer`, `nft_history` | NFT service, if configured |
| Anything else | `unknownCmd` |

Answers about a validated ledger, and `tx` answers, never change, so they are kept in memory (size
limit `cache.immutable_mb`). The open ledger is never cached.

### `account_tx`

xrpld's marker is `{ledger, seq}` of the first row *not* returned, and it resumes only at a row that
exists, so the router never invents one. It uses the marker a node returns. When a node group ends
exactly at the limit, it reads the first row of the next group and builds the marker from it.
Binary mode is handled too (the `TransactionIndex` is read from the metadata blob).

### WebSocket

Ordinary commands are routed like HTTP ones and answered in xrpld's WebSocket format. For
`subscribe`:

- the streams `ledger`, `transactions`, `server`, `validations`, `manifests` and `consensus` use one
  upstream subscription per stream, copied to every client;
- `accounts`, `accounts_proposed` and `books` get a private upstream connection for that client. If
  it drops, the client's socket is closed so it can reconnect and subscribe again;
- other streams (`peer_status`, …) are refused.

### What the router protects

The router connects to the nodes as an unlimited client (an `admin` address, or a `secure_gateway`
with `X-Forwarded-For`), because xrpld would otherwise throttle the router's single address. So it
applies xrpld's limits for ordinary clients itself:

- `limit` is validated and clamped as xrpld does for `account_tx`, `account_lines`,
  `account_objects`, `account_offers`, `account_channels`, `book_offers`, `noripple_check`,
  `account_nfts`, `nft_*_offers`, and `ledger_data` (one page);
- `ledger` with `full` or `accounts`, and `feature` with `vetoed`, are refused;
- `submit` accepts only a signed `tx_blob`, never a secret or `tx_json`;
- only the methods in the table above are forwarded; admin methods are `unknownCmd`.

## Node setup

- **Range nodes**: `xrpld --archive --ledger <last> --force_ledger_present_range <first>,<last>` on a
  database loaded from the archive chunks, with `log_level` at `warning`. `--archive` is the small
  patch that gives such a node a multi-threaded job queue (stock `--standalone` has one thread).
- **Live nodes**: stock `xrpld`, with `online_delete` keeping at least two chunks of history, so no
  ledger is missed between a new chunk being published and the range being added.
- Both: allow the router's address as `admin` (or list it under `secure_gateway`) on the RPC port,
  and serve HTTP and WebSocket (`protocol = http,ws`) if clients use `subscribe`.
- A range node is healthy only if its `complete_ledgers` covers its configured range.

## Tests

```
cargo test        # a fake xrpld with xrpld's account_tx paging rules; no network needed
```

The tests cover routing by ledger, the live/range overlap, a gap, `account_tx` paging newest-first and
oldest-first across three node groups (including a group that ends exactly at the limit), `tx` and
`ledger_hash` lookups, caching, the guards, failover, and the WebSocket fan-out.

It was also run against the public `s2.ripple.com` split into artificial live and range segments, and
its `account_tx` paging, `account_info`, `account_lines`, `book_offers`, `ledger`, `tx` and
`ledger_hash` answers matched s2's own.

## Limits

- **Not yet run against real range nodes.** `s2` is a Clio server, so its paging marker differs from
  xrpld's by one; the router's marker handling follows xrpld's source and the fake node.
- No TLS, authentication or rate limiting: run it behind a load balancer. Upstream `wss://` is not
  supported.
- `book_changes`, `gateway_balances` and similar are passed through; very large answers are not
  streamed.
- WebSocket stream clients can miss messages while the router moves its upstream subscription to
  another node; the `ledger` stream carries the ledger number so a client can see the gap.
- `path_find` over WebSocket and the NFT service are not provided.

# Using Clio instead of xrpld behind the router

What would have to change for a Clio server to serve a **range group** or the **live window**, compared
with stock xrpld. Based on reading the code only, nothing tested:

- router: this repo
- xrpld: the `XRPLF/rippled` source
- Clio: the `XRPLF/clio` source at commit `58e17707` (2024-01-08), which is **old**. Re-check against a current
  Clio before building any of this.

## Summary

| Area | xrpld today | Clio | Work needed |
|---|---|---|---|
| Health and coverage (`server_info`) | `complete_ledgers`, `validated_ledger.seq/age`, `server_state` | same `complete_ledgers` and `validated_ledger`; no `server_state` | none: the router already accepts a missing state |
| Ledger-scoped reads (`account_info`, `ledger`, `book_offers`, …) | answered from the node's own ledgers | answered from its DB; asked for `current`/`closed` (or `queue`, `full`, `accounts`), Clio forwards to its own rippled | none for range use |
| `account_tx` paging marker | marker = first row **not** returned; resume **includes** it | marker = last row **returned** (+1 index going forward); resume **excludes** it | **yes**: translate markers at Clio groups (below) |
| `account_tx` limit | 10..400 (non-admin cap 200/page) | min 1, no 200 cap | router already sends its own page limit; check the row-count logic still holds |
| Client address and load limits | charged to `X-Forwarded-For` (`secure_gateway`) | DOS guard on the **socket** address only; no `X-Forwarded-For` | **yes**: see "Load limits" |
| Over-limit reply | HTTP 503, plain text `Server is overloaded` | HTTP 503, JSON body `{"error":"slowDown",…}` with no `result` | **small**: map it to `slowDown` too |
| Administrator methods | bare 403 → router `noPermission` | Clio's own admin check | none: the router refuses admin methods itself |
| `tx` by hash / ctid | `txnNotFound`, `searched_all` with min/max | same error and `searched_all` | none |
| WebSocket streams (live role) | all streams | `ledger`, `transactions`, `transactions_proposed`, `validations`, `manifests`, `book_changes`, accounts, books; **no** `server`, `consensus`, `peer_status` | live role: document or keep xrpld live nodes for those |
| `submit`, `fee`, `ledger_current`, `ledger_closed`, `server_definitions`, `manifest`, `ripple_path_find`, `channel_*` | answered by the node | proxied to Clio's own rippled | live role: works only through Clio's rippled |
| NFT methods (`nft_info`, `nfts_by_issuer`, `nft_history`) | not in xrpld | Clio only | already supported: point `[nft]` at Clio |

## 1. `account_tx` markers (must fix before mixing)

From the source:

- **xrpld** (`src/xrpld/app/rdb/backend/detail/Node.cpp`):
  - Fetches `limit + 1` rows. The marker is `{ledger, seq}` of the extra row, i.e. the first row not
    returned (lines ~1106, 1232-1237).
  - On resume, it drops rows until it hits an exact match on the marker. That row is **included** in
    the next page, both directions (lines ~1144-1146, 1216-1229).
  - If no row matches the marker exactly, the page comes back empty with no marker.
- **Clio** (`src/data/CassandraBackend.h` 149-165, `src/data/cassandra/Schema.h` 560, 573):
  - The marker is `{ledger, seq}` of the last row returned. Going forward it also adds one to the index
    (`++cursor->transactionIndex`).
  - On resume it uses strict `<` (backward) / `>` (forward), so the marker row is **excluded**.
  - It returns a marker whenever a page is full, even if no more rows exist.
  - Forward walks skip the row at `{L, i+1}` when it exists, because of the extra +1. That is a
    Clio-only bug that may be fixed in newer versions.
- Same shape in both: `seq` is the transaction's index within the ledger.

What happens if markers are swapped today:

| Marker from | Given to | Result |
|---|---|---|
| xrpld | Clio | the marker row is **skipped** |
| Clio, backward walk | xrpld | the marker row is **returned twice** |
| Clio, forward walk | xrpld | usually no exact match, so an **empty page with no marker**: the walk ends early |

That only happens where a walk crosses groups. With one kind of server, clients just give each server back
its own markers. In this router the crossing is real: at a group boundary the router builds the next
marker itself (`account_tx` in `src/router.rs`), and a client resumes on whichever group holds the
marker's ledger.

The fix is for the router to always give clients xrpld-style markers and translate inside a Clio group:

1. **Config:** add a per-group setting, e.g. `kind = "clio"` on `[[range]]` (or on `[live]`).
2. **Asking a Clio group for a page:** request `limit + 1` rows. Return `limit`, and build the marker
   from the extra row. That is xrpld's rule, so the marker is valid on xrpld too.
3. **Resuming in a Clio group from marker `{L, i}`:** send Clio `{L, i+1}` when walking backward and
   `{L, i-1}` when walking forward. Clio's strict comparison then includes `{L, i}`. Forward with
   `i = 0` needs care: use `{L-1, max}`, or check how Clio compares across ledgers. This also avoids
   Clio's own forward skip.
4. **When Clio returns a marker with no more rows:** handle it the same as a group that ran out
   (go on to the next group).
5. **Limits:** keep counting rows as the router does now. Clio has no 200-row cap, so the router must
   pass the page size it wants and not rely on the node's clamp.

Rough size: 50–100 lines in `account_tx`, plus tests that walk across an xrpld ↔ Clio boundary in both
directions with a page ending exactly on it. Other marker-paged methods (`account_lines`,
`account_objects`, `account_offers`, `account_channels`, `account_nfts`, `ledger_data`, `book_offers`,
`nft_*_offers`) never cross groups: the router sends a request for one ledger to one group, and a
marker always goes back to the same group. So they need no translation, as long as a request for one
ledger can't land on a Clio node one time and an xrpld node the next.

## 2. Load limits and the client's address

- **xrpld:** the router sends `X-Forwarded-For`, and xrpld (`secure_gateway`) charges load to that
  address. Each client has its own budget; a heavy one gets 503 and others are unaffected. This was
  tested in section I.
- **Clio (2024-01 code):** the DOS guard and admin check use the socket address
  (`src/web/Server.h:127`, `remote_endpoint()`). There is no `X-Forwarded-For` handling. Behind the
  router every client would share the router's address and budget, so one heavy client would throttle
  everyone (the same failure seen in this test before `trust_forwarded_for` was on).
- **Options:**
  - Whitelist the router in Clio's `dos_guard`, and have the router do its own per-client limiting.
    That is new code: a per-IP token bucket in front of Clio groups.
  - Or use a Clio version that trusts a proxy's forwarded address, if one exists. Check current Clio.

## 3. Over-limit reply

Clio answers an over-limit HTTP client with 503 and a **JSON** body that has no `result`
(`src/web/impl/HttpBase.h` ~232). The router's node call (`call` in `src/nodes.rs`) treats a parsed
body without `result` as a broken node. That gives `noNetwork` plus a retry. It must also map this to
`slowDown`, final with no retry, as is now done for xrpld's plain-text 503.

## 4. Live role (Clio as a live node)

- **Freshness:** Clio follows its own rippled through ETL, so it is a few seconds behind the network.
  `validated` would be rewritten to the minimum across live nodes, as it is today, so a lagging Clio
  only delays new ledgers.
- **WebSocket pass-through:** the router pins each client socket to one live node and forwards its
  stream messages. With a Clio live node, the `server`, `consensus` and `peer_status` streams are not
  available.
- **`submit` and the other proxied methods** go through Clio to its rippled. That works, but adds a
  hop and depends on that rippled.
- **Recommendation:** keep xrpld as the live nodes and use Clio only for range groups and NFT methods.
  That avoids all of the above.

## 5. Unchanged

- Routing by ledger and the gap / `lgrNotFound` handling work as they are: they use `complete_ledgers`
  and the requested ledger only.
- The router already refuses administrator methods itself.
- The cache keys on the request.
- Health polling accepts Clio's `server_info`: no `server_state` is fine for range nodes, and live
  nodes accept an empty state too.

## To check before building

- **Current Clio's marker code:** the January 2024 checkout may be out of date.
- **Whether current Clio trusts `X-Forwarded-For` from a proxy.**
- **Clio's `account_tx` maximum page size** in its config.
- **Clio's `server_info` `complete_ledgers`** when its DB has holes: one interval or several?

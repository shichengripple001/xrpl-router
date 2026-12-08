# Router test results and capacity

What was tested on the POC machines, what the router handled, and how many live nodes mainnet traffic
needs. The test plan is in [TESTPLAN.md](TESTPLAN.md); how to replay traffic is in
[e2e/README.md](e2e/README.md).

## Failure tests

All pass (`e2e/run.py`, scripts in `e2e/sec_live.py` and `e2e/contract.py`).

| Test | What happens | Result |
|---|---|---|
| G2 | A live node is restarted while clients are subscribed | Passes: router marks it down, serves from the others, takes it back when it returns |
| G3 | A live node is frozen (SIGSTOP) then resumed | Marked unhealthy, no client errors, `validated` never goes back, node rejoins |
| H2 | A range replica answers slowly; two replicas hold different ranges | Passes: the router serves only the ledgers both replicas hold |
| Throttle | One client sends far more than xrpld allows | xrpld's own 503 / `slowDown` reaches that client only, others are unaffected (needs `trust_forwarded_for`) |
| K2 | 10-minute soak under mixed load | Passes: no errors |

Bugs these tests found and fixed: `validated` could go back when a live node came back behind
(now a non-decreasing floor); a stray `"method"` among the params made xrpld answer `unknownCmd`
where Clio ignores it (the router now drops it).

## Real traffic replay

20,000 requests taken from Clio's request logs on mainnet (Grafana Loki) were replayed against the
router and, for the comparison, against a reference node.

- Answers match the reference; the only differences are overload answers (`tooBusy`) at high rates.
- Mix: 84% of requests name no ledger or `validated` / `current`. Of those that name a ledger, 91%
  fall in the live window and 9% are older (spread over about 16,000 different ledgers).
- Method mix: `account_info` 14%, `ping` 13%, `ledger` 13%, `nft_sell_offers` 11%, `account_tx` 8%,
  `book_offers` 8%, `amm_info` 7.5%. 43% of `account_tx` calls are unbounded.
- At low rate the router adds little: median about 1 ms, mean 11.9 ms through the router against
  7.9 ms direct.

## Capacity of one live node

One live node (i4i.2xlarge, 8 CPUs, NuDB) with the router and the replay client on a separate machine
in the same region, replaying the sample above at a fixed rate:

| Load | Median | p99 | Mean | `tooBusy` |
|---|---|---|---|---|
| 990 req/s | 1 ms | 390 ms | 21 ms | none |
| 1,975 req/s | 1 ms | 450 ms | 31 ms | 49 of 118k (0.04%) |
| 2,960 req/s | 43 ms | 1,050 ms | 87 ms | 524 (0.3%) |
| 3,950 req/s | 85 ms | 1,150 ms | 124 ms | 1,272 (0.5%) |

A node holds about 2,000 req/s with a 1 ms median. Beyond that, requests queue. The node never
failed or got stuck and the router made no errors of its own.

### Nodes needed for mainnet

Prometheus shows the Clio read-only hosts together serving about 4,250 req/s. At about 2,000 req/s
per node that is **3 live nodes, 4 to survive the loss of one.**

This is a projection, not a measurement. Only one live node could be tested at a time, and:

- the replay plays one sample three times, so repeated requests were cache hits; real traffic has
  fewer repeats, so a real node may hold less than 2,000 req/s;
- the sample is two minutes of traffic;
- the Prometheus rate (4,253 req/s) is twice the rate counted in the logs (about 2,000 req/s); if the
  logs are right, fewer nodes are needed.

Clio hosts serve about 850 req/s each with `too_busy` at 0.00%. At that rate the test node had no
errors.

## Not done

- A test with several live nodes at once, behind a load balancer.
- Shadow traffic from mainnet, live, against the router.
- Comparing the content of answers for requests that name no ledger (84% of traffic).
- WebSocket at real scale.
- Translation of the `account_tx` marker: xrpld's marker names the first row not returned, Clio's
  names the last row returned. A client in the middle of paging when traffic moves from Clio to the
  router would get a page that starts one row off. New paging is not affected.
- NFT-only methods (`nft_info`, `nfts_by_issuer`, `nft_history`) need an NFT service behind the router.
- Old ledgers (older than the live window) need the full history imported into range nodes.

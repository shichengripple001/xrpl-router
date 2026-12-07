
## Replaying real traffic

`replay/pull_logs.py` pulls Clio request log lines (mainnet) from Grafana Loki into a JSONL file;
`replay/replay.py` sends them to the router at a chosen rate (`--scale`) and compares the answers of the requests that
name a ledger with a reference node. It never replays `submit`, `subscribe` or administrator methods. The request
files hold real account addresses: keep them out of the repository.

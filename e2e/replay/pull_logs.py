#!/usr/bin/env python3
"""Pull Clio request log lines from Grafana Loki into a JSONL file of {ts, host, ms, method, params (the request's fields as one object)}.

usage: pull_logs.py OUT.jsonl MINUTES [END_MINUTES_AGO]
Needs GRAFANA_URL and GRAFANA_API_KEY in the environment (read only queries; the key is never printed).
"""
import json, os, re, sys, time, urllib.parse, urllib.request

out, minutes = sys.argv[1], int(sys.argv[2])
end = time.time() - 60 * (int(sys.argv[3]) if len(sys.argv) > 3 else 0)
start = end - 60 * minutes
url = os.environ["GRAFANA_URL"].rstrip("/") + "/api/datasources/proxy/uid/grafanacloud-logs/loki/api/v1/query_range"
key = os.environ["GRAFANA_API_KEY"]
pat = re.compile(r"Request processing duration = (\d+) milliseconds\. request = (\{.*\})\s*$")
q = '{host=~"livenet-clio-.*"} |= "Request processing duration"'
cur_end = int(end * 1e9)
n = 0
with open(out, "w") as f:
    while cur_end > int(start * 1e9):
        qs = urllib.parse.urlencode({"query": q, "start": int(start * 1e9), "end": cur_end, "limit": 5000, "direction": "backward"})
        req = urllib.request.Request(url + "?" + qs, headers={"Authorization": "Bearer " + key})
        d = json.load(urllib.request.urlopen(req, timeout=120))
        rows = [(int(ts), line, s["stream"].get("host", "")) for s in d["data"]["result"] for ts, line in s["values"]]
        if not rows:
            break
        for ts, line, host in rows:
            m = pat.search(line)
            if not m:
                continue
            try:
                r = json.loads(m.group(2))
            except ValueError:
                continue
            # The request is logged as sent: {"method", "params": [{...}]} (HTTP) or {"command", ...fields} (WebSocket).
            method = r.get("method") or r.get("command")
            if isinstance(r.get("params"), list) and r["params"] and isinstance(r["params"][0], dict):
                params = r["params"][0]
            else:
                params = {k: v for k, v in r.items() if k not in ("method", "command", "params", "id", "jsonrpc")}
            f.write(json.dumps({"ts": ts, "host": host, "ms": int(m.group(1)), "method": method, "params": params}) + "\n")
            n += 1
        cur_end = min(ts for ts, _, _ in rows) - 1
        if len(rows) < 5000:
            break
print(f"{n} requests -> {out}")

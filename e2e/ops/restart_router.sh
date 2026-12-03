#!/bin/bash
# usage: restart_router.sh full|live|xff|all   (routers built from the repo, configs in /space/xrla-e2e/full)
W=/space/xrla-e2e/full
for n in ${1/all/full live xff}; do
  pkill -f "xrpl-router --config $W/router-$n.toml"; sleep 0.5
  nohup $W/xrpl-router --config $W/router-$n.toml > $W/router-$n.log 2>&1 &
done
for n in ${1/all/full live xff}; do
  p=$(grep listen $W/router-$n.toml | grep -o '[0-9]*"' | tr -d '"')
  for i in $(seq 1 40); do curl -s -m1 http://127.0.0.1:$p/status >/dev/null && break; sleep 0.5; done
done
echo restarted $1

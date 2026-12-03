#!/bin/bash
# Start range nodes R3 and R4 on the test machine from the imported databases; gateway port for the router, admin port for the tests.
set -u
W=/space/xrla-e2e/r34; X=/space/xrla-live/stable/xrpld; ARCH=${ARCH:-$X}; L=$W/start.log; : > $L; log(){ echo "$(date +%T) $*" >> $L; }
start(){ # n first last gw admin
  n=$1; first=$2; last=$3; gw=$4; ad=$5
  cat > $W/r$n/xrpld.cfg <<CFG
[server]
port_rpc_gw
port_admin

[port_rpc_gw]
port = $gw
ip = 127.0.0.1
protocol = http,ws
secure_gateway = 127.0.0.1

[port_admin]
port = $ad
ip = 127.0.0.1
protocol = http
admin = 127.0.0.1

[node_size]
huge

[node_db]
type=NuDB
path=$W/r$n/db/nudb

[database_path]
$W/r$n/db

[debug_logfile]
$W/r$n/debug.log

[rpc_startup]
{ "command": "log_level", "severity": "warning" }

[ssl_verify]
0
CFG
  t0=$(date +%s)
  nohup $ARCH --conf $W/r$n/xrpld.cfg --archive --ledger $last --force_ledger_present_range $first,$last > $W/r$n/out.log 2>&1 & echo $! > $W/r$n/pid
  for i in $(seq 1 240); do curl -s -m3 -d '{"method":"server_info"}' http://127.0.0.1:$ad | grep -q complete_ledgers && break; kill -0 $(cat $W/r$n/pid) 2>/dev/null || { log "r$n died"; tail -5 $W/r$n/out.log >> $L; return 1; }; sleep 3; done
  log "r$n ready after $(( $(date +%s)-t0 ))s rss $(ps -o rss= -p $(cat $W/r$n/pid) | awk '{printf "%.1fGB", $1/1048576}')"
  curl -s -d '{"method":"server_info"}' http://127.0.0.1:$ad | python3 -c "import sys,json; i=json.load(sys.stdin)['result']['info']; print('r$n', i['build_version'], i['complete_ledgers'], i['server_state'])" >> $L
}
start 3 108684001 108687000 51301 51311
start 4 108687001 108689537 51302 51312
echo start-done >> $L

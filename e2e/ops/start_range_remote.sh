#!/bin/bash
# A range node on another machine: port 51235 for the router, admin port 51311 local. Edit the ledgers below.
W=/space/xrla-range2; ROUTER_IP=${ROUTER_IP:?set ROUTER_IP to the address the router calls from}
cat > $W/xrpld.cfg <<CFG
[server]
port_rpc_gw
port_admin

[port_rpc_gw]
port = 51235
ip = 0.0.0.0
protocol = http,ws
secure_gateway = $ROUTER_IP

[port_admin]
port = 51311
ip = 127.0.0.1
protocol = http
admin = 127.0.0.1

[node_size]
huge

[node_db]
type=NuDB
path=$W/db/nudb

[database_path]
$W/db

[debug_logfile]
$W/debug.log

[rpc_startup]
{ "command": "log_level", "severity": "warning" }

[ssl_verify]
0
CFG
t0=$(date +%s)
nohup $W/xrpld --conf $W/xrpld.cfg --archive --ledger 108599769 --force_ledger_present_range 108598301,108599769 > $W/out.log 2>&1 & echo $! > $W/pid
for i in $(seq 1 300); do curl -s -m3 -d '{"method":"server_info"}' http://127.0.0.1:51311 | grep -q complete_ledgers && break; kill -0 $(cat $W/pid) 2>/dev/null || { echo died; tail -5 $W/out.log; exit 1; }; sleep 3; done
echo "ready after $(( $(date +%s)-t0 ))s rss $(ps -o rss= -p $(cat $W/pid) | awk '{printf "%.1fGB", $1/1048576}')"
curl -s -d '{"method":"server_info"}' http://127.0.0.1:51311 | python3 -c "import sys,json; i=json.load(sys.stdin)['result']['info']; print(i['build_version'], i['complete_ledgers'], i['server_state'])"

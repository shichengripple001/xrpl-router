#!/bin/bash
# usage (run ON the machine, e.g. through ssm.sh): ROUTER_IP=10.170.13.254 start_live_remote.sh
# Starts a mainnet live node (stable xrpld from packages.xrplf.org, own data dir /space/xrla-live) that only
# ROUTER_IP may use (ordinary port 51235, administrator port 5115 on 127.0.0.1; no WebSocket port: the machines' security groups
# open few ports, so the router reaches this node over HTTP only).
set -e
R=${ROUTER_IP:?set ROUTER_IP}
D=/space/xrla-live
mkdir -p $D/stable $D/db && cd $D
if [ ! -x stable/root/usr/bin/xrpld ]; then
  curl -fsSLo xrpld.deb https://packages.xrplf.org/repository/deb-stable/pool/x/xrpld/xrpld_3.4.1-2_amd64.deb
  dpkg-deb -x xrpld.deb stable/root && ln -sf $D/stable/root/usr/bin/xrpld stable/xrpld
fi
cat > validators.txt <<V
[validator_list_sites]
https://vl.ripple.com

[validator_list_keys]
ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734
V
cat > xrpld.cfg <<C
[server]
port_rpc_gw
port_admin
port_peer

[port_rpc_gw]
port = 51235
ip = 0.0.0.0
protocol = http
secure_gateway = $R

[port_admin]
port = 5115
ip = 127.0.0.1
protocol = http
admin = 127.0.0.1

[port_peer]
port = 51236
ip = 0.0.0.0
protocol = peer

[node_size]
medium

[node_db]
type=NuDB
path=$D/db/nudb
online_delete=20000
advisory_delete=1

[database_path]
$D/db

[debug_logfile]
$D/debug.log

[ips]
r.ripple.com 51235
sahyadri.isrdc.in 51235
hubs.xrpkuwait.com 51235
hub.xrpl-commons.org 51235

[validators_file]
$D/validators.txt

[rpc_startup]
{ "command": "log_level", "severity": "warning" }

[ssl_verify]
1
C
# only the router's network may reach the ordinary and WebSocket ports (instances have public addresses)
for p in 51235; do
  iptables -C INPUT -p tcp --dport $p -s 127.0.0.1 -j ACCEPT 2>/dev/null || iptables -I INPUT -p tcp --dport $p -s 127.0.0.1 -j ACCEPT
  iptables -C INPUT -p tcp --dport $p ! -s 10.170.0.0/16 -j DROP 2>/dev/null || iptables -A INPUT -p tcp --dport $p ! -s 10.170.0.0/16 -j DROP
done
pgrep -f "stable/xrpld --net --conf $D/xrpld.cfg" >/dev/null || { nohup $D/stable/xrpld --net --conf $D/xrpld.cfg > $D/out.log 2>&1 & echo $! > $D/pid; }
sleep 3; echo "started $(cat $D/pid)"

#!/bin/bash
# usage: swap_to.sh BINARY TAG   -- restart this range node (range 1, EBS db) on another xrpld binary
set -u
BIN=$1; TAG=$2; PORT=51235; CFG=xrpld-ebs.cfg; FIRST=107370001; LAST=107392700
W=/space/xrla-range; L=$W/swap-$TAG.log; : > $L; log(){ echo "$(date +%T) $*" >> $L; }
log "to: $($BIN --version | head -1)"
find /ebs-xrla/db -type f -printf '%s %TY-%Tm-%Td_%TH:%TM %p\n' | sort -k3 > $W/db-before-$TAG.txt
P=$(cat $W/pid); kill $P; for i in $(seq 1 150); do kill -0 $P 2>/dev/null || break; sleep 2; done
kill -0 $P 2>/dev/null && { kill -9 $P; sleep 3; }; log "old xrpld stopped"
t0=$(date +%s)
nohup $BIN --conf $W/$CFG --archive --ledger $LAST --force_ledger_present_range $FIRST,$LAST > $W/out-$TAG.log 2>&1 & echo $! > $W/pid
for i in $(seq 1 240); do curl -s -m3 -d '{"method":"server_info"}' http://127.0.0.1:$PORT | grep -q complete_ledgers && break; kill -0 $(cat $W/pid) 2>/dev/null || { log died; tail -5 $W/out-$TAG.log >> $L; exit 1; }; sleep 5; done
log "ready after $(( $(date +%s)-t0 ))s, rss $(ps -o rss= -p $(cat $W/pid) | awk '{printf "%.1fGB", $1/1048576}')"
curl -s -d '{"method":"server_info"}' http://127.0.0.1:$PORT | python3 -c "import sys,json; i=json.load(sys.stdin)['result']['info']; print(i['build_version'], i['complete_ledgers'], i['server_state'])" >> $L
find /ebs-xrla/db -type f -printf '%s %TY-%Tm-%Td_%TH:%TM %p\n' | sort -k3 > $W/db-after-$TAG.txt
echo swap-done >> $L

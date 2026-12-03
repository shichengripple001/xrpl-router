#!/bin/bash
# usage: upload.sh LOCAL REMOTE   (instance from SSM_I). Each 40000-char base64 chunk decodes on its own.
D=$(cd "$(dirname "$0")" && pwd); T=$(mktemp -d); base64 < "$1" | tr -d '\n' | split -b 40000 - $T/p.
op='>'
for f in $T/p.*; do
  out=$("$D/ssm.sh" "echo $(cat $f) | base64 -d $op $2; echo ok")
  echo "$out" | grep -q "^Success" || { echo "upload failed: $out"; exit 1; }
  op='>>'
done
rm -rf $T; echo "uploaded $(wc -c < "$1") bytes to $2"

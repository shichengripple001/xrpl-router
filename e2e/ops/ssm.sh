#!/bin/bash
# usage: SSM_PROFILE=<aws profile> SSM_I=<instance> [SSM_R=<region>] ssm.sh 'shell command'
# Runs a shell command on an instance through AWS Systems Manager; prints the status, then stdout.
P=${SSM_PROFILE:?set SSM_PROFILE to the AWS profile}; I=${SSM_I:?set SSM_I to the instance id}
CMD=$(python3 -c 'import json,sys;print(json.dumps({"commands":[sys.argv[1]]}))' "$1")
id=$(aws --profile $P --region ${SSM_R:-us-west-2} ssm send-command --instance-ids $I --document-name AWS-RunShellScript --parameters "$CMD" --query Command.CommandId --output text) || exit 1
for i in $(seq 1 60); do
  s=$(aws --profile $P --region ${SSM_R:-us-west-2} ssm get-command-invocation --command-id $id --instance-id $I --query Status --output text 2>/dev/null)
  case $s in Success|Failed|Cancelled|TimedOut) break;; esac; sleep 3
done
echo "$s"; aws --profile $P --region ${SSM_R:-us-west-2} ssm get-command-invocation --command-id $id --instance-id $I --query StandardOutputContent --output text

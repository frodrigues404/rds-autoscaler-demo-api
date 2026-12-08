#!/usr/bin/env bash
# Prints the instance class, status, Availability Zones, CPU and the state of
# the autoscaler scale-up alarm every INTERVAL seconds (default 15), and flags
# class changes and failovers. Needs the AWS CLI with credentials.
set -uo pipefail
export LC_ALL=C # decimal point in printf, whatever the user locale
cd "$(dirname "$0")/.."

[[ -f .env ]] || { echo "no .env: run 'make infra' first" >&2; exit 1; }
# .env is not sourced: DATABASE_URL has characters the shell would interpret.
id=$(grep '^DB_INSTANCE_ID=' .env | cut -d= -f2)
region=$(grep '^AWS_REGION=' .env | cut -d= -f2)
interval=${INTERVAL:-15}

minutes_ago() { date -u -d "-$1 minutes" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -v-"$1"M +%Y-%m-%dT%H:%M:%SZ; }

row='%-8s  %-16s %-12s %-11s %-11s %-16s %-5s %s\n'
# shellcheck disable=SC2059
printf "$row" time class status primary-az standby-az pending-class cpu autoscaler-scale-up
last_class="" last_az=""
while true; do
  now=$(date +%H:%M:%S)
  if ! inst=$(aws rds describe-db-instances --region "$region" --db-instance-identifier "$id" \
      --query 'DBInstances[0].[DBInstanceClass,DBInstanceStatus,AvailabilityZone,SecondaryAvailabilityZone,PendingModifiedValues.DBInstanceClass]' \
      --output text 2>&1); then
    echo "$now  describe-db-instances failed: $inst"
    sleep "$interval"
    continue
  fi
  read -r class status az standby pending <<<"$inst"

  cpu=$(aws cloudwatch get-metric-statistics --region "$region" \
    --namespace AWS/RDS --metric-name CPUUtilization \
    --dimensions Name=DBInstanceIdentifier,Value="$id" \
    --start-time "$(minutes_ago 5)" --end-time "$(minutes_ago 0)" \
    --period 60 --statistics Average \
    --query 'sort_by(Datapoints,&Timestamp)[-1].Average' --output text 2>/dev/null)
  if [[ "$cpu" =~ ^[0-9.]+$ ]]; then cpu=$(printf '%.0f%%' "$cpu"); else cpu="-"; fi

  alarm=$(aws cloudwatch describe-alarms --region "$region" \
    --alarm-names "rds-scheduler-$id-scale-up" --alarm-types CompositeAlarm \
    --query 'CompositeAlarms[0].StateValue' --output text 2>/dev/null)
  [[ "$alarm" =~ ^(OK|ALARM|INSUFFICIENT_DATA)$ ]] || alarm="(not deployed)"
  [[ "$pending" == "None" ]] && pending="-"

  # shellcheck disable=SC2059
  printf "$row" "$now" "$class" "$status" "$az" "$standby" "$pending" "$cpu" "$alarm"
  if [[ -n "$last_class" && "$class" != "$last_class" ]]; then echo ">>> CLASS CHANGED: $last_class -> $class"; fi
  if [[ -n "$last_az" && "$az" != "$last_az" ]]; then echo ">>> FAILOVER: primary moved from $last_az to $az"; fi
  last_class=$class last_az=$az
  sleep "$interval"
done

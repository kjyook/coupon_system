#!/bin/bash
set -eu
/etc/kafka/docker/run &
broker=$!
trap 'kill -TERM "$broker" 2>/dev/null || true' TERM INT
cli=/opt/kafka/bin/kafka-topics.sh
until "$cli" --bootstrap-server localhost:29092 --list >/dev/null 2>&1; do
  kill -0 "$broker" || exit 1
  sleep 1
done
for topic in coupon.issue.requests coupon.issue coupon.use coupon.issue.dlt coupon.use.dlt; do
  "$cli" --bootstrap-server localhost:29092 --create --if-not-exists --topic "$topic" \
    --partitions 2 --replication-factor 1 --config cleanup.policy=delete \
    --config retention.ms=-1 --config retention.bytes=-1 --config message.timestamp.type=LogAppendTime
  description=$("$cli" --bootstrap-server localhost:29092 --describe --topic "$topic")
  for setting in 'PartitionCount: 2' 'cleanup.policy=delete' 'retention.ms=-1' 'retention.bytes=-1' 'message.timestamp.type=LogAppendTime'; do
    if [[ "$description" != *"$setting"* ]]; then
      echo "Unexpected configuration for $topic ($setting)" >&2
      exit 1
    fi
  done
done
wait "$broker"

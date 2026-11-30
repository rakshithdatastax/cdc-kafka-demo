#!/usr/bin/env bash
set -euo pipefail

CTX=${CTX:-teleport-dev-dev.aws.astrastreaming-public-us-east-2-dataplane}
NS=pulsar-cdc-bench
PARTITIONS=${PARTITIONS:-4}
TOPIC_NS=public/default

bastion=$(kubectl --context "$CTX" -n "$NS" get pod -o name | grep bastion | head -1)
admin() { kubectl --context "$CTX" -n "$NS" exec "$bastion" -- bin/pulsar-admin --admin-url http://cdc-bench-broker.pulsar-cdc-bench:8080 "$@"; }

admin namespaces set-retention "$TOPIC_NS" --time 30m --size -1
admin namespaces set-message-ttl "$TOPIC_NS" --messageTTL 1800
admin namespaces set-persistence "$TOPIC_NS" --bookkeeper-ensemble 3 \
  --bookkeeper-write-quorum 3 --bookkeeper-ack-quorum 2 --ml-mark-delete-max-rate 0

for t in events-ks1.loadgen data-ks1.loadgen; do
  if [ "$PARTITIONS" -gt 1 ]; then
    admin topics create-partitioned-topic "persistent://$TOPIC_NS/$t" -p "$PARTITIONS"
  else
    admin topics create "persistent://$TOPIC_NS/$t"
  fi
done
admin topics list "$TOPIC_NS"

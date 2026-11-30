#!/usr/bin/env bash

set -euo pipefail

CTX=${CTX:-teleport-dev-dev.aws.astrastreaming-public-us-east-2-dataplane}
NS=pulsar-cdc-bench
PARTITIONS=${PARTITIONS:-4}
if [ "$PARTITIONS" -gt 1 ]; then SUB_TYPE=Failover; else SUB_TYPE=Key_Shared; fi
SOURCE_PARALLELISM=${SOURCE_PARALLELISM:-$PARTITIONS}

bastion=$(kubectl --context "$CTX" -n "$NS" get pod -o name | grep bastion | head -1)
admin() { kubectl --context "$CTX" -n "$NS" exec "$bastion" -- bin/pulsar-admin --admin-url http://cdc-bench-function.pulsar-cdc-bench:6750 "$@"; }

CASSANDRA_USERNAME=$(kubectl --context "$CTX" -n cassandra get secret dev-cassandra-superuser -o jsonpath='{.data.username}' | base64 -d)
CASSANDRA_PASSWORD=$(kubectl --context "$CTX" -n cassandra get secret dev-cassandra-superuser -o jsonpath='{.data.password}' | base64 -d)

admin sources create \
  --name cassandra-source-ks1-loadgen \
  --archive http://cdc-nar-server.pulsar-cdc-bench:8000/pulsar-cassandra-source-2.3.10.nar \
  --classname com.datastax.oss.pulsar.source.CassandraSource \
  --tenant public --namespace default \
  --destination-topic-name persistent://public/default/data-ks1.loadgen \
  --parallelism "$SOURCE_PARALLELISM" \
  --source-config "$(cat <<EOF
{
  "events.topic": "persistent://public/default/events-ks1.loadgen",
  "events.subscription.name": "cdc-bench-sub",
  "events.subscription.type": "$SUB_TYPE",
  "keyspace": "ks1",
  "table": "loadgen",
  "contactPoints": "dev-cassandra-dc1-service.cassandra.svc.cluster.local",
  "port": 9042,
  "loadBalancing.localDc": "dc1",
  "auth.provider": "PLAIN",
  "auth.username": "$CASSANDRA_USERNAME",
  "auth.password": "$CASSANDRA_PASSWORD"
}
EOF
)"

admin sinks create \
  --name opensearch-sink-ks1-loadgen \
  --archive http://cdc-nar-server.pulsar-cdc-bench:8000/pulsar-io-elastic-search-4.0.14.nar \
  --classname org.apache.pulsar.io.elasticsearch.ElasticSearchSink \
  --tenant public --namespace default \
  --inputs persistent://public/default/data-ks1.loadgen \
  --parallelism 1 \
  --sink-config '{
    "elasticSearchUrl": "http://opensearch-cluster-master.opensearch.svc.cluster.local:9200",
    "compatibilityMode": "OPENSEARCH",
    "indexName": "ks1-loadgen-pulsar",
    "schemaEnable": true,
    "keyIgnore": false,
    "nullValueAction": "DELETE",
    "malformedDocAction": "WARN"
  }'

admin sources status --name cassandra-source-ks1-loadgen
admin sinks status --name opensearch-sink-ks1-loadgen

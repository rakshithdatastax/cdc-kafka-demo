#!/usr/bin/env bash
set -euo pipefail

CTX=${CTX:-teleport-dev-dev.aws.astrastreaming-public-us-east-2-dataplane}
IMAGE=765730767431.dkr.ecr.us-east-2.amazonaws.com/datastax/cdc:master-acb6a9e-dse
AGENT=/agent-dse4-3.0.0-beta-all.jar
PULSAR_URL=pulsar://cdc-bench-broker.pulsar-cdc-bench.svc.cluster.local:6650
PODS=(dev-cassandra-dc1-rack1-sts-0 dev-cassandra-dc1-rack1-sts-1 dev-cassandra-dc1-rack1-sts-2)
ROLLOUT_TIMEOUT=${ROLLOUT_TIMEOUT:-2400}   # seconds for all 3 nodes
STUCK_AFTER=${STUCK_AFTER:-300}            # seconds without a pod restart before giving up

k() { kubectl --context "$CTX" "$@"; }
log() { echo "$(date -u +%T) $*"; }

ARGO_CHAIN=(applicationset/argocd-selfmanaged application/argocd
            applicationset/k8ssandra-operator application/k8ssandra-operator)

set_self_heal() {
  local obj patch
  for obj in "${ARGO_CHAIN[@]}"; do
    if [[ $obj == applicationset/* ]]; then
      patch="{\"spec\":{\"template\":{\"spec\":{\"syncPolicy\":{\"automated\":{\"selfHeal\":$1}}}}}}"
    else
      patch="{\"spec\":{\"syncPolicy\":{\"automated\":{\"selfHeal\":$1}}}}"
    fi
    k -n argocd patch "$obj" --type merge -p "$patch" >/dev/null
    log "$obj selfHeal=$1"
  done
}

require_self_heal_off() {
  local app heal
  for app in argocd k8ssandra-operator; do
    heal=$(k -n argocd get application "$app" -o jsonpath='{.spec.syncPolicy.automated.selfHeal}')
    if [ "$heal" = "true" ]; then echo "ArgoCD app $app still has selfHeal=true" >&2; exit 1; fi
  done
}

agent_of() {
  k -n cassandra exec "$1" -c cassandra -- sh -c 'ps -eo args | grep -o "agent-dse4[^ ]*"' 2>/dev/null | head -1
}

status() {
  local p
  for p in "${PODS[@]}"; do
    echo "$p  $(k -n cassandra get pod "$p" -o jsonpath='{.status.containerStatuses[?(@.name=="cassandra")].ready}' 2>/dev/null)  $(agent_of "$p" || true)"
  done
  echo "operator progress: $(k -n cassandra get cassandradatacenter dc1 -o jsonpath='{.status.cassandraOperatorProgress}')"
}

wait_for_rollout() {
  local want=$1 start last_change restarts prev="" now p done_count
  start=$(date +%s); last_change=$start
  while :; do
    now=$(date +%s)
    restarts=$(k -n cassandra get pods -l cassandra.datastax.com/datacenter=dc1 \
      -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid} {end}')
    [ "$restarts" != "$prev" ] && { prev=$restarts; last_change=$now; }

    done_count=0
    for p in "${PODS[@]}"; do
      if [ "$(k -n cassandra get pod "$p" -o jsonpath='{.status.containerStatuses[?(@.name=="cassandra")].ready}' 2>/dev/null)" = "true" ] \
         && agent_of "$p" | grep -q "platform=$want"; then
        done_count=$((done_count + 1))
      fi
    done
    log "$done_count/3 nodes ready on platform=$want"
    [ "$done_count" -eq 3 ] && return 0
    if [ $((now - last_change)) -ge "$STUCK_AFTER" ]; then
      echo "no pod restart for ${STUCK_AFTER}s; cass-operator is not rolling the nodes. Last operator errors:" >&2
      k -n cassandra logs deploy/k8ssandra-operator-cass-operator --since=10m 2>/dev/null \
        | grep -oE '"error": "[^"]*"' | sort | uniq -c | tail -5 >&2
      status; exit 1
    fi
    if [ $((now - start)) -ge "$ROLLOUT_TIMEOUT" ]; then
      echo "rollout did not finish in ${ROLLOUT_TIMEOUT}s" >&2; status; exit 1
    fi
    sleep 20
  done
}

verify() {
  local platform bastion
  status
  platform=$(agent_of "${PODS[0]}" | grep -o 'platform=[A-Z]*' | cut -d= -f2)
  if [ "$platform" = "PULSAR" ]; then
    bastion=$(k -n pulsar-cdc-bench get pod -o name | grep bastion | head -1)
    echo "events topic:"
    k -n pulsar-cdc-bench exec "$bastion" -- bin/pulsar-admin --admin-url http://cdc-bench-broker:8080 \
      topics stats persistent://public/default/events-ks1.loadgen 2>/dev/null | grep -E '"msgInCounter"|"msgBacklog"' || true
    echo "source:"
    k -n pulsar-cdc-bench exec "$bastion" -- bin/pulsar-admin --admin-url http://cdc-bench-function:6750 \
      sources status --name cassandra-source-ks1-loadgen 2>/dev/null | grep -E '"numRunning"|"numWritten"|"error"' || true
    index=ks1-loadgen-pulsar
  else
    index=ks1-loadgen
  fi
  echo "OpenSearch $index: $(k -n opensearch exec opensearch-cluster-master-0 -- curl -s "localhost:9200/$index/_count" 2>/dev/null)"
}

switch() {
  local want opt
  case "$1" in
    kafka)  want=KAFKA;  opt="-javaagent:$AGENT=platform=KAFKA,kafkaConfigFile=/etc/cassandra-cdc/cdc-kafka.conf,topicPrefix=events-" ;;
    # Short topic names resolve to persistent://public/default/events-<ks>.<table>.
    pulsar) want=PULSAR; opt="-javaagent:$AGENT=platform=PULSAR,pulsarServiceUrl=$PULSAR_URL,topicPrefix=events-" ;;
  esac
  local health
  health=$(k -n cassandra get cassandradatacenter dc1 -o jsonpath='{range .status.conditions[?(@.type=="Healthy")]}{.status}{end}')
  if [ "$health" != "True" ]; then
    echo "CassandraDatacenter dc1 is not Healthy (Healthy=${health:-unset}); fix the operator before switching." >&2
    exit 1
  fi

  set_self_heal false
  require_self_heal_off

  k -n cassandra patch k8ssandracluster dev-cassandra --type json -p "[
    {\"op\":\"replace\",\"path\":\"/spec/cassandra/serverImage\",\"value\":\"$IMAGE\"},
    {\"op\":\"replace\",\"path\":\"/spec/cassandra/datacenters/0/config/jvmOptions/additionalOptions/0\",\"value\":\"$opt\"}
  ]"
  log "patched K8ssandraCluster to platform=$want; nodes on the old platform keep sending there until they restart"

  wait_for_rollout "$want"
  log "all 3 nodes on platform=$want; start measuring from here"
  verify
}

case "${1:-}" in
  kafka|pulsar)  switch "$1" ;;
  status)        status ;;
  verify)        verify ;;
  pause-argocd)  set_self_heal false ;;
  resume-argocd) set_self_heal true ;;
  *) sed -n '11,17p' "$0" >&2; exit 1 ;;
esac

#!/usr/bin/env bash
# Switches the DSE CDC agent between Kafka and Pulsar on the public dataplane, then checks the
# whole pipeline end to end with the running loadgen:
#
#   loadgen -> DSE (ks1.loadgen) -> agent -> events-ks1.loadgen -> source -> data-ks1.loadgen
#           -> sink -> OpenSearch (ks1-loadgen for Kafka, ks1-loadgen-pulsar for Pulsar)
#
# Usage:
#   ./switch-platform.sh pulsar     switch the agent to Pulsar, then run the check
#   ./switch-platform.sh kafka      switch the agent to Kafka, then run the check
#   ./switch-platform.sh check      check the platform the agent is on now (no changes)
#
# The switch itself is k8s/pulsar-bench/40-dse-agent-switch.sh: it pauses ArgoCD self-heal on
# the k8ssandra-operator chain and does a rolling DSE restart.
#
# The check measures each stage over WINDOW seconds (default 30), then writes one probe row
# (id e2e-probe-<platform>-<epoch>, never touched by loadgen, which only uses pk-N ids), waits
# for it in OpenSearch, deletes it, and waits for the delete. Probe latency is one sample taken
# with pod clocks, so it is a smoke test, not the benchmark number.
set -uo pipefail

CTX=${CTX:-teleport-dev-dev.aws.astrastreaming-public-us-east-2-dataplane}
WINDOW=${WINDOW:-30}
PROBE_TIMEOUT=${PROBE_TIMEOUT:-120}
HERE=$(cd "$(dirname "$0")" && pwd)

k() { kubectl --context "$CTX" "$@"; }
log() { echo "$(date -u +%T) $*"; }

RESULTS=()
FAILED=0
result() {   # result <stage> <ok|FAIL> <detail>
  RESULTS+=("$(printf '%-28s %-4s %s' "$1" "$2" "$3")")
  [ "$2" = ok ] || FAILED=1
}

# --- probes for each component ------------------------------------------------------------

DSE_POD=dev-cassandra-dc1-rack1-sts-0
OS_POD=opensearch-cluster-master-0
BROKER_POD=dev-kafka-public-brokers-0

current_platform() {
  k -n cassandra exec "$DSE_POD" -c cassandra -- sh -c 'ps -eo args | grep -o "agent-dse4[^ ]*platform=[A-Z]*"' 2>/dev/null \
    | head -1 | sed 's/.*platform=//'
}

node_platforms() {
  local p
  for p in dev-cassandra-dc1-rack1-sts-0 dev-cassandra-dc1-rack1-sts-1 dev-cassandra-dc1-rack1-sts-2; do
    k -n cassandra exec "$p" -c cassandra -- sh -c 'ps -eo args | grep -o "platform=[A-Z]*"' 2>/dev/null | head -1 | cut -d= -f2
  done | tr '\n' ' '
}

bastion() { k -n pulsar-cdc-bench get pod -o name | grep bastion | head -1; }

kafka_end_offset() {   # sum of end offsets across partitions
  k -n kafka exec "$BROKER_POD" -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null \
    | awk -F: '{s+=$3} END{print s+0}'
}

pulsar_msg_in() {
  # -L: a broker that doesn't own the topic answers 307 to the one that does.
  k -n pulsar-cdc-bench exec "$BASTION" -- curl -sL -m 10 \
    "http://cdc-bench-broker:8080/admin/v2/persistent/public/default/$1/stats" 2>/dev/null \
    | python3 -I -c 'import json,sys
try: print(json.load(sys.stdin).get("msgInCounter",0))
except Exception: print(0)'
}

connect_state() {   # "<connector state> <task states>"
  k get --raw "/api/v1/namespaces/kafka/services/kafka-connect:8083/proxy/connectors/$1/status" 2>/dev/null \
    | python3 -I -c 'import json,sys
try:
  d=json.load(sys.stdin); print(d["connector"]["state"], ",".join(t["state"] for t in d["tasks"]) or "no-tasks")
except Exception: print("UNKNOWN")'
}

pulsar_fn_state() {   # pulsar_fn_state source|sink <name> -> "<running>/<instances> <first error>"
  k -n pulsar-cdc-bench exec "$BASTION" -- curl -s -m 20 \
    "http://cdc-bench-function:6750/admin/v3/$1/public/default/$2/status" 2>/dev/null \
    | python3 -I -c 'import json,sys
try:
  d=json.load(sys.stdin); errs=[i["status"].get("error") for i in d.get("instances",[]) if i["status"].get("error")]
  print("%s/%s %s" % (d.get("numRunning",0), d.get("numInstances",0), (errs[0][:120] if errs else "")))
except Exception: print("0/0 status-unavailable")'
}

os_index_total() {
  k -n opensearch exec "$OS_POD" -c opensearch -- curl -s "localhost:9200/$1/_stats/indexing" 2>/dev/null \
    | python3 -I -c 'import json,sys
try: print(json.load(sys.stdin)["_all"]["total"]["indexing"]["index_total"])
except Exception: print(0)'
}

cql() {   # runs one CQL statement as the superuser; prints the pod time (ms) once it returns
  local pw
  pw=$(k -n cassandra get secret dev-cassandra-superuser -o jsonpath='{.data.password}' | base64 -d)
  k -n cassandra exec "$DSE_POD" -c cassandra -- sh -c \
    'cqlsh -u dev-cassandra-superuser -p "$1" -e "CONSISTENCY QUORUM; $2" >/dev/null 2>&1 && date +%s%3N' _ "$pw" "$1"
}

wait_for_doc() {   # wait_for_doc <index> <id> true|false -> pod time (ms) when found / gone
  k -n opensearch exec "$OS_POD" -c opensearch -- sh -c '
    end=$(( $(date +%s) + $4 ))
    while [ "$(date +%s)" -lt "$end" ]; do
      case "$(curl -s "localhost:9200/$1/_doc/$2")" in *"\"found\":$3"*) date +%s%3N; exit 0 ;; esac
      sleep 0.2
    done
    exit 1' _ "$1" "$2" "$3" "$PROBE_TIMEOUT"
}

# --- the end-to-end check -------------------------------------------------------------------

check() {
  local platform other idx a b a2 b2 d id t0 t1 t2 t3 st
  BASTION=$(bastion)
  platform=$(current_platform)
  case "$platform" in
    KAFKA)  other=PULSAR; idx=ks1-loadgen ;;
    PULSAR) other=KAFKA;  idx=ks1-loadgen-pulsar ;;
    *) echo "could not read the agent platform from $DSE_POD" >&2; exit 1 ;;
  esac
  log "checking the $platform pipeline (window ${WINDOW}s, index $idx)"

  # 1. loadgen is writing
  st=$(k -n cassandra get deploy loadgen -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
  d=$(k -n cassandra logs deploy/loadgen --tail=1 2>/dev/null | grep -o 'actualUps=[0-9.]*' | cut -d= -f2)
  if [ "${st:-0}" -ge 1 ] && awk "BEGIN{exit !(${d:-0} > 0)}"; then
    result "loadgen" ok "ready, ${d} updates/s"
  else
    result "loadgen" FAIL "ready=${st:-0} actualUps=${d:-none}"
  fi

  # 2. every DSE node runs the agent on the same platform
  st=$(node_platforms)
  if [ "$(echo "$st" | tr ' ' '\n' | grep -c "^$platform$")" -eq 3 ]; then
    result "DSE agent (3 nodes)" ok "$st"
  else
    result "DSE agent (3 nodes)" FAIL "mixed or unreadable: $st"
  fi

  # 3-5. counters over the window: events in, data in, docs indexed (and the idle platform)
  if [ "$platform" = KAFKA ]; then
    a=$(kafka_end_offset events-ks1.loadgen); a2=$(kafka_end_offset data-ks1.loadgen)
    o1=$(pulsar_msg_in events-ks1.loadgen)
  else
    a=$(pulsar_msg_in events-ks1.loadgen); a2=$(pulsar_msg_in data-ks1.loadgen)
    o1=$(kafka_end_offset events-ks1.loadgen)
  fi
  i1=$(os_index_total "$idx")
  log "sampling for ${WINDOW}s..."
  sleep "$WINDOW"
  if [ "$platform" = KAFKA ]; then
    b=$(kafka_end_offset events-ks1.loadgen); b2=$(kafka_end_offset data-ks1.loadgen)
    o2=$(pulsar_msg_in events-ks1.loadgen)
  else
    b=$(pulsar_msg_in events-ks1.loadgen); b2=$(pulsar_msg_in data-ks1.loadgen)
    o2=$(kafka_end_offset events-ks1.loadgen)
  fi
  i2=$(os_index_total "$idx")

  d=$((b - a)); [ "$d" -gt 0 ] && result "agent -> events topic" ok "+$d msgs ($((d / WINDOW))/s)" \
                                || result "agent -> events topic" FAIL "no new events in ${WINDOW}s"
  d=$((o2 - o1)); [ "$d" -eq 0 ] && result "idle $other events topic" ok "no new events (clean switch)" \
                                 || result "idle $other events topic" FAIL "+$d msgs: some node still sends to $other"

  if [ "$platform" = KAFKA ]; then
    st=$(connect_state cassandra-source-ks1-loadgen)
  else
    st=$(pulsar_fn_state source cassandra-source-ks1-loadgen)
  fi
  d=$((b2 - a2))
  if [ "$d" -gt 0 ]; then result "source -> data topic" ok "+$d msgs; source $st"
  else result "source -> data topic" FAIL "no new data in ${WINDOW}s; source $st"; fi

  if [ "$platform" = KAFKA ]; then
    st=$(connect_state opensearch-sink-ks1-loadgen)
  else
    st=$(pulsar_fn_state sink opensearch-sink-ks1-loadgen)
  fi
  d=$((i2 - i1))
  if [ "$d" -gt 0 ]; then result "sink -> OpenSearch" ok "+$d index ops; sink $st"
  else result "sink -> OpenSearch" FAIL "no index ops in ${WINDOW}s; sink $st"; fi

  # 6. probe row: insert, wait for the doc, delete, wait for it to go
  id="e2e-probe-$(echo "$platform" | tr A-Z a-z)-$(date +%s)"
  log "probe $id: insert"
  local arrived=false
  t0=$(cql "INSERT INTO ks1.loadgen (id, c0) VALUES ('$id', 1);")
  if [ -z "$t0" ]; then
    result "probe insert -> doc" FAIL "CQL insert failed"
  elif t1=$(wait_for_doc "$idx" "$id" true 2>/dev/null); then
    result "probe insert -> doc" ok "$((t1 - t0)) ms"
    arrived=true
  else
    result "probe insert -> doc" FAIL "doc not in $idx after ${PROBE_TIMEOUT}s"
  fi
  # Always delete the probe row from Cassandra; only time the delete if the doc ever arrived.
  log "probe $id: delete"
  t2=$(cql "DELETE FROM ks1.loadgen WHERE id = '$id';")
  if [ -z "$t2" ]; then
    result "probe delete -> doc gone" FAIL "CQL delete failed"
  elif ! $arrived; then
    result "probe delete -> doc gone" FAIL "skipped: the insert never reached $idx"
  elif t3=$(wait_for_doc "$idx" "$id" false 2>/dev/null); then
    result "probe delete -> doc gone" ok "$((t3 - t2)) ms"
  else
    result "probe delete -> doc gone" FAIL "doc still in $idx after ${PROBE_TIMEOUT}s"
  fi

  echo
  echo "== $platform end-to-end =="
  printf '%s\n' "${RESULTS[@]}"
  [ "$FAILED" -eq 0 ] && echo "PASS" || echo "FAIL"
  return "$FAILED"
}

case "${1:-}" in
  kafka|pulsar)
    "$HERE/k8s/pulsar-bench/40-dse-agent-switch.sh" "$1" || exit 1
    # Give the agents a moment to connect and drain what queued in cdc_raw during the restart.
    sleep 30
    check ;;
  check) check ;;
  *) sed -n '8,12p' "$0" >&2; exit 1 ;;
esac

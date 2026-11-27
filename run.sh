#!/usr/bin/env bash
# Sets up every port-forward this app needs, pulls the Cassandra superuser
# password, runs the app in the foreground, and tears everything down on
# exit (Ctrl+C included).
#
# Kafka needs one port-forward PER BROKER POD, not one to the Service: each
# broker advertises itself as "<pod>.dev-kafka.kafka.svc.cluster.local:9092"
# (cluster-internal DNS), and once the client's initial bootstrap connection
# succeeds it tries to open DIRECT connections to that address for every
# subsequent partition fetch. A single svc/dev-kafka port-forward only
# tunnels the bootstrap call; those advertised names still fail to resolve
# locally, so results end up silently incomplete depending on which broker
# happens to lead which partition. Binding each broker's port-forward to
# its own loopback alias (127.0.0.2/.3/.4) and pointing /etc/hosts at them
# makes those advertised names resolve locally too. Traffic to 127.0.0.0/8
# routes to loopback with no setup on macOS/Linux, but macOS additionally
# refuses to let a process *bind a listener* to a loopback address other
# than 127.0.0.1 until that address is added as an interface alias -- see
# check_loopback_aliases below.
set -euo pipefail

# CLUSTER picks the dataplane: "datastax" (default) or "public" (CLUSTER=public ./run.sh).
# The two differ in Kafka broker pod names, the domain the brokers advertise, and the
# OpenSearch index the sink writes to; the app's defaults in application.yml match datastax.
CLUSTER="${CLUSTER:-datastax}"
case "$CLUSTER" in
    datastax)
        DEFAULT_CTX=teleport-dev-dev.aws.astrastreaming-datastax-us-east-2-dataplane
        KAFKA_BROKERS=(dev-kafka-0 dev-kafka-1 dev-kafka-2)
        KAFKA_BROKER_DOMAIN=dev-kafka.kafka.svc.cluster.local
        OPENSEARCH_INDEX=data-ks1.loadgen
        PULSAR_ENABLED=false
        ;;
    public)
        DEFAULT_CTX=teleport-dev-dev.aws.astrastreaming-public-us-east-2-dataplane
        # Strimzi KafkaNodePool "public-brokers"
        KAFKA_BROKERS=(dev-kafka-public-brokers-0 dev-kafka-public-brokers-1 dev-kafka-public-brokers-2)
        KAFKA_BROKER_DOMAIN=dev-kafka-kafka-brokers.kafka.svc
        # The sink's RegexRouter renames the topic to this index.
        OPENSEARCH_INDEX=ks1-loadgen
        # The Pulsar benchmark pipeline (k8s/pulsar-bench) lives here, in pulsar-cdc-bench.
        PULSAR_ENABLED=true
        ;;
    *)
        echo "Unknown CLUSTER '$CLUSTER' (expected datastax or public)" >&2
        exit 1
        ;;
esac
CTX="${CTX:-$DEFAULT_CTX}"
KAFKA_LOOPBACK_IPS=(127.0.0.2 127.0.0.3 127.0.0.4)
# Cassandra needs the same per-pod treatment as Kafka above, for the same reason: a single
# svc/dev-cassandra-dc1-service forward only tunnels the initial contact. The driver then
# discovers the other 2 nodes via system.peers using their real in-cluster pod IPs and tries to
# open direct connections to those -- which aren't routable locally, producing a constant stream
# of NotYetConnectedException retries and added latency on any query touching more than one
# token range. PortForwardAddressTranslator (in the app) maps each pod's real IP to the matching
# loopback alias below; reusing Kafka's 127.0.0.2/.3/.4 aliases is fine since the ports differ.
CASSANDRA_PODS=(dev-cassandra-dc1-rack1-sts-0 dev-cassandra-dc1-rack1-sts-1 dev-cassandra-dc1-rack1-sts-2)
CASSANDRA_LOOPBACK_IPS=(127.0.0.2 127.0.0.3 127.0.0.4)

check_hosts_entries() {
    local missing=()
    for broker in "${KAFKA_BROKERS[@]}"; do
        local fqdn="${broker}.${KAFKA_BROKER_DOMAIN}"
        if ! grep -q "$fqdn" /etc/hosts 2>/dev/null; then
            missing+=("$fqdn")
        fi
    done
    if [ "${#missing[@]}" -gt 0 ]; then
        echo "Missing /etc/hosts entries for the Kafka brokers' advertised names." >&2
        echo "Add these lines to /etc/hosts (needs sudo), then re-run:" >&2
        echo "" >&2
        for i in "${!KAFKA_BROKERS[@]}"; do
            echo "  ${KAFKA_LOOPBACK_IPS[$i]}  ${KAFKA_BROKERS[$i]}.${KAFKA_BROKER_DOMAIN}" >&2
        done
        echo "" >&2
        echo "One-liner:" >&2
        printf "  sudo sh -c 'cat >> /etc/hosts <<EOF\n" >&2
        for i in "${!KAFKA_BROKERS[@]}"; do
            echo "${KAFKA_LOOPBACK_IPS[$i]}  ${KAFKA_BROKERS[$i]}.${KAFKA_BROKER_DOMAIN}" >&2
        done
        printf "EOF'\n" >&2
        exit 1
    fi
}

check_loopback_aliases() {
    if [ "$(uname)" != "Darwin" ]; then
        return 0
    fi
    local missing=()
    for ip in "${KAFKA_LOOPBACK_IPS[@]}"; do
        if ! ifconfig lo0 | grep -q "inet $ip "; then
            missing+=("$ip")
        fi
    done
    if [ "${#missing[@]}" -gt 0 ]; then
        echo "Missing loopback aliases on lo0 for: ${missing[*]}" >&2
        echo "macOS won't let a process bind a listener to a 127.0.0.0/8 address" >&2
        echo "other than 127.0.0.1 until it's added as an interface alias. Run:" >&2
        echo "" >&2
        for ip in "${missing[@]}"; do
            echo "  sudo ifconfig lo0 alias $ip up" >&2
        done
        echo "" >&2
        echo "(These reset on reboot, not persistent -- re-run if you restart your Mac.)" >&2
        exit 1
    fi
}

PF_PIDS=()

cleanup() {
    echo ""
    echo "Stopping port-forwards..."
    for pid in "${PF_PIDS[@]+"${PF_PIDS[@]}"}"; do
        # Stop the restart loop first, then the kubectl it was waiting on.
        local children
        children=$(pgrep -P "$pid" 2>/dev/null || true)
        kill "$pid" >/dev/null 2>&1 || true
        [ -n "$children" ] && kill $children >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT INT TERM

# kubectl port-forward binds to one pod, even when given a Service, and exits once that pod
# goes away (a Connect restart, a DSE rolling restart, a Pulsar worker restart). Each forward
# runs in a loop so it reconnects to the replacement pod instead of staying dead until run.sh
# is restarted.
start_port_forward() {
    local namespace="$1" target="$2" ports="$3" label="$4" address="${5:-}"
    local addr_flag=()
    if [ -n "$address" ]; then
        addr_flag=(--address "$address")
    fi
    (
        while true; do
            kubectl --context "$CTX" -n "$namespace" port-forward "${addr_flag[@]+"${addr_flag[@]}"}" "$target" "$ports"
            echo "$(date +%T) port-forward exited; reconnecting in 2s"
            sleep 2
        done
    ) > "/tmp/cdc-kafka-demo-pf-${label}.log" 2>&1 &
    PF_PIDS+=("$!")
}

wait_for_port() {
    local address="$1" port="$2" label="$3"
    for _ in $(seq 1 30); do
        if nc -z "$address" "$port" >/dev/null 2>&1; then
            echo "  $label ready on $address:$port"
            return 0
        fi
        sleep 1
    done
    echo "  $label did not come up on $address:$port in time -- check /tmp/cdc-kafka-demo-pf-*.log" >&2
    exit 1
}

check_hosts_entries
check_loopback_aliases

echo "Starting port-forwards against $CTX..."
for i in "${!CASSANDRA_PODS[@]}"; do
    start_port_forward cassandra "pod/${CASSANDRA_PODS[$i]}" 9042:9042 "cassandra-${i}" "${CASSANDRA_LOOPBACK_IPS[$i]}"
done
start_port_forward kafka svc/schema-registry 8080:8080 schema-registry
start_port_forward kafka svc/kafka-connect 8083:8083 kafka-connect
start_port_forward opensearch svc/opensearch-cluster-master 9200:9200 opensearch
# Grafana (kube-prometheus-stack, already deployed cluster-wide -- not owned by this demo).
# Serves port 80 internally; see the "CDC for Cassandra -- E2E Pipeline Health" dashboard,
# backed by kminion (namespace kafka) exporting Kafka consumer-lag/throughput metrics.
start_port_forward monitoring svc/kube-prometheus-stack-grafana 3000:80 grafana
if [ "$PULSAR_ENABLED" = true ]; then
    # Broker admin API, one local port per broker pod (8181-8183): a topic call answers 307 to
    # the broker that owns the topic, by pod name, and the app follows it to that pod's forward
    # (demo.pulsar.broker-admin-urls). REST needs no loopback aliases, unlike Kafka above.
    for i in 0 1 2; do
        start_port_forward pulsar-cdc-bench "pod/cdc-bench-broker-$i" "818$((i + 1)):8080" "pulsar-broker-$i"
    done
    # Functions worker: status of the Cassandra source and the OpenSearch sink.
    start_port_forward pulsar-cdc-bench svc/cdc-bench-function 6750:6750 pulsar-functions
fi
for i in "${!KAFKA_BROKERS[@]}"; do
    start_port_forward kafka "pod/${KAFKA_BROKERS[$i]}" 9092:9092 "kafka-${i}" "${KAFKA_LOOPBACK_IPS[$i]}"
done

for i in "${!CASSANDRA_PODS[@]}"; do
    wait_for_port "${CASSANDRA_LOOPBACK_IPS[$i]}" 9042 "Cassandra ${CASSANDRA_PODS[$i]}"
done
wait_for_port localhost 8080 "Schema registry"
wait_for_port localhost 8083 "Kafka Connect"
wait_for_port localhost 9200 OpenSearch
wait_for_port localhost 3000 Grafana
if [ "$PULSAR_ENABLED" = true ]; then
    for i in 0 1 2; do
        wait_for_port localhost "818$((i + 1))" "Pulsar broker cdc-bench-broker-$i"
    done
    wait_for_port localhost 6750 "Pulsar functions worker"
fi
for i in "${!KAFKA_BROKERS[@]}"; do
    wait_for_port "${KAFKA_LOOPBACK_IPS[$i]}" 9092 "Kafka broker ${KAFKA_BROKERS[$i]}"
done

echo "Fetching Cassandra superuser password..."
export CASSANDRA_PASSWORD
CASSANDRA_PASSWORD=$(kubectl --context "$CTX" -n cassandra get secret dev-cassandra-superuser -o jsonpath='{.data.password}' | base64 -d)

# Spring relaxed binding: these override demo.kafka.bootstrap-servers and demo.open-search.index.
export DEMO_KAFKA_BOOTSTRAPSERVERS DEMO_OPENSEARCH_INDEX="$OPENSEARCH_INDEX" DEMO_PULSAR_ENABLED="$PULSAR_ENABLED"
DEMO_KAFKA_BOOTSTRAPSERVERS=$(printf "%s.${KAFKA_BROKER_DOMAIN}:9092," "${KAFKA_BROKERS[@]}")
DEMO_KAFKA_BOOTSTRAPSERVERS=${DEMO_KAFKA_BOOTSTRAPSERVERS%,}

echo "Starting the app on localhost:8090 against $CLUSTER (Ctrl+C stops everything)..."
./gradlew bootRun

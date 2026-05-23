#!/usr/bin/env bash
# Synthetic Kafka workload generator for KafLens local stack.
#
# This is intentionally not subtle: we create a handful of topics with realistic
# partition counts, then run several producer/consumer pairs in the background.
# One consumer is deliberately slow, one consumer group rebalances itself
# periodically, and one topic has a heavily skewed key distribution so the
# dashboard surfaces hot partitions.
#
# Re-running is safe: topic creation is idempotent.
set -euo pipefail

BROKER="${BROKER:-kafka:9092}"
# /opt/kafka/bin is where the apache/kafka image puts its CLI tools.
# Fall back to bitnami's location so the script also runs on bitnami/kafka.
if [[ -d /opt/kafka/bin ]]; then
  BIN="/opt/kafka/bin"
else
  BIN="/opt/bitnami/kafka/bin"
fi

log() { printf '[seed] %s\n' "$*"; }

wait_for_kafka() {
  log "waiting for kafka at ${BROKER}"
  for i in $(seq 1 60); do
    if "${BIN}/kafka-topics.sh" --bootstrap-server "${BROKER}" --list >/dev/null 2>&1; then
      log "kafka is up"
      return 0
    fi
    sleep 2
  done
  log "kafka never became ready"
  exit 1
}

ensure_topic() {
  local name="$1" partitions="$2"
  if ! "${BIN}/kafka-topics.sh" --bootstrap-server "${BROKER}" --describe --topic "${name}" >/dev/null 2>&1; then
    log "creating topic ${name} (partitions=${partitions})"
    "${BIN}/kafka-topics.sh" --bootstrap-server "${BROKER}" \
      --create --topic "${name}" \
      --partitions "${partitions}" --replication-factor 1 \
      --if-not-exists
  fi
}

# A producer that emits ~rate msgs/sec with a key drawn from $keys (space-separated).
# Each invocation spawns a long-lived kafka-console-producer process and pipes
# `key:value` lines into it, which is dramatically faster than re-launching
# the JVM for every message.
producer() {
  local topic="$1" rate="$2" keys_str="$3"
  local sleep_secs
  sleep_secs=$(awk -v r="${rate}" 'BEGIN { printf "%.4f", 1/r }')
  # shellcheck disable=SC2206
  local -a keys=( ${keys_str} )
  local nkeys=${#keys[@]}
  log "producer -> ${topic} @ ${rate} msg/s (${nkeys} keys)"

  # Spawn one producer and feed it forever. fd 3 is the producer's stdin.
  exec 3> >("${BIN}/kafka-console-producer.sh" \
        --bootstrap-server "${BROKER}" \
        --topic "${topic}" \
        --property parse.key=true --property key.separator=: \
        >/dev/null 2>&1)
  trap 'exec 3>&-' EXIT
  while true; do
    local key="${keys[$(( RANDOM % nkeys ))]}"
    printf '%s:{"ts":%s,"key":"%s","payload":"%s"}\n' \
        "${key}" "$(date +%s%3N)" "${key}" \
        "$(head -c 32 /dev/urandom | base64 | tr -d '\n')" >&3
    sleep "${sleep_secs}"
  done
}

consumer() {
  local topic="$1" group="$2" delay_ms="$3"
  log "consumer ${group} <- ${topic} (delay=${delay_ms}ms/msg)"
  while true; do
    # The console consumer doesn't natively rate-limit; we use --timeout-ms
    # so it returns periodically and we re-poll, which gives the slow group
    # natural lag growth without being completely stalled.
    "${BIN}/kafka-console-consumer.sh" \
      --bootstrap-server "${BROKER}" \
      --topic "${topic}" \
      --group "${group}" \
      --timeout-ms 4000 \
      --max-messages 50 >/dev/null 2>&1 || true
    if [[ "${delay_ms}" != "0" ]]; then
      sleep "$(awk -v ms="${delay_ms}" 'BEGIN { print ms/1000 }')"
    fi
  done
}

main() {
  wait_for_kafka

  ensure_topic orders          6
  ensure_topic payments        3
  ensure_topic notifications   4
  ensure_topic clickstream    12   # heavily-skewed key distribution -> hot partitions

  # Producers (background)
  producer orders         20  "us-east us-west eu-west eu-central ap-south ap-east" &
  producer payments       8   "card-1 card-2 card-3" &
  producer notifications  12  "email sms push" &
  # Skewed: one key dominates -> creates a hot partition
  producer clickstream    40  "vip vip vip vip vip vip vip vip user-a user-b user-c" &

  # Consumers (background)
  consumer orders         orders-svc         0  &
  consumer payments       payments-svc       0  &
  consumer notifications  notif-svc          0  &
  # Deliberately slow -> lag grows on clickstream
  consumer clickstream    analytics-slow     250 &

  log "synthetic workload started; tailing forever"
  wait
}

main "$@"

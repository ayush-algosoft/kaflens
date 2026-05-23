#!/usr/bin/env bash
# Synthetic Kafka workload generator for the KafLens local stack.
#
# Creates a handful of topics with realistic partition counts, then runs
# producer/consumer pairs in the background:
#   - one topic ("clickstream") has a heavily skewed key distribution, so the
#     dashboard surfaces hot partitions
#   - one consumer ("analytics-slow") has an artificial per-batch delay, so
#     its consumer-group lag grows over time
#
# Re-running is safe: topic creation is idempotent.

set -euo pipefail

BROKER="${BROKER:-kafka:9092}"
BIN="/opt/kafka/bin"

log() { printf '[seed] %s\n' "$*"; }

wait_for_kafka() {
  log "waiting for kafka at ${BROKER}"
  for _ in $(seq 1 60); do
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
  "${BIN}/kafka-topics.sh" --bootstrap-server "${BROKER}" \
    --create --if-not-exists --topic "${name}" \
    --partitions "${partitions}" --replication-factor 1 >/dev/null
  log "topic ${name} (partitions=${partitions}) ready"
}

# Emit ~rate msgs/sec on `topic`, with each message keyed by a random pick
# from the space-separated `keys` list. One long-lived console-producer
# process per call — re-launching the JVM per message would be far too slow.
producer() {
  local topic="$1" rate="$2" keys_str="$3"
  local sleep_secs
  sleep_secs=$(awk -v r="${rate}" 'BEGIN { printf "%.4f", 1/r }')
  # shellcheck disable=SC2206
  local -a keys=( ${keys_str} )
  local nkeys=${#keys[@]}
  log "producer -> ${topic} @ ${rate} msg/s (${nkeys} keys)"

  exec 3> >("${BIN}/kafka-console-producer.sh" \
        --bootstrap-server "${BROKER}" \
        --topic "${topic}" \
        --property parse.key=true --property key.separator=: \
        >/dev/null 2>&1)
  trap 'exec 3>&-' EXIT
  while true; do
    local key="${keys[$(( RANDOM % nkeys ))]}"
    printf '%s:{"ts":%s,"key":"%s"}\n' \
        "${key}" "$(date +%s%3N)" "${key}" >&3
    sleep "${sleep_secs}"
  done
}

# Consume `topic` as `group`. console-consumer doesn't rate-limit, so we run
# it in --timeout-ms / --max-messages bursts and optionally sleep between
# bursts to simulate a slow consumer.
consumer() {
  local topic="$1" group="$2" delay_ms="$3"
  log "consumer ${group} <- ${topic} (delay=${delay_ms}ms/burst)"
  while true; do
    "${BIN}/kafka-console-consumer.sh" \
      --bootstrap-server "${BROKER}" \
      --topic "${topic}" --group "${group}" \
      --timeout-ms 4000 --max-messages 50 >/dev/null 2>&1 || true
    if [[ "${delay_ms}" != "0" ]]; then
      sleep "$(awk -v ms="${delay_ms}" 'BEGIN { print ms/1000 }')"
    fi
  done
}

main() {
  wait_for_kafka

  ensure_topic orders         6
  ensure_topic payments       3
  ensure_topic notifications  4
  ensure_topic clickstream   12

  producer orders        20 "us-east us-west eu-west eu-central ap-south ap-east" &
  producer payments       8 "card-1 card-2 card-3" &
  producer notifications 12 "email sms push" &
  producer clickstream   40 "vip vip vip vip vip vip vip vip user-a user-b user-c" &

  consumer orders        orders-svc      0   &
  consumer payments      payments-svc    0   &
  consumer notifications notif-svc       0   &
  consumer clickstream   analytics-slow  250 &

  log "synthetic workload started"
  wait
}

main "$@"

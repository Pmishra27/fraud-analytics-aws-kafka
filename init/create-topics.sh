#!/usr/bin/env bash
set -euo pipefail

# -------- Config --------
BOOT="${KAFKA_BOOTSTRAP:-kafka:9092}"
PARTITIONS="${KAFKA_PARTITIONS:-3}"
RF="${KAFKA_REPLICATION_FACTOR:-1}"

PAY="${PAYMENTS_TOPIC:-txn.payments.v1}"
DEC="${DECISIONS_TOPIC:-decisions.v1}"

if [[ -n "${TOPICS:-}" ]]; then
  read -ra TOPIC_LIST <<<"${TOPICS}"
else
  # Default set; adjust as you wish
  read -ra TOPIC_LIST <<<"${PAY} ${DEC} alerts.v1 risk.signals.v1 controls.actions.v1 rules.config.v1"
fi

TOPIC_BIN="/opt/bitnami/kafka/bin/kafka-topics.sh"
SLEEP_BETWEEN=2

echo "[init] Waiting for Kafka at ${BOOT} to become ready..."
# Wait for broker to respond
for i in {1..60}; do
  if "${TOPIC_BIN}" --bootstrap-server "${BOOT}" --list >/dev/null 2>&1; then
    echo "[init] Kafka is responsive."
    break
  fi
  sleep "${SLEEP_BETWEEN}"
  if [[ $i -eq 60 ]]; then
    echo "[init] ERROR: Kafka did not become ready in time." >&2
    exit 1
  fi
done

create_topic() {
  local t="$1"
  local p="$2"
  local rf="$3"
  echo "  [create] ${t} (partitions=${p}, rf=${rf})"
  "${TOPIC_BIN}" --bootstrap-server "${BOOT}" \
    --create --if-not-exists --topic "${t}" --partitions "${p}" --replication-factor "${rf}" >/dev/null
}

has_leader() {
  local t="$1"
  # returns 0 if leader is present for all partitions, 1 otherwise
  local desc
  if ! desc="$("${TOPIC_BIN}" --bootstrap-server "${BOOT}" --describe --topic "${t}" 2>/dev/null)"; then
    return 1
  fi
  # if any partition line contains "Leader: none" -> no leader
  if echo "${desc}" | grep -q "Leader: none"; then
    return 1
  fi
  return 0
}

delete_topic() {
  local t="$1"
  echo "  [delete] ${t}"
  "${TOPIC_BIN}" --bootstrap-server "${BOOT}" --delete --topic "${t}" >/dev/null 2>&1 || true

  # Wait until topic really disappears (describe should fail)
  for i in {1..30}; do
    if ! "${TOPIC_BIN}" --bootstrap-server "${BOOT}" --describe --topic "${t}" >/dev/null 2>&1; then
      return 0
    fi
    sleep "${SLEEP_BETWEEN}"
  done
  # If it still exists/marked for deletion, we let the outer loop retry
  return 1
}

ensure_topic_with_leader() {
  local t="$1"
  local p="$2"
  local rf="$3"

  # Try up to N attempts: create -> verify -> (if no leader) delete -> recreate
  local attempts=6
  for ((i=1; i<=attempts; i++)); do
    create_topic "${t}" "${p}" "${rf}"
    sleep "${SLEEP_BETWEEN}"

    if has_leader "${t}"; then
      echo "  [ok] ${t} has a leader."
      return 0
    fi

    echo "  [warn] ${t} has no leader (attempt ${i}/${attempts}). Will delete and retry..."
    delete_topic "${t}" || true
    sleep $((SLEEP_BETWEEN * i))
  done

  echo "  [fail] ${t} could not get a leader after ${attempts} attempts." >&2
  return 1
}

echo "[init] Creating topics on ${BOOT} ..."
fail=0
for t in "${TOPIC_LIST[@]}"; do
  # Optionally: single-partition for txn/payments to simplify demos
  if [[ "${t}" == "${PAY}" ]]; then
    ensure_topic_with_leader "${t}" 1 "${RF}" || fail=1
  else
    ensure_topic_with_leader "${t}" "${PARTITIONS}" "${RF}" || fail=1
  fi
done

echo "[init] Topics now present:"
"${TOPIC_BIN}" --bootstrap-server "${BOOT}" --list || true

if [[ "${fail}" -ne 0 ]]; then
  echo "[init] One or more topics failed to get a leader. Check Kafka logs." >&2
  exit 1
fi

echo "[init] Done."

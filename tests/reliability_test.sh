#!/usr/bin/env bash
# Reliability test: replay a fixed run with bad events, stop consumer-rt in the middle,
# then check that every store accounts for every event. Exits 0 if all checks pass, 1 otherwise.
#
# Run from the project root on a clean, healthy stack:
#   docker compose down -v && docker compose up -d
#   tests/reliability_test.sh | tee docs/evidence/reliability_test.txt
set -euo pipefail

LIMIT=10000
RATE=50
SEED=42
BAD_EVERY=100
EXPECTED_BAD=$((LIMIT / BAD_EVERY))
STOP_AFTER_SECONDS=60
STOPPED_SECONDS=30

set -a
source .env
set +a

kafka() {
  docker compose exec -T kafka /opt/kafka/bin/"$@" --bootstrap-server kafka:29092
}

topic_messages() {
  # Sum of the end offsets of all partitions = messages ever written to the topic
  kafka kafka-get-offsets.sh --topic "$1" | awk -F: '{s += $3} END {print s + 0}'
}

group_lag() {
  # Sum of LAG over all partitions, read from Kafka itself (no scrape delay)
  kafka kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null |
    awk -v group="$1" '$1 == group && $6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}'
}

sqlite_rows() {
  docker compose exec -T consumer-rt python -c "import sqlite3; c = sqlite3.connect('file:/app/state/realtime.db?mode=ro', uri=True); print(c.execute('SELECT COUNT(*) FROM transactions').fetchone()[0])"
}

clickhouse() {
  curl -sS -u "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" \
    "http://localhost:${CLICKHOUSE_HTTP_PORT:-8123}/" --data-binary "$1"
}

lake_records() {
  # ClickHouse reads the lake files directly: one line per archived event
  clickhouse "SELECT count() FROM s3('http://seaweedfs:8333/raw-events/**/*.jsonl',
    '$S3_ACCESS_KEY', '$S3_SECRET_KEY', 'LineAsString') SETTINGS use_hive_partitioning = 0"
}

bronze_rows() {
  clickhouse "SELECT count() FROM $CLICKHOUSE_DATABASE.raw_events"
}

silver_rows() {
  clickhouse "SELECT count() FROM $CLICKHOUSE_DATABASE.transactions FINAL"
}

wait_until_drained() {
  # Both groups caught up and the loader has loaded every archived event (up to 5 minutes)
  for _ in $(seq 1 60); do
    if [ "$(group_lag consumer-rt)" -eq 0 ] && [ "$(group_lag archiver)" -eq 0 ] &&
      [ "$(bronze_rows)" -ge "$LIMIT" ]; then
      return 0
    fi
    sleep 5
  done
  echo "The pipeline did not drain within 5 minutes" >&2
  exit 1
}

FAILED=0
check() {
  # check <name> <actual> <expected>
  if [ "$2" -eq "$3" ]; then
    echo "  PASS  $1: $2"
  else
    echo "  FAIL  $1: $2 (expected $3)"
    FAILED=1
  fi
}

if [ "$(topic_messages transaction-events)" -ne 0 ]; then
  echo "transaction-events is not empty. Start from a clean stack:" >&2
  echo "  docker compose down -v && docker compose up -d" >&2
  exit 1
fi

echo "Reliability test: limit=$LIMIT rate=$RATE seed=$SEED bad_every=$BAD_EVERY"
echo "Started $(date -u +%FT%TZ)"

SIMULATOR_LOG=$(mktemp)
docker compose run --rm simulator --rate "$RATE" --limit "$LIMIT" --seed "$SEED" \
  --bad-every "$BAD_EVERY" >"$SIMULATOR_LOG" 2>&1 &
SIMULATOR_PID=$!

sleep "$STOP_AFTER_SECONDS"
LAG_BEFORE=$(group_lag consumer-rt)
echo "$(date -u +%T) stopping consumer-rt (lag $LAG_BEFORE)"
docker compose stop consumer-rt
sleep "$STOPPED_SECONDS"
LAG_DURING=$(group_lag consumer-rt)
echo "$(date -u +%T) starting consumer-rt (lag $LAG_DURING)"
docker compose start consumer-rt

wait "$SIMULATOR_PID"
grep "Replay finished" "$SIMULATOR_LOG"
wait_until_drained
LAG_AFTER=$(group_lag consumer-rt)
echo "$(date -u +%T) drained"

SENT=$(sed -nE 's/.*Replay finished: .* ok=([0-9]+) .*/\1/p' "$SIMULATOR_LOG")
SQLITE=$(sqlite_rows)
DEAD_LETTER=$(topic_messages dead-letter-events)
LAKE=$(lake_records)
BRONZE=$(bronze_rows)
SILVER=$(silver_rows)

echo
echo "| Item | Value |"
echo "|---|---|"
echo "| Events sent by producer | $SENT ($LIMIT valid + $EXPECTED_BAD bad) |"
echo "| Valid events processed by the realtime consumer | $SQLITE |"
echo "| Bad events sent to dead-letter | $DEAD_LETTER |"
echo "| Raw records stored in SeaweedFS (S3) | $LAKE |"
echo "| Records in ClickHouse (bronze / silver) | $BRONZE / $SILVER |"
echo "| Consumer lag before the failure | $LAG_BEFORE |"
echo "| Consumer lag during the failure | $LAG_DURING |"
echo "| Consumer lag after recovery | $LAG_AFTER |"

echo
echo "Checks"
check "sent" "$SENT" $((LIMIT + EXPECTED_BAD))
check "kafka messages" "$(topic_messages transaction-events)" $((LIMIT + EXPECTED_BAD))
check "sqlite rows" "$SQLITE" "$LIMIT"
check "dead-letter" "$DEAD_LETTER" "$EXPECTED_BAD"
check "lake records" "$LAKE" "$LIMIT"
check "bronze rows" "$BRONZE" "$LIMIT"
check "silver rows" "$SILVER" "$LIMIT"
check "lag after recovery" "$LAG_AFTER" 0

echo
if docker compose run --rm reconcile --all-windows; then
  echo "  PASS  reconcile --all-windows"
else
  echo "  FAIL  reconcile --all-windows"
  FAILED=1
fi

echo
if [ "$FAILED" -eq 0 ]; then echo "RESULT: PASS"; else echo "RESULT: FAIL"; fi
exit "$FAILED"
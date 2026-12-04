#!/usr/bin/env bash
set -euo pipefail

# Acceptance suite for Criteria #3, #4, #5 on the 3-site docker-compose stack.
# Run from upi-poc-sim/ after `docker compose -f deploy/compose/docker-compose.yml up -d --build`.

COMPOSE="docker compose -f deploy/compose/docker-compose.yml"

echo "==> 1. Initializing cluster (ZK owners, KeyDB epochs/caps, Cassandra schema, Kafka topics)"
$COMPOSE run --rm ctl init

echo "==> 2. Criterion #3a: 300 TPS single-writer for 10m (expect 0 violations I1-I6)"
$COMPOSE run --rm ctl run --scenario /etc/upi/scenarios/dev-300tps-single.yaml --out-dir /runs
$COMPOSE run --rm ctl verify --run-id dev-single-writer-300tps --mode full --wait-drain --fail-on-violation

echo "==> 3. Criterion #3b: 300 TPS multi-writer for 10m (expect I1 lost-update detection)"
$COMPOSE run --rm ctl run --scenario /etc/upi/scenarios/dev-300tps-multi.yaml --out-dir /runs
if $COMPOSE run --rm ctl verify --run-id dev-multi-writer-300tps --mode full --wait-drain --fail-on-violation; then
  echo "ERROR: expected multi-writer to trigger I1 violation, but verifier passed!" >&2
  exit 1
fi
echo "Confirmed: verifier detected multi-writer violation."

echo "==> 4. Criterion #4: 50x crash_after_stage=bank.debit under load (single-writer)"
$COMPOSE run --rm ctl mode single-writer
# Start 300 TPS load in background across agents (3 x 100 TPS) and trigger 50 crashes on pu-han
$COMPOSE run -d --rm ctl run --scenario /etc/upi/scenarios/dev-300tps-single.yaml --out-dir /runs
for i in $(seq 1 50); do
  until curl -sf http://localhost:28080/actuator/health >/dev/null; do sleep 1; done
  $COMPOSE run --rm ctl fault --pu http://pu-han:8080 --type crash_after_stage --stage bank.debit --count 1 || true
  sleep 2
done
$COMPOSE run --rm ctl verify --run-id crash-50x-test --mode full --wait-drain --fail-on-violation

echo "==> 5. Criterion #5: Isolate dc-han, takeover BANK05..BANK08 to dc-sg, heal dc-han, verify 0 I5 violations"
MESH_NET="$(docker network ls --filter name=net-mesh --format '{{.Name}}' | head -n 1)"
HAN_CONTAINERS="keydb-han kafka-han mm2-han cassandra-han zk-2 envoy-han haproxy-han pu-han bank-sim-han"
for c in $HAN_CONTAINERS; do
  docker network disconnect "$MESH_NET" "$(basename "$PWD")-${c}-1" 2>/dev/null || docker network disconnect "$MESH_NET" "compose-${c}-1" 2>/dev/null || true
done

mkdir -p runs
TAKEOVER_LOG="/runs/takeovers-acceptance.json"
for bank in BANK05 BANK06 BANK07 BANK08; do
  $COMPOSE run --rm ctl takeover --pu http://pu-sg:8080 --bank "$bank" --takeover-log "$TAKEOVER_LOG" --grace-ms 10000
done

# Reconnect dc-han without stopping pu-han so fencing against stale writer is exercised
for c in $HAN_CONTAINERS; do
  docker network connect "$MESH_NET" "$(basename "$PWD")-${c}-1" 2>/dev/null || docker network connect "$MESH_NET" "compose-${c}-1" 2>/dev/null || true
done

sleep 15
for bank in BANK05 BANK06 BANK07 BANK08; do
  $COMPOSE run --rm ctl reconcile --pu http://pu-sg:8080 --bank "$bank"
done

$COMPOSE run --rm ctl verify --run-id takeover-acceptance --mode full --wait-drain --takeover-log "$TAKEOVER_LOG" --fail-on-violation
echo "ALL ACCEPTANCE CHECKS PASSED."

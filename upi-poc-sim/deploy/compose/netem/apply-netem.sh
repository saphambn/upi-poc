#!/bin/sh
set -eu

DELAY_MS="${NETEM_DELAY_MS:-12.5ms}"
MESH_PREFIX="${MESH_PREFIX:-172.30.0.}"

IFACE="$(ip -o -4 addr show | awk -v p="$MESH_PREFIX" '$4 ~ ("^" p) {print $2; exit}')"
if [ -z "$IFACE" ]; then
  echo "No interface matching $MESH_PREFIX found; skipping tc netem"
  sleep infinity
fi

echo "Applying tc netem delay ${DELAY_MS} on ${IFACE} (limit 100000)"
tc qdisc replace dev "$IFACE" root netem delay "$DELAY_MS" limit 100000
tc qdisc show dev "$IFACE"
exec sleep infinity

# UPI Multi-DC PoC Simulation App (`upi-poc-sim`)

Go monorepo implementing the simulated UPI payment switch, bank ledger simulators, open-loop load generator, replication lag probe, URCS consumer, ZooKeeper fencing/takeover, and invariant verifier (`I1`–`I6`).

## Components

| Binary | Responsibility |
| --- | --- |
| `pu-service` | Payment processing state machine, KeyDB Lua atomic Net Debit/state updates, ZooKeeper epoch fencing, outbox relay (`Kafka` + `Cassandra`), credit applier, recovery worker, fault injection, Prometheus & OTel |
| `bank-sim` | Per-bank PostgreSQL ledger (`ledger_<bank>`), idempotent `(txn_id, op)` semantics, configurable log-normal latency, decline/timeout/error rates |
| `loadgen-agent` | Open-loop Zipf/hot-bank/cross-home/duplicate-retry traffic generator with `HdrHistogram` and gzipped NDJSON logs |
| `lag-probe` | Parallel one-way clock and round-trip ack KeyDB replication + Kafka MM2 lag prober |
| `urcs-sim` | Consumes `txn.completed` (local + MM2 mirrored) at `dc-sg` into PostgreSQL for `I4` |
| `ctl` | Orchestration CLI (`init`, `mode`, `limits`, `ownership`, `takeover`, `reconcile`, `fault`, `run`, `verify`) |

## Build

Requires Go `>= 1.26` (`CGO_ENABLED=0` static binaries):

```bash
make build
```

Container images (minimal non-root Alpine image, tagged by commit):

```bash
GIT_TAG=$(git rev-parse --short HEAD) make images
```

## Tests

### Pure Go Unit Tests (state machine, ZK election/self-fencing, verifier I1–I6, bank-sim math, loadgen pacing)

```bash
make test-unit
```

### Real KeyDB 6.3.4 Lua Script Tests (Testcontainers, requires Docker)

Tests `reserve.lua`, `transition.lua`, `release.lua`, and `apply_credit.lua` covering `OK`, `FENCED`, `DUPLICATE`, `LIMIT_EXCEEDED`, `ALREADY_RELEASED`, `BAD_STATE`, and `APPLIED`:

```bash
make test-all
```

## Local 3-Site Dev Stack (`docker-compose`)

The compose stack launches 3 simulated sites (`dc-sg`, `dc-han`, `dc-hl`) across isolated site networks plus a `net-mesh` bridge with `tc netem` (`12.5ms` egress each way = `25ms` RTT between sites), KeyDB 6.3.4 active-replica mesh, Kafka 4.x KRaft + MirrorMaker 2, Cassandra 5.0 (3-DC cluster), 3-node ZooKeeper 3.9, HAProxy + Envoy, PostgreSQL, Prometheus, Tempo, and Grafana.

1. Configure runtime secrets (never commit `.env`):

```bash
cp deploy/compose/.env.example deploy/compose/.env
# Edit deploy/compose/.env with non-default KEYDB_PASSWORD, POSTGRES_PASSWORD, ADMIN_TOKEN, GRAFANA_ADMIN_PASSWORD
```

2. Start the 3-site stack:

```bash
docker compose -f deploy/compose/docker-compose.yml up -d --build
```

3. Initialize ZooKeeper ownership, KeyDB epochs/caps, Cassandra schema, and Kafka topics:

```bash
docker compose -f deploy/compose/docker-compose.yml run --rm ctl init
```

4. Run a scenario and read verifier results:

```bash
docker compose -f deploy/compose/docker-compose.yml run --rm ctl run \
  --scenario /etc/upi/scenarios/dev-300tps-single.yaml \
  --out-dir /runs

# Inspect verifier report
cat runs/dev-single-writer-300tps/verifier-report.json
```

5. Run standalone verification:

```bash
docker compose -f deploy/compose/docker-compose.yml run --rm ctl verify \
  --run-id dev-single-writer-300tps \
  --mode full \
  --wait-drain \
  --fail-on-violation
```

6. Access Grafana (`http://localhost:3000`) with 5 pre-provisioned dashboards in folder **UPI Multi-DC PoC** (`01 - WAN & Network Latency` through `05 - Failover, Epoch Fencing & Recovery`).

## Acceptance & Secret Checks

- Automated acceptance helper (Criteria #3, #4, #5 on Docker host): `deploy/compose/scripts/acceptance.sh`
- Secret scan: `gitleaks detect --source . --config .gitleaks.toml`

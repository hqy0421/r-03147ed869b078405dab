# ServiceFederator

ServiceFederator projects an exported HTTP service from one cluster into other clusters while preserving the source identity, export generation, port contract, endpoint ownership and delivery acknowledgement. Each process uses SQLite for its authoritative state. The included Compose topology starts one producer, two consumers and two real HTTP fixtures.

## What it owns

- Local services use a stable `cluster_id + service_uid` identity. A reused display name cannot continue an old service's history.
- Every export update or withdrawal receives a new epoch. One immutable record is copied into independent per-peer outboxes.
- A consumer accepts continuous per-source sequences. Receipt does not acknowledge delivery; the acknowledgement advances only after remote state, the multi-source decision, endpoint ownership, the import and its receipt commit together.
- Compatible sources can share one projected endpoint. A withdrawal removes only that source's reference and deletes the endpoint after its final reference disappears.
- Health leases include the source, service UID, export epoch, endpoint UID, instance generation and port name. An address reused by a new process cannot inherit an old result.
- A consumer's projection scope is a durable per-namespace subscription. Scope changes filter only the read model: the delivery stream stays contiguous, backfill reads the durable remote view and narrowing never re-enrols held backlog.
- The version 1 fixed-import database remains executable input. Opening it with the current server migrates source ownership and emits one migration receipt per original source.

## Run the topology

The production image is built from the repository. The fixture containers expose `/healthz` and are deliberately separate processes.

```bash
docker compose up --build -d
bash scripts/demo.sh
```

The demo registers `catalog` on the producer, exports one immutable epoch to both consumers, synchronizes their independent streams, reads both imports and probes the real fixture. Useful state endpoints are:

```text
GET  /v1/state
GET  /v1/services
GET  /v1/outbox/{peer}
GET  /v1/imports
GET  /v1/imports/{namespace}/{name}
GET  /v1/receipts
GET  /v1/audit
GET  /v1/subscription
PUT  /v1/subscription
POST /v1/converge
```

Stop the topology with `docker compose down`. Add `-v` only when the SQLite volumes should also be discarded.

## Production flows

### Publish to two consumers

Register the consumer processes as peers, register a local service, then create an export epoch:

```bash
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data '{"base_url":"http://consumer-east:8080","priority":100}' \
  http://127.0.0.1:18080/v1/peers/consumer-east

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"uid":"catalog-uid","namespace":"default","name":"catalog","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"catalog-east-1","host":"fixture-east","instance_generation":1}]}' \
  http://127.0.0.1:18080/v1/services

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"peers":["consumer-east","consumer-west"]}' \
  http://127.0.0.1:18080/v1/exports/catalog-uid
```

`POST /v1/exchange/sync/{peer}` sends pending records. The receiver normally reconciles the new inbox rows immediately. Repeating the call resends only unacknowledged records, and a duplicate sequence must carry the original digest.

### Change a port contract or withdraw

Submit the same service UID with a nondecreasing generation and its new port contract, then publish again. The new immutable export receives the next epoch. To revoke the source, call:

```bash
curl -fsS -X DELETE -H 'Content-Type: application/json' \
  --data '{"peers":["consumer-east","consumer-west"]}' \
  http://127.0.0.1:18080/v1/exports/catalog-uid
```

The consumer records a `withdrawn` receipt after recalculating remaining sources. The import disappears only when no compatible source remains.

### Recover from an interrupted projection

`scripts/failure-demo.sh` enables the `projection-failure` control on one consumer. The message reaches its durable inbox, but its acknowledgement remains behind and the producer retains the outbox row. Clearing the fault, running `POST /v1/reconcile`, and syncing again completes the original sequence without adding a second endpoint.

Other deterministic controls are `partition-outbound`, `reject-receive`, `hold-reconcile` and `probe-timeout`. Set them with `PUT /v1/faults`. These controls change only this process and are intended for local failure validation.

### Adjust the namespace subscription

Every consumer starts in `all` mode, the historical behaviour of projecting every source namespace. Switching to an explicit scope changes only that consumer's read model:

```bash
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data '{"mode":"explicit","namespaces":["team-a"]}' \
  http://127.0.0.1:18090/v1/subscription
```

- Inbox records outside the scope still update the durable `remote_exports` view, receive a `filtered` receipt and advance the contiguous acknowledgement, so the peer's sequence numbers never develop a gap.
- Widening the scope backfills active (non-withdrawn) services in the newly visible namespaces from that durable view. Keys already projected are skipped, so the original scope is never re-imported and no inbox message is replayed.
- Narrowing removes the exiting imports, their endpoint source references and matching probe targets. Held backlog rows remain durable; when they are applied they filter instead of re-enrolling the namespace.
- The scope survives restarts. The process runs an idempotent convergence at start-up, and `POST /v1/converge` re-applies the scope and drains any held inbox rows on demand.
- Each consumer owns its own SQLite database, so two consumer clusters keep independent subscriptions, inboxes and acknowledgement watermarks. `{"mode":"all"}` restores the unrestricted scope; an explicit scope with an empty list projects nothing.

`scripts/subscription-demo.sh` exercises narrowing, widening and restart convergence against the Compose topology.

## Version 1 stock data

Generate the original two-source fixed-import database:

```bash
mkdir -p var
go run ./cmd/legacy-fixture -db var/legacy-v1.db -cluster consumer-legacy
go run ./cmd/servicefederator -db var/legacy-v1.db -cluster consumer-legacy -listen :18095
```

The server upgrades the file in place to the current schema (version 4), creates remote source records and endpoint reference rows, and retains a `legacy_migrated` receipt for each source. Opening the file with another cluster ID is rejected.

## Verification

Run validation in Linux Docker:

```bash
go test ./...
go vet ./...
docker build -t servicefederator:local .
```

The native tests cover independent fanout streams, sequence gaps, projection acknowledgement boundaries, shared endpoint withdrawal, generation-bound probes, cluster identity, per-namespace subscription widening/narrowing with backlog retention and the real v1 migration. `/v1/audit` cross-checks watermarks, imports, source references, decision heads, record digests, live probe ownership, subscription scope and duplicate receipts from one read transaction.

## Directory map

```text
cmd/servicefederator  HTTP process
cmd/fixture-service   real probe target
cmd/legacy-fixture    original v1 stock-data writer
internal/discovery    local service and endpoint snapshots
internal/exporter     immutable export epochs and fanout
internal/exchange     HTTP delivery and receive streams
internal/reconcile    pending-message controller
internal/projection   imported service read model
internal/probe        generation-bound HTTP leases
internal/store        SQLite schema, transactions and migration
internal/audit        cross-table consistency report
scripts               repeatable normal and failure demonstrations
```

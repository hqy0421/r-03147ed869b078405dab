# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. Version 4 adds the durable per-namespace subscription scope; an upgraded database without scope metadata reads as `all`, preserving the original project-everything behaviour. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.

## Subscription scope

The subscription is projection scoping, not stream filtering. Its durable state is a mode (`all` or `explicit`) plus a `namespace_subscriptions` table, both held in SQLite. `Receive` still persists every contiguous sequence and `ApplyInbox` still advances the inbound acknowledgement inside one transaction. An out-of-scope record therefore updates `remote_exports`, writes a `filtered` receipt and marks the inbox row applied without reconciling or projecting a key. It must never be rejected: rejection would stall the contiguous watermark and open a sequence gap on the peer.

Widening the scope converges from the same durable remote view: every active, non-withdrawn display key in a newly visible namespace that has no import yet is reconciled, projected and given a `subscribed` receipt. Because keys that already have an import are skipped, re-applying or widening a scope never re-imports the original range and never replays an inbox sequence. Narrowing deletes the leaving imports together with their `endpoint_sources` ownership and the generation-bound probes keyed by that ownership, then records an `unsubscribed` receipt. The inbox and remote export rows are deliberately retained, so a held backlog message applied after narrowing filters instead of re-enrolling the namespace.

All scope work is idempotent and keyed off durable tables, which lets the process run the same convergence at start-up and through `POST /v1/converge` after an interrupted adjustment. Each consumer cluster has an independent database, so its subscription, inbox watermarks and acknowledgement progress cannot affect another consumer.

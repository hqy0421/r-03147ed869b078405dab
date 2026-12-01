package store_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"servicefederator/internal/store"
)

func dbNow() time.Time { return time.Now().UTC() }

// deliver applies one export record as sequence on the given source. It mirrors
// the producer path: a contiguous receive followed by the atomic projection.
func deliver(t *testing.T, database *store.Store, source string, sequence int64, record store.ExportRecord) {
	t.Helper()
	if record.Digest == "" {
		digest, err := record.CalculateDigest()
		if err != nil {
			t.Fatal(err)
		}
		record.Digest = digest
	}
	if _, err := database.Receive(context.Background(), source, []store.Envelope{
		{PeerID: database.ClusterID(), Sequence: sequence, Record: record},
	}); err != nil {
		t.Fatalf("receive %s/%d: %v", source, sequence, err)
	}
	if _, _, err := database.ApplyInbox(context.Background(), source, sequence); err != nil {
		t.Fatalf("apply %s/%d: %v", source, sequence, err)
	}
}

func exportRecord(source, serviceUID, namespace, name string, epoch int64, withdrawn bool) store.ExportRecord {
	record := store.ExportRecord{
		ID: source + ":" + serviceUID + ":" + itoa(epoch), SourceCluster: source, ServiceUID: serviceUID,
		Namespace: namespace, Name: name, Epoch: epoch, Generation: 1,
		Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
	}
	if !withdrawn {
		record.Endpoints = []store.Endpoint{{UID: serviceUID + "-ep", ServiceUID: serviceUID, Host: "127.0.0.1", InstanceGeneration: 1}}
	}
	record.Withdrawn = withdrawn
	digest, _ := record.CalculateDigest()
	record.Digest = digest
	return record
}

func itoa(value int64) string {
	if value == 0 {
		return "0"
	}
	negative := value < 0
	if negative {
		value = -value
	}
	var digits [20]byte
	index := len(digits)
	for value > 0 {
		index--
		digits[index] = byte('0' + value%10)
		value /= 10
	}
	if negative {
		index--
		digits[index] = '-'
	}
	return string(digits[index:])
}

func TestSubscriptionFiltersProjectionWithoutSequenceGap(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a"}}); err != nil {
		t.Fatal(err)
	}
	deliver(t, consumer, "producer", 1, exportRecord("producer", "svc-a", "team-a", "alpha", 1, false))
	deliver(t, consumer, "producer", 2, exportRecord("producer", "svc-b", "team-b", "beta", 1, false))
	deliver(t, consumer, "producer", 3, exportRecord("producer", "svc-c", "team-a", "gamma", 1, false))

	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-a", Name: "alpha"}); err != nil {
		t.Fatalf("in-scope import missing: %v", err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "beta"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("out-of-scope import was projected: %v", err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-a", Name: "gamma"}); err != nil {
		t.Fatalf("post-filter in-scope import missing: %v", err)
	}
	// The stream stayed contiguous: all three messages are acknowledged, and the
	// durable remote view of the filtered namespace survived.
	_, _, inboundAck, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 3 {
		t.Fatalf("filtering broke the contiguous ack: ack=%d err=%v", inboundAck, err)
	}
	remote, err := consumer.Receipts(ctx, 20)
	if err != nil {
		t.Fatal(err)
	}
	var filtered int
	for _, receipt := range remote {
		if receipt.Kind == store.ReceiptKindFiltered {
			filtered++
			if receipt.Sequence != 2 || receipt.ImportKey.Namespace != "team-b" {
				t.Fatalf("wrong filtered receipt: %+v", receipt)
			}
		}
	}
	if filtered != 1 {
		t.Fatalf("expected one filtered receipt, got %d: %+v", filtered, remote)
	}
	// Applying the already-filtered sequence again must stay idempotent.
	if _, receipt, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil || receipt != nil {
		t.Fatalf("replayed filtered row: receipt=%+v err=%v", receipt, err)
	}
}

func TestWideningBackfillsDurableServicesAndLeavesOriginalScopeUntouched(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a"}}); err != nil {
		t.Fatal(err)
	}
	deliver(t, consumer, "producer", 1, exportRecord("producer", "svc-a", "team-a", "alpha", 1, false))
	deliver(t, consumer, "producer", 2, exportRecord("producer", "svc-b", "team-b", "beta", 1, false))
	// A stale, withdrawn service in the new namespace must not be backfilled.
	deliver(t, consumer, "producer", 3, exportRecord("producer", "svc-dead", "team-b", "ghost", 1, false))
	deliver(t, consumer, "producer", 4, exportRecord("producer", "svc-dead", "team-b", "ghost", 2, true))

	change, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a", "team-b"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(change.BackfilledKeys) != 1 || change.BackfilledKeys[0] != "team-b/beta" {
		t.Fatalf("widening backfilled the wrong keys: %+v", change)
	}
	if len(change.RemovedKeys) != 0 {
		t.Fatalf("widening removed projections: %+v", change)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "beta"}); err != nil {
		t.Fatalf("backfilled import missing: %v", err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "ghost"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawn service was backfilled: %v", err)
	}
	// Repeating the same scope is a no-op: nothing is imported a second time.
	again, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a", "team-b"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(again.BackfilledKeys) != 0 || len(again.RemovedKeys) != 0 {
		t.Fatalf("idempotent scope re-apply did work: %+v", again)
	}
	// Backfill never replayed delivery sequences; the inbox watermark is unchanged.
	_, _, inboundAck, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 4 {
		t.Fatalf("backfill disturbed the stream watermark: ack=%d err=%v", inboundAck, err)
	}
}

func TestNarrowingRemovesProjectionAndProbeTargetsButKeepsBacklog(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	deliver(t, consumer, "producer", 1, exportRecord("producer", "svc-a", "team-a", "alpha", 1, false))
	deliver(t, consumer, "producer", 2, exportRecord("producer", "svc-b", "team-b", "beta", 1, false))

	// Give the team-b projection a live, unexpired probe lease.
	probeKey := store.ProbeKey{SourceCluster: "producer", ServiceUID: "svc-b", ExportEpoch: 1,
		EndpointUID: "svc-b-ep", InstanceGeneration: 1, PortName: "http"}
	now := dbNow()
	if err := consumer.SaveProbe(ctx, store.ProbeResult{Key: probeKey, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	change, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(change.RemovedKeys) != 1 || change.RemovedKeys[0] != "team-b/beta" {
		t.Fatalf("narrowing removed the wrong projections: %+v", change)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "beta"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("out-of-scope import survived narrowing: %v", err)
	}
	if _, err := consumer.Probe(ctx, probeKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("out-of-scope probe target survived narrowing: %v", err)
	}
	// In-scope projection is untouched.
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-a", Name: "alpha"}); err != nil {
		t.Fatalf("in-scope projection was removed: %v", err)
	}
	// Durable inbox history for the old sequence is retained, but an already
	// applied row short-circuits and can never re-create the projection.
	if _, receipt, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil || receipt != nil {
		t.Fatalf("applied backlog row was reprocessed: receipt=%+v err=%v", receipt, err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "beta"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("applied backlog resurrected the projection: %v", err)
	}

	// A genuinely held backlog message (received, never applied) that reaches the
	// controller after narrowing is filtered: sequence advances, no projection.
	pending := exportRecord("producer", "svc-b", "team-b", "beta", 2, false)
	if _, err := consumer.Receive(ctx, "producer", []store.Envelope{
		{PeerID: consumer.ClusterID(), Sequence: 3, Record: pending},
	}); err != nil {
		t.Fatal(err)
	}
	_, receipt, err := consumer.ApplyInbox(ctx, "producer", 3)
	if err != nil {
		t.Fatalf("pending backlog apply failed: %v", err)
	}
	if receipt == nil || receipt.Kind != store.ReceiptKindFiltered {
		t.Fatalf("pending backlog was re-enrolled rather than filtered: %+v", receipt)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "beta"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("filtered backlog re-created the projection: %v", err)
	}
	_, _, inboundAck, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 3 {
		t.Fatalf("filtered backlog broke the contiguous ack: ack=%d err=%v", inboundAck, err)
	}
}

func TestSubscriptionSurvivesRestartAndConvergesIdempotently(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "consumer.db")
	consumer, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a"}}); err != nil {
		t.Fatal(err)
	}
	deliver(t, consumer, "producer", 1, exportRecord("producer", "svc-a", "team-a", "alpha", 1, false))
	deliver(t, consumer, "producer", 2, exportRecord("producer", "svc-b", "team-b", "beta", 1, false))
	if err := consumer.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	version, _ := reopened.SchemaVersion(ctx)
	if version != 4 {
		t.Fatalf("schema version after restart: %d", version)
	}
	subscription, err := reopened.GetSubscription(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if subscription.Mode != store.SubscriptionModeExplicit || len(subscription.Namespaces) != 1 || subscription.Namespaces[0] != "team-a" {
		t.Fatalf("subscription scope did not survive restart: %+v", subscription)
	}
	if _, err := reopened.Import(ctx, store.ServiceKey{Namespace: "team-b", Name: "beta"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("restart resurrected an out-of-scope projection: %v", err)
	}
	change, err := reopened.ConvergeSubscriptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(change.BackfilledKeys) != 0 || len(change.RemovedKeys) != 0 {
		t.Fatalf("convergence after restart was not idempotent: %+v", change)
	}

	// Simulate a new namespace message arriving while convergence had not yet
	// run: a later explicit convergence backfills it without touching the stream.
	deliver(t, reopened, "producer", 3, exportRecord("producer", "svc-c", "team-a", "gamma", 1, false))
	// Manually remove the projection to model an interrupted apply of the scope.
	if _, err := reopened.DB().ExecContext(ctx, `DELETE FROM imports WHERE namespace='team-a' AND name='gamma'`); err != nil {
		t.Fatal(err)
	}
	change, err = reopened.ConvergeSubscriptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(change.BackfilledKeys) != 1 || change.BackfilledKeys[0] != "team-a/gamma" {
		t.Fatalf("restart convergence failed to backfill: %+v", change)
	}
	if _, err := reopened.Import(ctx, store.ServiceKey{Namespace: "team-a", Name: "gamma"}); err != nil {
		t.Fatalf("converged import missing: %v", err)
	}
}

func TestSwitchingBackToAllRestoresEveryNamespace(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a"}}); err != nil {
		t.Fatal(err)
	}
	deliver(t, consumer, "producer", 1, exportRecord("producer", "svc-a", "team-a", "alpha", 1, false))
	deliver(t, consumer, "producer", 2, exportRecord("producer", "svc-b", "team-b", "beta", 1, false))
	change, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeAll})
	if err != nil {
		t.Fatal(err)
	}
	if len(change.BackfilledKeys) != 1 || change.BackfilledKeys[0] != "team-b/beta" {
		t.Fatalf("switching to all backfilled wrong keys: %+v", change)
	}
	subscription, err := consumer.GetSubscription(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if subscription.Mode != store.SubscriptionModeAll || len(subscription.Namespaces) != 0 {
		t.Fatalf("all-mode subscription wrong: %+v", subscription)
	}
	// Explicit mode with an empty list projects nothing and prunes everything.
	change, err = consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: nil})
	if err != nil {
		t.Fatal(err)
	}
	if len(change.RemovedKeys) != 2 {
		t.Fatalf("empty explicit scope did not prune both imports: %+v", change)
	}
}

func TestSubscriptionRejectsInvalidRequests(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: "wat"}); err == nil {
		t.Fatal("accepted unknown subscription mode")
	}
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeAll, Namespaces: []string{"team-a"}}); err == nil {
		t.Fatal("accepted namespaces alongside all mode")
	}
	if _, err := consumer.SetSubscription(ctx, store.Subscription{Mode: store.SubscriptionModeExplicit, Namespaces: []string{"team-a", "team-a"}}); err == nil {
		t.Fatal("accepted duplicate namespaces")
	}
}

func TestLegacyV4MigrationDefaultsToAllScopeAndKeepsImports(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	records := []store.LegacyImport{
		{SourceCluster: "east", Namespace: "default", Name: "catalog", ServiceUID: "catalog-east", EndpointUID: "catalog-1", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
	}
	if err := store.CreateLegacyV1(ctx, path, "consumer", records); err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, _ := database.SchemaVersion(ctx)
	if version != 4 {
		t.Fatalf("legacy database migrated to %d, want 4", version)
	}
	subscription, err := database.GetSubscription(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if subscription.Mode != store.SubscriptionModeAll || len(subscription.Namespaces) != 0 {
		t.Fatalf("migrated database must default to all scope: %+v", subscription)
	}
	if _, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); err != nil {
		t.Fatalf("legacy projection lost during v4 migration: %v", err)
	}
	change, err := database.ConvergeSubscriptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(change.BackfilledKeys) != 0 || len(change.RemovedKeys) != 0 {
		t.Fatalf("all-mode convergence disturbed migrated imports: %+v", change)
	}
}

package app_test

import (
	"encoding/json"
	"net/http"
	"testing"

	"servicefederator/internal/store"
)

func registerAndExport(t *testing.T, producer http.Handler, peer, uid, namespace, name string) {
	t.Helper()
	postJSON(t, producer, "/v1/services", map[string]any{
		"uid": uid, "namespace": namespace, "name": name, "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": uid + "-ep", "host": "127.0.0.1", "instance_generation": 1}},
	}, http.StatusCreated)
	postJSON(t, producer, "/v1/exports/"+uid, map[string]any{"peers": []string{peer}}, http.StatusCreated)
}

func subscriptionFrom(t *testing.T, body []byte) store.Subscription {
	t.Helper()
	var subscription store.Subscription
	if err := json.Unmarshal(body, &subscription); err != nil {
		t.Fatal(err)
	}
	return subscription
}

// Two synchronized consumers can hold different namespace scopes, and each
// stream keeps contiguous acknowledgement across scope changes.
func TestIndependentConsumerSubscriptionsAndContiguousStreams(t *testing.T) {
	producerStore := openStore(t, "producer")
	eastStore := openStore(t, "consumer-east")
	westStore := openStore(t, "consumer-west")
	producer := newTestApp(t, producerStore)
	east := newTestApp(t, eastStore)
	west := newTestApp(t, westStore)
	eastServer := httptestServer(t, east)
	westServer := httptestServer(t, west)
	putJSON(t, producer.Handler(), "/v1/peers/consumer-east", map[string]any{"base_url": eastServer.URL, "priority": 100}, http.StatusOK)
	putJSON(t, producer.Handler(), "/v1/peers/consumer-west", map[string]any{"base_url": westServer.URL, "priority": 100}, http.StatusOK)

	// East subscribes only to team-a; west keeps the default all-namespace scope.
	putJSON(t, east.Handler(), "/v1/subscription", map[string]any{"mode": "explicit", "namespaces": []string{"team-a"}}, http.StatusOK)
	got := subscriptionFrom(t, getJSON(t, east.Handler(), "/v1/subscription", http.StatusOK))
	if got.Mode != "explicit" || len(got.Namespaces) != 1 || got.Namespaces[0] != "team-a" {
		t.Fatalf("east subscription not persisted: %+v", got)
	}
	westSubscription := subscriptionFrom(t, getJSON(t, west.Handler(), "/v1/subscription", http.StatusOK))
	if westSubscription.Mode != "all" {
		t.Fatalf("west default scope changed: %+v", westSubscription)
	}

	registerAndExport(t, producer.Handler(), "consumer-east", "svc-a", "team-a", "alpha")
	registerAndExport(t, producer.Handler(), "consumer-east", "svc-b", "team-b", "beta")
	registerAndExport(t, producer.Handler(), "consumer-west", "svc-a", "team-a", "alpha")
	registerAndExport(t, producer.Handler(), "consumer-west", "svc-b", "team-b", "beta")
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer-east", map[string]any{}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer-west", map[string]any{}, http.StatusOK)

	// East filtered team-b while west projected both namespaces.
	getJSON(t, east.Handler(), "/v1/imports/team-a/alpha", http.StatusOK)
	getJSON(t, east.Handler(), "/v1/imports/team-b/beta", http.StatusNotFound)
	getJSON(t, west.Handler(), "/v1/imports/team-a/alpha", http.StatusOK)
	getJSON(t, west.Handler(), "/v1/imports/team-b/beta", http.StatusOK)

	// Every sequence on both independent streams is acknowledged contiguously.
	_, _, eastInboundAck, err := eastStore.PeerWatermarks(testContext(t), "producer")
	if err != nil || eastInboundAck != 2 {
		t.Fatalf("east inbound ack=%d err=%v", eastInboundAck, err)
	}
	_, _, westInboundAck, err := westStore.PeerWatermarks(testContext(t), "producer")
	if err != nil || westInboundAck != 2 {
		t.Fatalf("west inbound ack=%d err=%v", westInboundAck, err)
	}
	// The producer's two outboxes also advanced independently with no gap.
	nextA, ackA, _, err := producerStore.PeerWatermarks(testContext(t), "consumer-east")
	if err != nil || nextA != 3 || ackA != 2 {
		t.Fatalf("producer->east watermarks next=%d ack=%d err=%v", nextA, ackA, err)
	}
	nextB, ackB, _, err := producerStore.PeerWatermarks(testContext(t), "consumer-west")
	if err != nil || nextB != 3 || ackB != 2 {
		t.Fatalf("producer->west watermarks next=%d ack=%d err=%v", nextB, ackB, err)
	}

	// Widen east: the durable team-b view backfills without any new delivery.
	changeBody := putJSON(t, east.Handler(), "/v1/subscription", map[string]any{"mode": "explicit", "namespaces": []string{"team-a", "team-b"}}, http.StatusOK)
	var change store.SubscriptionChange
	if err := json.Unmarshal(changeBody, &change); err != nil {
		t.Fatal(err)
	}
	if len(change.BackfilledKeys) != 1 || change.BackfilledKeys[0] != "team-b/beta" {
		t.Fatalf("east widening backfilled wrong keys: %+v", change)
	}
	getJSON(t, east.Handler(), "/v1/imports/team-b/beta", http.StatusOK)

	// A subsequent export still lands on the next contiguous sequence on each stream.
	registerAndExport(t, producer.Handler(), "consumer-east", "svc-c", "team-a", "gamma")
	registerAndExport(t, producer.Handler(), "consumer-west", "svc-c", "team-a", "gamma")
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer-east", map[string]any{}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer-west", map[string]any{}, http.StatusOK)
	nextEast, ackEast, _, err := producerStore.PeerWatermarks(testContext(t), "consumer-east")
	if err != nil || nextEast != 4 || ackEast != 3 {
		t.Fatalf("east stream developed a gap after widening: next=%d ack=%d err=%v", nextEast, ackEast, err)
	}
	nextWest, ackWest, _, err := producerStore.PeerWatermarks(testContext(t), "consumer-west")
	if err != nil || nextWest != 4 || ackWest != 3 {
		t.Fatalf("west stream developed a gap: next=%d ack=%d err=%v", nextWest, ackWest, err)
	}
	getJSON(t, east.Handler(), "/v1/imports/team-a/gamma", http.StatusOK)
}

func TestSubscriptionAuditReportsScopeDriftAndConverges(t *testing.T) {
	database := openStore(t, "consumer")
	application := newTestApp(t, database)
	putJSON(t, application.Handler(), "/v1/subscription", map[string]any{"mode": "explicit", "namespaces": []string{"team-a"}}, http.StatusOK)
	record := exportRecordForApp("producer", "svc-b", "team-b", "beta", 1, false)
	if _, err := database.Receive(testContext(t), "producer", []store.Envelope{
		{PeerID: database.ClusterID(), Sequence: 1, Record: record},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(testContext(t), "producer", 1); err != nil {
		t.Fatal(err)
	}
	// Healthy audit while the out-of-scope record stays only in the remote view.
	report := auditReport(t, application)
	if !report.Healthy() {
		t.Fatalf("filtered stream produced audit findings: %+v", report.Findings)
	}

	// Artificially drift the read model outside the scope; audit must catch it.
	if _, err := database.DB().ExecContext(testContext(t), `INSERT INTO imports(id,namespace,name,decision_revision,ports_json,sources_json,created_at,updated_at)
		VALUES('import:team-b/beta','team-b','beta',1,'[]','[]','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	report = auditReport(t, application)
	if report.Healthy() {
		t.Fatal("audit missed an import outside the subscription scope")
	}
	found := false
	for _, finding := range report.Findings {
		if finding.Code == "IMPORT_OUTSIDE_SCOPE" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected IMPORT_OUTSIDE_SCOPE finding: %+v", report.Findings)
	}

	// Convergence prunes the drift and the audit returns healthy.
	postJSON(t, application.Handler(), "/v1/converge", map[string]any{}, http.StatusOK)
	report = auditReport(t, application)
	if !report.Healthy() {
		t.Fatalf("convergence left audit findings: %+v", report.Findings)
	}
}

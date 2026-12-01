package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"servicefederator/internal/app"
	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

func newTestApp(t *testing.T, database *store.Store) *app.App {
	t.Helper()
	return app.New(app.Config{Store: database})
}

func httptestServer(t *testing.T, application *app.App) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(application.Handler())
	t.Cleanup(server.Close)
	return server
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	return context.Background()
}

func auditReport(t *testing.T, application *app.App) audit.Report {
	t.Helper()
	body := getJSON(t, application.Handler(), "/v1/audit", http.StatusOK)
	var report audit.Report
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatal(err)
	}
	return report
}

func exportRecordForApp(source, serviceUID, namespace, name string, epoch int64, withdrawn bool) store.ExportRecord {
	record := store.ExportRecord{
		ID: source + ":" + serviceUID + ":1", SourceCluster: source, ServiceUID: serviceUID,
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

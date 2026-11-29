package monitoring

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration/internal/monitoringmodel"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
)

type persistenceStub struct {
	snapshot monitoringmodel.PersistenceSnapshot
}

func (stub persistenceStub) IntegrationMonitoringSnapshot(context.Context, time.Time) (monitoringmodel.PersistenceSnapshot, error) {
	return stub.snapshot, nil
}

type traceDetailPersistenceStub struct {
	persistenceStub
	request   monitoringcontract.TraceDetailRequest
	principal monitoringcontract.TraceDetailPrincipal
}

func (stub *traceDetailPersistenceStub) IntegrationTraceDetail(_ context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	stub.request, stub.principal = request, principal
	content := json.RawMessage(`{"status":"ready"}`)
	digest := sha256.Sum256(content)
	return monitoringcontract.TraceDetail{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           request.Owner, OwnerExecutionID: request.OwnerExecutionID, ContentReference: request.ContentReference,
		SpanKind: request.SpanKind, Title: "Integration provider task", Redacted: true, RetrievedAt: time.Now().UTC(),
		Sections: []monitoringcontract.TraceDetailSection{{
			Key: "state", Label: "State", MediaType: monitoringcontract.TraceDetailMediaTypeJSON, Content: content,
			PayloadSHA256: hex.EncodeToString(digest[:]), OriginalBytes: int64(len(content)),
		}},
	}, nil
}

func TestIntegrationProviderPublishesRateQuotaRunWorkerAndDeliveryFacts(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	quota := int64(82)
	snapshot := monitoringmodel.PersistenceSnapshot{
		Run: integrationsdk.ProviderRunSnapshot{
			ObservedAt: now.Format(time.RFC3339Nano), ReadyDue: 7, Failed: 2, FailedDue: 1, Processing: 4, ExpiredProcessing: 1, DeadLetter: 1,
			OldestRunnableDueAt: now.Add(-8 * time.Minute).Format(time.RFC3339Nano), GlobalRateUsed: 16000, GlobalRateLimit: 20000,
			GoogleHTTP429Events5m: 1, GoogleOfficialQuota: integrationsdk.ProviderQuotaSnapshot{Status: integrationsdk.ProviderQuotaStatusAvailable, MaxUsedPercent: &quota},
		},
		DeliveryWindow: monitoringmodel.DeliveryWindow, DeliveryTotal: 100, DeliveryGood: 98, DeliveryBad: 2,
	}
	provider, err := NewProvider(Sources{
		Persistence: persistenceStub{snapshot: snapshot},
		Runtime: func() monitoringmodel.RuntimeSnapshot {
			return monitoringmodel.RuntimeSnapshot{WorkerSlots: 64, WorkerRunning: true, ProviderConfigured: true, ProviderReady: true}
		},
	}, "module")
	if err != nil {
		t.Fatal(err)
	}
	provider.now = func() time.Time { return now }
	observation, err := provider.Observe(t.Context())
	if err != nil || observation.Validate() != nil {
		t.Fatalf("observation=%+v err=%v validate=%v", observation, err, observation.Validate())
	}
	if observation.Status != monitoringcontract.OwnerStatusDegraded || len(observation.Capacities) != 3 || len(observation.Queues) != 1 || len(observation.Dependencies) != 1 || len(observation.SLOInputs) != 1 || len(observation.Controls) != 3 {
		t.Fatalf("observation=%+v", observation)
	}
	values := map[string]monitoringcontract.CapacityObservation{}
	for _, capacity := range observation.Capacities {
		values[capacity.Key] = capacity
	}
	if value := values[capacityGlobalRate]; value.Current == nil || *value.Current != 16000 || value.ConfiguredLimit == nil || *value.ConfiguredLimit != 20000 || value.State != monitoringcontract.CapacityStateWarning {
		t.Fatalf("global rate=%+v", value)
	}
	if value := values[capacityProviderQuota]; value.Current == nil || *value.Current != .82 || value.ConfiguredLimit == nil || *value.ConfiguredLimit != 1 {
		t.Fatalf("provider quota=%+v", value)
	}
	if value := values[capacityWorkerSlots]; value.Current == nil || *value.Current != 3 || value.ConfiguredLimit == nil || *value.ConfiguredLimit != 64 {
		t.Fatalf("worker slots=%+v", value)
	}
	queue := observation.Queues[0]
	if queue.Depth == nil || *queue.Depth != 9 || queue.OldestAgeSeconds == nil || *queue.OldestAgeSeconds != 480 || queue.State != monitoringcontract.QueueStateNotConverging {
		t.Fatalf("queue=%+v", queue)
	}
	if observation.Dependencies[0].State != monitoringcontract.DependencyDegraded || observation.Dependencies[0].ErrorRatio == nil || *observation.Dependencies[0].ErrorRatio != .03 {
		t.Fatalf("provider dependency=%+v", observation.Dependencies[0])
	}
}

func TestIntegrationProviderKeepsUnmatchedQuotaAndStoppedWorkerUnknown(t *testing.T) {
	now := time.Now().UTC()
	provider, err := NewProvider(Sources{
		Persistence: persistenceStub{snapshot: monitoringmodel.PersistenceSnapshot{Run: integrationsdk.ProviderRunSnapshot{
			ObservedAt: now.Format(time.RFC3339Nano), GlobalRateLimit: 20000,
			GoogleOfficialQuota: integrationsdk.ProviderQuotaSnapshot{Status: integrationsdk.ProviderQuotaStatusAvailable},
		}}},
		Runtime: func() monitoringmodel.RuntimeSnapshot {
			return monitoringmodel.RuntimeSnapshot{WorkerSlots: 32, ProviderConfigured: true, ProviderReady: true}
		},
	}, "saas")
	if err != nil {
		t.Fatal(err)
	}
	observation, err := provider.Observe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, capacity := range observation.Capacities {
		if capacity.Key == capacityProviderQuota || capacity.Key == capacityWorkerSlots {
			if capacity.Meta.Availability != monitoringcontract.AvailabilityUnknown || capacity.Current != nil || capacity.ConfiguredLimit != nil {
				t.Fatalf("unknown capacity masqueraded as zero: %+v", capacity)
			}
		}
	}
}

func TestProviderRoutesTraceDetailOnlyToIntegrationSource(t *testing.T) {
	source := &traceDetailPersistenceStub{}
	provider, err := NewProvider(Sources{Persistence: source}, "module")
	if err != nil {
		t.Fatal(err)
	}
	attempt := 1
	request := monitoringcontract.TraceDetailRequest{
		ContractVersion: monitoringcontract.TraceDetailContractVersion, Owner: ownerIntegration, OwnerExecutionID: "run-1",
		ContentReference: "run:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SpanKind:         "integration", OperationKey: "integration.provider.task", Attempt: &attempt,
	}
	principal := monitoringcontract.TraceDetailPrincipal{WorkspaceID: "workspace-a", SubjectID: "operator", RequestID: "0123456789abcdef0123456789abcdef"}
	detail, err := provider.ResolveTraceDetail(t.Context(), request, principal)
	if err != nil || detail.OwnerExecutionID != request.OwnerExecutionID {
		t.Fatalf("detail=%+v err=%v", detail, err)
	}
	if source.request != request || source.principal != principal {
		t.Fatalf("source request=%+v principal=%+v", source.request, source.principal)
	}
	request.Owner = "scheduler"
	if _, err = provider.ResolveTraceDetail(t.Context(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorInvalid {
		t.Fatalf("foreign owner err=%v", err)
	}
}

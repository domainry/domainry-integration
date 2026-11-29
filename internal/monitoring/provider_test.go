package monitoring

import (
	"context"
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

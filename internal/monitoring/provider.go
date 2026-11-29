package monitoring

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/domainry/domainry-integration/internal/monitoringmodel"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	monitoringmodulehost "github.com/domainry/domainry-monitoring-sdk/modulehost"
)

const (
	ownerIntegration            = "integration"
	capacityGlobalRate          = "integration.global_rate"
	capacityProviderQuota       = "integration.provider_quota"
	capacityWorkerSlots         = "integration.worker_slots"
	queueProviderRun            = "integration.provider_run"
	dependencyProvider          = "integration.provider"
	sloProviderDelivery         = "integration.provider_delivery"
	controlPause                = "integration.pause"
	controlReconcile            = "integration.reconcile"
	controlRedrive              = "integration.redrive"
	freshnessSeconds      int64 = 30
)

type PersistenceSource interface {
	IntegrationMonitoringSnapshot(context.Context, time.Time) (monitoringmodel.PersistenceSnapshot, error)
}

type TraceDetailSource interface {
	IntegrationTraceDetail(context.Context, monitoringcontract.TraceDetailRequest, monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error)
}

type Sources struct {
	Persistence PersistenceSource
	Runtime     func() monitoringmodel.RuntimeSnapshot
}

type Provider struct {
	sources    Sources
	descriptor monitoringcontract.OwnerDescriptor
	now        func() time.Time
}

func NewProvider(sources Sources, topology string) (*Provider, error) {
	if sources.Persistence == nil {
		return nil, fmt.Errorf("Integration monitoring persistence source is required")
	}
	if topology != "module" && topology != "saas" {
		return nil, fmt.Errorf("Integration monitoring topology %q is invalid", topology)
	}
	descriptor := monitoringcontract.SealOwnerDescriptor(monitoringcontract.OwnerDescriptor{
		Owner: ownerIntegration, Module: ownerIntegration, Service: "domainry-integration", Topology: topology, FreshnessSeconds: freshnessSeconds,
		CapacityKeys: []string{capacityGlobalRate, capacityProviderQuota, capacityWorkerSlots}, QueueKeys: []string{queueProviderRun},
		DependencyKeys: []string{dependencyProvider}, SLOKeys: []string{sloProviderDelivery}, ControlKeys: []string{controlPause, controlReconcile, controlRedrive},
	})
	return &Provider{sources: sources, descriptor: descriptor, now: func() time.Time { return time.Now().UTC() }}, nil
}

func (provider *Provider) Descriptor() monitoringcontract.OwnerDescriptor { return provider.descriptor }

func (provider *Provider) ResolveTraceDetail(ctx context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	if err := request.Validate(); err != nil || request.Owner != ownerIntegration {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorInvalid, err)
	}
	if err := principal.Validate(); err != nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorDenied, err)
	}
	source, ok := provider.sources.Persistence.(TraceDetailSource)
	if !ok || source == nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, nil)
	}
	detail, err := source.IntegrationTraceDetail(ctx, request, principal)
	if err != nil {
		return monitoringcontract.TraceDetail{}, err
	}
	if err := detail.ValidateFor(request); err != nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	return detail, nil
}

func (provider *Provider) Observe(ctx context.Context) (monitoringcontract.OwnerObservation, error) {
	observedAt := provider.now().UTC()
	snapshot, err := provider.sources.Persistence.IntegrationMonitoringSnapshot(ctx, observedAt)
	if err != nil {
		return monitoringcontract.OwnerObservation{}, err
	}
	sourceAt, err := time.Parse(time.RFC3339Nano, snapshot.Run.ObservedAt)
	if err != nil || sourceAt.IsZero() {
		return monitoringcontract.OwnerObservation{}, fmt.Errorf("Integration monitoring snapshot observed_at is invalid")
	}
	runtime := monitoringmodel.RuntimeSnapshot{}
	if provider.sources.Runtime != nil {
		runtime = provider.sources.Runtime()
	}
	capacities := []monitoringcontract.CapacityObservation{
		globalRateCapacity(snapshot, sourceAt), providerQuotaCapacity(snapshot, sourceAt), workerCapacity(snapshot, runtime, sourceAt),
	}
	queue := providerRunQueue(snapshot, sourceAt)
	dependency := providerDependency(snapshot, runtime, sourceAt)
	slo := providerDeliverySLO(snapshot, sourceAt)
	observation := monitoringcontract.OwnerObservation{
		Descriptor: provider.descriptor, ObservedAt: observedAt,
		Capacities: capacities, Queues: []monitoringcontract.QueueObservation{queue}, Dependencies: []monitoringcontract.DependencyObservation{dependency},
		SLOInputs: []monitoringcontract.SLOInput{slo}, Controls: []monitoringcontract.ControlDescriptor{
			{Key: controlPause, Label: "Pause Integration provider work", Effect: "write", Risk: "medium", Permission: "integration.operations.pause"},
			{Key: controlReconcile, Label: "Reconcile Integration provider work", Effect: "write", Risk: "medium", Permission: "integration.operations.reconcile"},
			{Key: controlRedrive, Label: "Redrive Integration provider work", Effect: "write", Risk: "high", Permission: "integration.operations.redrive"},
		},
	}
	observation.Status = integrationStatus(observation)
	return observation.Normalize(), nil
}

func globalRateCapacity(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.CapacityObservation {
	if snapshot.Run.GlobalRateLimit <= 0 {
		return unknownCapacity(capacityGlobalRate, "rate", "requests_per_minute", "integration.global_rate", "integration_global_rate_limit_invalid")
	}
	return boundedCapacity(capacityGlobalRate, "rate", "provider_rate_admission", "requests_per_minute", "integration.global_rate", observedAt, float64(snapshot.Run.GlobalRateUsed), float64(snapshot.Run.GlobalRateLimit), .70, .85)
}

func providerQuotaCapacity(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.CapacityObservation {
	quota := snapshot.Run.GoogleOfficialQuota
	switch quota.Status {
	case "not_configured":
		return notConfiguredCapacity(capacityProviderQuota, "quota", "ratio", "integration.provider_quota")
	case "unavailable":
		return unknownCapacity(capacityProviderQuota, "quota", "ratio", "integration.provider_quota", firstStable(quota.ErrorCode, "integration_provider_quota_unavailable"))
	case "available":
		if quota.MaxUsedPercent == nil {
			return unknownCapacity(capacityProviderQuota, "quota", "ratio", "integration.provider_quota", "integration_provider_quota_unmatched")
		}
		return boundedCapacity(capacityProviderQuota, "quota", "google_cloud_monitoring", "ratio", "integration.provider_quota", observedAt, float64(*quota.MaxUsedPercent)/100, 1, .70, .85)
	default:
		return unknownCapacity(capacityProviderQuota, "quota", "ratio", "integration.provider_quota", "integration_provider_quota_status_invalid")
	}
}

func workerCapacity(snapshot monitoringmodel.PersistenceSnapshot, runtime monitoringmodel.RuntimeSnapshot, observedAt time.Time) monitoringcontract.CapacityObservation {
	if runtime.WorkerSlots <= 0 {
		return notConfiguredCapacity(capacityWorkerSlots, "concurrency", "workers", "integration.worker_slots")
	}
	if !runtime.WorkerRunning {
		return unknownCapacity(capacityWorkerSlots, "concurrency", "workers", "integration.worker_slots", "integration_provider_worker_not_running")
	}
	current := max(snapshot.Run.Processing-snapshot.Run.ExpiredProcessing, 0)
	return boundedCapacity(capacityWorkerSlots, "concurrency", "provider_worker_leases", "workers", "integration.worker_slots", observedAt, float64(current), float64(runtime.WorkerSlots), .70, .90)
}

func providerRunQueue(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.QueueObservation {
	depth := float64(snapshot.Run.ReadyDue + snapshot.Run.FailedDue + snapshot.Run.ExpiredProcessing)
	queue := monitoringcontract.QueueObservation{
		Key: queueProviderRun, Owner: ownerIntegration, Meta: monitoringcontract.AvailableMeta(observedAt, "provider_runs", "runs", 0),
		Depth: monitoringcontract.Number(depth), CapacityKey: capacityWorkerSlots, State: monitoringcontract.QueueStateStable,
	}
	if value := strings.TrimSpace(snapshot.Run.OldestRunnableDueAt); value != "" {
		if oldest, err := time.Parse(time.RFC3339Nano, value); err == nil {
			queue.OldestAgeSeconds = monitoringcontract.Number(max(observedAt.Sub(oldest).Seconds(), 0))
		}
	}
	if snapshot.Run.DeadLetter > 0 || snapshot.Run.ExpiredProcessing > 0 {
		queue.State = monitoringcontract.QueueStateNotConverging
	}
	return queue
}

func providerDependency(snapshot monitoringmodel.PersistenceSnapshot, runtime monitoringmodel.RuntimeSnapshot, observedAt time.Time) monitoringcontract.DependencyObservation {
	if !runtime.ProviderConfigured {
		return monitoringcontract.DependencyObservation{Key: dependencyProvider, Owner: ownerIntegration, Kind: "provider", Required: true, Meta: monitoringcontract.NotConfiguredMeta("provider_registry", "state"), State: monitoringcontract.DependencyNotConfigured}
	}
	if !runtime.ProviderReady {
		return monitoringcontract.DependencyObservation{Key: dependencyProvider, Owner: ownerIntegration, Kind: "provider", Required: true, Meta: monitoringcontract.UnknownMeta("provider_registry", "state", "integration_provider_unavailable"), State: monitoringcontract.DependencyUnknown}
	}
	result := monitoringcontract.DependencyObservation{Key: dependencyProvider, Owner: ownerIntegration, Kind: "provider", Required: true, Meta: monitoringcontract.AvailableMeta(observedAt, "provider_outcomes", "state", int64(monitoringmodel.DeliveryWindow.Seconds())), State: monitoringcontract.DependencyAvailable}
	rateLimits := snapshot.Run.GoogleHTTP429Events5m + snapshot.Run.GoogleHTTP429ForegroundEvents5m +
		snapshot.Run.GoogleGmailProjectRateLimitEvents5m + snapshot.Run.GoogleGmailProjectRateLimitForegroundEvents5m +
		snapshot.Run.GoogleGmailUserRateLimitEvents5m + snapshot.Run.GoogleGmailUserRateLimitForegroundEvents5m +
		snapshot.Run.FeishuRateLimitEvents5m + snapshot.Run.FeishuRateLimitForegroundEvents5m
	if snapshot.DeliveryTotal > 0 {
		result.ErrorRatio = monitoringcontract.Number(math.Min(float64(snapshot.DeliveryBad+rateLimits)/float64(snapshot.DeliveryTotal), 1))
	}
	if rateLimits > 0 || snapshot.DeliveryBad > 0 || snapshot.Run.DeadLetter > 0 {
		result.State = monitoringcontract.DependencyDegraded
	}
	return result
}

func providerDeliverySLO(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.SLOInput {
	window := snapshot.DeliveryWindow
	if window <= 0 {
		window = monitoringmodel.DeliveryWindow
	}
	return monitoringcontract.SLOInput{
		Key: sloProviderDelivery, Owner: ownerIntegration, Meta: monitoringcontract.AvailableMeta(observedAt, "provider_invocations", "events", int64(window.Seconds())),
		Objective: monitoringcontract.Number(.99), Total: monitoringcontract.Number(float64(snapshot.DeliveryTotal)), Good: monitoringcontract.Number(float64(snapshot.DeliveryGood)), Bad: monitoringcontract.Number(float64(snapshot.DeliveryBad)),
	}
}

func boundedCapacity(key, kind, source, unit, profile string, observedAt time.Time, current, limit, warning, critical float64) monitoringcontract.CapacityObservation {
	state := monitoringcontract.CapacityStateNormal
	ratio := current / limit
	if ratio >= 1 {
		state = monitoringcontract.CapacityStateExhausted
	} else if ratio >= critical {
		state = monitoringcontract.CapacityStateCritical
	} else if ratio >= warning {
		state = monitoringcontract.CapacityStateWarning
	}
	return monitoringcontract.CapacityObservation{Key: key, Owner: ownerIntegration, ResourceKind: kind, Meta: monitoringcontract.AvailableMeta(observedAt, source, unit, 0), Current: monitoringcontract.Number(current), ConfiguredLimit: monitoringcontract.Number(limit), State: state, ThresholdProfile: profile}
}

func unknownCapacity(key, kind, unit, profile, code string) monitoringcontract.CapacityObservation {
	return monitoringcontract.CapacityObservation{Key: key, Owner: ownerIntegration, ResourceKind: kind, Meta: monitoringcontract.UnknownMeta("integration_snapshot", unit, code), State: monitoringcontract.CapacityStateUnknown, ThresholdProfile: profile}
}

func notConfiguredCapacity(key, kind, unit, profile string) monitoringcontract.CapacityObservation {
	return monitoringcontract.CapacityObservation{Key: key, Owner: ownerIntegration, ResourceKind: kind, Meta: monitoringcontract.NotConfiguredMeta("integration_snapshot", unit), State: monitoringcontract.CapacityStateUnknown, ThresholdProfile: profile}
}

func firstStable(value, fallback string) string {
	value = strings.TrimSpace(value)
	if value == "google.monitoring_unavailable" {
		return "google_monitoring_unavailable"
	}
	return fallback
}

func integrationStatus(observation monitoringcontract.OwnerObservation) monitoringcontract.OwnerStatus {
	status := monitoringcontract.OwnerStatusHealthy
	for _, dependency := range observation.Dependencies {
		if dependency.Required && dependency.State == monitoringcontract.DependencyUnavailable {
			return monitoringcontract.OwnerStatusUnavailable
		}
		if dependency.Required && dependency.State != monitoringcontract.DependencyAvailable && dependency.State != monitoringcontract.DependencyNotConfigured {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	for _, capacity := range observation.Capacities {
		if capacity.Meta.Availability == monitoringcontract.AvailabilityUnknown || capacity.State == monitoringcontract.CapacityStateWarning || capacity.State == monitoringcontract.CapacityStateCritical || capacity.State == monitoringcontract.CapacityStateExhausted {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	if observation.Queues[0].State == monitoringcontract.QueueStateNotConverging {
		status = monitoringcontract.OwnerStatusDegraded
	}
	slo := observation.SLOInputs[0]
	if slo.Total != nil && slo.Bad != nil && *slo.Total > 0 && *slo.Bad / *slo.Total > .01 {
		status = monitoringcontract.OwnerStatusDegraded
	}
	return status
}

var _ monitoringmodulehost.Provider = (*Provider)(nil)
var _ monitoringmodulehost.TraceDetailResolver = (*Provider)(nil)

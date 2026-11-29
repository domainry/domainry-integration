package monitoringmodel

import (
	"sync/atomic"
	"time"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
)

const DeliveryWindow = 5 * time.Minute

// PersistenceSnapshot contains installation-wide aggregates only. Connection,
// workspace, invocation, run and payload identities never cross this boundary.
type PersistenceSnapshot struct {
	Run            integrationsdk.ProviderRunSnapshot
	DeliveryWindow time.Duration
	DeliveryTotal  int64
	DeliveryGood   int64
	DeliveryBad    int64
}

type RuntimeSnapshot struct {
	WorkerSlots        int
	WorkerRunning      bool
	ProviderConfigured bool
	ProviderReady      bool
}

// RuntimeState is shared by the source-owned provider and the process that
// actually starts or pauses the Provider worker lanes.
type RuntimeState struct {
	workerSlots        int64
	workerRunning      atomic.Bool
	providerConfigured atomic.Bool
	providerReady      atomic.Bool
}

func NewRuntimeState(workerSlots int, providerConfigured, providerReady bool) *RuntimeState {
	state := &RuntimeState{}
	state.workerSlots = int64(workerSlots)
	state.providerConfigured.Store(providerConfigured)
	state.providerReady.Store(providerReady)
	return state
}

func (state *RuntimeState) SetWorkerRunning(running bool) {
	if state != nil {
		state.workerRunning.Store(running)
	}
}

func (state *RuntimeState) Snapshot() RuntimeSnapshot {
	if state == nil {
		return RuntimeSnapshot{}
	}
	return RuntimeSnapshot{
		WorkerSlots: int(state.workerSlots), WorkerRunning: state.workerRunning.Load(),
		ProviderConfigured: state.providerConfigured.Load(), ProviderReady: state.providerReady.Load(),
	}
}

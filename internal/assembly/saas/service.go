package saas

import (
	"context"
	"fmt"
	"net/http"
	"time"

	workerplatform "github.com/domainry/domainry-foundation/worker"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	moduleassembly "github.com/domainry/domainry-integration/internal/assembly/module"
	saashttp "github.com/domainry/domainry-integration/internal/transport/http/saas"
)

type Service struct {
	Binding integrationsdk.Binding
	Handler http.Handler
	Workers integrationsdk.LocalWorkers
}

type Options = moduleassembly.Options

func Open(ctx context.Context, application integrationsdk.ApplicationRef, host modulehost.Host, serviceToken string, configured ...Options) (*Service, error) {
	binding, err := moduleassembly.OpenHosted(ctx, application, host, integrationsdk.DeploymentModeSaaS, configured...)
	if err != nil {
		return nil, err
	}
	handler, err := saashttp.NewHandler(binding, serviceToken)
	if err != nil {
		_ = binding.Close(context.WithoutCancel(ctx))
		return nil, err
	}
	workerBinding, ok := binding.(integrationsdk.LocalWorkerBinding)
	if !ok {
		_ = binding.Close(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("Integration SaaS local binding exposes no worker boundary")
	}
	workers, ok := workerBinding.LocalWorkers()
	if !ok || workers == nil {
		_ = binding.Close(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("Integration SaaS local binding exposes no workers")
	}
	return &Service{Binding: binding, Handler: handler, Workers: workers}, nil
}

func (s *Service) StartWorkers(ctx context.Context, interval time.Duration, limit int) <-chan struct{} {
	if interval <= 0 {
		interval = time.Second
	}
	if limit <= 0 || limit > 500 {
		limit = 25
	}
	processes := []struct {
		name    string
		process func(context.Context, int) (int, error)
	}{{"events", s.Workers.ProcessDueEvents}, {"provider_tasks", s.Workers.ProcessDueProviderTasks}, {"reconciliations", s.Workers.ProcessDueReconciliations}, {"credential_expirations", s.Workers.ProcessDueCredentialExpirations}}
	done := make([]<-chan struct{}, 0, len(processes))
	for _, item := range processes {
		item := item
		done = append(done, workerplatform.StartNamedLoop(ctx, workerplatform.Identity{Owner: "integration", Name: item.name}, interval, func(tickCtx context.Context) (workerplatform.TickResult, error) {
			processed, err := item.process(tickCtx, limit)
			return workerplatform.TickResult{Worked: processed > 0, ProcessedCount: processed}, err
		}))
	}
	joined := workerplatform.Join(done...)
	if lifecycle, ok := s.Binding.(interface{ SetMonitoringProviderWorkerRunning(bool) }); ok {
		lifecycle.SetMonitoringProviderWorkerRunning(true)
		observed := make(chan struct{})
		go func() {
			defer close(observed)
			<-joined
			lifecycle.SetMonitoringProviderWorkerRunning(false)
		}()
		return observed
	}
	return joined
}

// BindSubjectLifecyclePersistence enables owner-side subject erasure only after
// the SaaS deployment has installed Lifecycle's shared request and step tables
// in this service's database.
func (s *Service) BindSubjectLifecyclePersistence(ctx context.Context) error {
	if s == nil || s.Binding == nil {
		return fmt.Errorf("Integration SaaS binding is unavailable")
	}
	binder, ok := s.Binding.(integrationsdk.SubjectLifecyclePersistenceBinding)
	if !ok {
		return fmt.Errorf("Integration SaaS binding exposes no shared subject lifecycle persistence binder")
	}
	return binder.BindSubjectLifecyclePersistence(ctx)
}

func (s *Service) Close(ctx context.Context) error {
	if s == nil || s.Binding == nil {
		return nil
	}
	return s.Binding.Close(ctx)
}

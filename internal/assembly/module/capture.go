package moduleassembly

import (
	"encoding/json"
	"fmt"
	"strings"

	connector "github.com/domainry/domainry-connector-sdk"

	"github.com/domainry/domainry-integration-sdk/modulehost"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
)

// DevelopmentCapture is supplied by the trusted process composition root.
// The host injects constructors; Integration never imports concrete Providers.
type DevelopmentCapture struct {
	project      bool
	usageHash    string
	Grants       map[string]map[string]string
	Offline      bool
	Constructors map[string]func(connector.Transport) (connector.Adapter, error)
	Environment  string
	RuntimeID    string
	TenantID     string
	Targets      map[string]string
	SMTP         func(connector.Transport) (connector.Adapter, error)
	Webhook      func(connector.Transport) (connector.Adapter, error)
}

// CaptureFromEnvironment parses only host configuration. The composition root
// supplies constructors for selected targets. Partial configuration must never
// silently select the standard network transport.
func CaptureFromEnvironment(getenv func(string) string) (*DevelopmentCapture, error) {
	mail, out := getenv("INTEGRATION_CAPTURE_SMTP_KEY"), getenv("INTEGRATION_CAPTURE_WEBHOOK_KEY")
	tenant, runtimeID := getenv("INTEGRATION_CAPTURE_TENANT_ID"), getenv("INTEGRATION_CAPTURE_RUNTIME_ID")
	if raw := getenv("INTEGRATION_CAPTURE_OFFLINE_TARGETS"); raw != "" {
		if mail != "" || out != "" || getenv("INTEGRATION_ENVIRONMENT") != "development" || runtimeID == "" || strings.TrimSpace(runtimeID) != runtimeID {
			return nil, capture.ErrDenied
		}
		var entries []struct {
			Key    string `json:"key"`
			Target string `json:"target"`
		}
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		if !json.Valid([]byte(raw)) || decoder.Decode(&entries) != nil {
			return nil, capture.ErrDenied
		}
		targets := make(map[string]string, len(entries))
		for _, entry := range entries {
			if _, ok := targets[entry.Key]; ok {
				return nil, capture.ErrDenied
			}
			targets[entry.Key] = entry.Target
		}
		if _, err := capture.NewOfflinePolicy(tenant, targets); err != nil {
			return nil, err
		}
		return &DevelopmentCapture{Offline: true, Environment: "development", TenantID: tenant, RuntimeID: runtimeID, Targets: targets}, nil
	}
	if mail == "" && out == "" && tenant == "" && runtimeID == "" {
		return nil, nil
	}
	if getenv("INTEGRATION_ENVIRONMENT") != "development" || runtimeID == "" || strings.TrimSpace(runtimeID) != runtimeID || mail == out {
		return nil, fmt.Errorf("explicit development runtime, tenant and distinct capture keys required")
	}
	targets := map[string]string{}
	if mail != "" {
		targets[mail] = "email/smtp"
	}
	if out != "" {
		targets[out] = "webhook/http"
	}
	if _, err := capture.NewPolicy(tenant, targets); err != nil {
		return nil, err
	}
	return &DevelopmentCapture{Environment: "development", RuntimeID: runtimeID, TenantID: tenant, Targets: targets}, nil
}

func captureRegistry(base modulehost.ProviderRegistry, runtimeID string, opts *DevelopmentCapture) (modulehost.ProviderRegistry, *capture.Policy, error) {
	if opts == nil {
		return base, nil, nil
	}
	if runtimeID == "" || opts.Environment != "development" || opts.RuntimeID != runtimeID {
		return nil, nil, capture.ErrDenied
	}
	if opts.Offline {
		return offlineRegistry(opts)
	}
	policy, err := capture.NewPolicy(opts.TenantID, opts.Targets)
	if err != nil {
		return nil, nil, err
	}
	registry := connector.NewRegistry()
	added := map[string]bool{}
	for _, kind := range opts.Targets {
		if added[kind] {
			continue
		}
		build := opts.Webhook
		if kind == "email/smtp" {
			build = opts.SMTP
		}
		if build == nil {
			return nil, nil, fmt.Errorf("no development constructor for %s", kind)
		}
		a, err := build(capture.Transport{})
		if err != nil {
			return nil, nil, err
		}
		if a == nil || a.Descriptor().ConnectorKey+"/"+a.Descriptor().ProviderKey != kind {
			return nil, nil, capture.ErrDenied
		}
		if err := registry.Register(a); err != nil {
			return nil, nil, err
		}
		added[kind] = true
	}
	registry.Freeze()
	return captureProviders{base, registry}, policy, nil
}

// Preserve other providers exactly as registered, including optional interfaces.
// Never fall back to real mail or webhooks, even for unregistered providers.
type captureProviders struct{ base, local modulehost.ProviderRegistry }

func (r captureProviders) Provider(kind, name string) (connector.Adapter, bool) {
	if kind == "email" || kind == "webhook" {
		return r.local.Provider(kind, name)
	}
	return r.base.Provider(kind, name)
}
func (r captureProviders) Descriptors() []connector.ProviderDescriptor {
	out := r.local.Descriptors()
	for _, d := range r.base.Descriptors() {
		if d.ConnectorKey != "email" && d.ConnectorKey != "webhook" {
			out = append(out, d)
		}
	}
	return out
}

// WithDevelopmentCapture binds only the selected transports. The original
// factory remains immutable and cannot be switched after startup.
func (f *Factory) WithDevelopmentCapture(smtp, webhook func(connector.Transport) (connector.Adapter, error)) (*Factory, error) {
	if f.options.captureConfigError != nil {
		return nil, f.options.captureConfigError
	}
	if f.options.DevelopmentCapture == nil {
		return nil, fmt.Errorf("development capture requires explicit targets")
	}
	bound := NewFactory(f.options)
	c := bound.options.DevelopmentCapture
	for _, kind := range c.Targets {
		switch kind {
		case "email/smtp":
			if smtp == nil {
				return nil, fmt.Errorf("missing SMTP capture constructor")
			}
			c.SMTP = smtp
		case "webhook/http":
			if webhook == nil {
				return nil, fmt.Errorf("missing webhook capture constructor")
			}
			c.Webhook = webhook
		default:
			return nil, capture.ErrDenied
		}
	}
	return bound, nil
}

type captureScopeHost interface {
	DevelopmentCaptureScope() (environment, tenantID string)
}

func authorizeCaptureHost(host modulehost.Host, c *DevelopmentCapture) error {
	if c == nil {
		return nil
	}
	scoped, ok := host.(captureScopeHost)
	if !ok {
		return fmt.Errorf("Runtime host cannot establish development capture scope")
	}
	environment, tenantID := scoped.DevelopmentCaptureScope()
	if environment != "development" || tenantID == "" || tenantID != c.TenantID {
		return capture.ErrDenied
	}
	return nil
}

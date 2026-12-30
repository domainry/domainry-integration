package moduleassembly

import (
	"context"
	"fmt"
	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"maps"
	"strings"
)

// WithOfflineProviders accepts development constructors from the composition
// root. No host credential resolver, real transport or fallback registry is
// passed to them. Unselected packages are never instantiated.
func (f *Factory) WithOfflineProviders(constructors map[string]func(connector.Transport) (connector.Adapter, error)) (*Factory, error) {
	if f.options.captureConfigError != nil {
		return nil, f.options.captureConfigError
	}
	c := f.options.DevelopmentCapture
	if c == nil || !c.Offline {
		return nil, capture.ErrDenied
	}
	for _, pair := range c.Targets {
		if constructors[pair] == nil {
			return nil, fmt.Errorf("missing offline provider %s", pair)
		}
	}
	bound := NewFactory(f.options)
	bound.options.DevelopmentCapture.Constructors = maps.Clone(constructors)
	return bound, nil
}

func offlineRegistry(opts *DevelopmentCapture) (modulehost.ProviderRegistry, *capture.Policy, error) {
	p, err := capture.NewOfflinePolicy(opts.TenantID, opts.Targets)
	if err != nil {
		return nil, nil, err
	}
	reg := connector.NewRegistry()
	controls := map[string]capture.Control{}
	for _, pair := range opts.Targets {
		build := opts.Constructors[pair]
		if build == nil {
			return nil, nil, fmt.Errorf("offline constructor unavailable for %s", pair)
		}
		a, b, _ := strings.Cut(pair, "/")
		if _, ok := reg.Provider(a, b); ok {
			continue
		}
		adapter, err := build(capture.Transport{})
		if err != nil {
			return nil, nil, err
		}
		if adapter == nil {
			return nil, nil, capture.ErrDenied
		}
		d := adapter.Descriptor()
		if d.ConnectorKey != a || d.ProviderKey != b || len(d.SecretFields) != 0 || len(d.ConfigFields) != 1 || d.ConfigFields[0].Key != capture.ProfileKey {
			return nil, nil, capture.ErrDenied
		}
		control, ok := adapter.(capture.Control)
		if !ok {
			return nil, nil, capture.ErrDenied
		}
		controls[pair] = control
		if err := reg.Register(adapter); err != nil {
			return nil, nil, err
		}
	}
	reg.Freeze()
	return reg, p.WithControls(controls).WithGrants(opts.Grants), nil
}

// WithOfflineProject takes its scope from Runtime on OpenModule, never from
// browser input. A development binary cannot silently run in standard mode.
func (f *Factory) WithOfflineProject(usageHash string, targets map[string]string, grants map[string]map[string]string, constructors map[string]func(connector.Transport) (connector.Adapter, error)) (*Factory, error) {
	if !connector.ValidSHA256(usageHash) || f.options.captureConfigError != nil || f.options.DevelopmentCapture != nil || len(targets) == 0 || len(targets) != len(grants) {
		return nil, capture.ErrDenied
	}
	for key, pair := range targets {
		if len(grants[key]) == 0 || constructors[pair] == nil {
			return nil, capture.ErrDenied
		}
	}
	options := f.options
	options.DevelopmentCapture = &DevelopmentCapture{Offline: true, Environment: "development", Targets: targets, Grants: grants, Constructors: constructors, project: true, usageHash: usageHash}
	return NewFactory(options), nil
}

func cloneGrants(src map[string]map[string]string) map[string]map[string]string {
	out := maps.Clone(src)
	for key, m := range out {
		out[key] = maps.Clone(m)
	}
	return out
}

// Even an unrelated management operation cannot open or seal a real secret
// in a development installation.
type offlineSecrets struct{}

func (offlineSecrets) EncryptSecretMaterial(context.Context, string, string, string) (string, error) {
	return "", capture.ErrDenied
}
func (offlineSecrets) DecryptSecretMaterial(context.Context, string, string, string) (string, error) {
	return "", capture.ErrDenied
}
func (offlineSecrets) ResolveSecretReferences(context.Context, string, map[string]string) (map[string]string, error) {
	return nil, capture.ErrDenied
}

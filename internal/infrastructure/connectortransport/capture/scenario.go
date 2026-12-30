package capture

import (
	"context"
	"encoding/json"
	"maps"
	"strings"
	"time"
)

// Scenario is a single-use unit of work. A provider can only transform the
// snapshot selected by Integration. It never receives SQL or tenant selectors.
type Scenario struct {
	Tenant, Connection, Command, Fingerprint string
	Revision                                 int64
	Before, After, Reply                     json.RawMessage
}

func (Transport) RunScenario(ctx context.Context, change func([]byte) ([]byte, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s, _ := ctx.Value(scopeKey{}).(*Scope)
	if s == nil || s.Scenario == nil || s.Observed || change == nil {
		return ErrDenied
	}
	s.Observed = true
	next, err := change(append([]byte(nil), s.Scenario.Before...))
	if err != nil {
		return err
	}
	if len(next) > 4<<20 || !json.Valid(next) || s.Operation == "test_connection" {
		return ErrDenied
	}
	s.Scenario.After = append([]byte(nil), next...)
	return ctx.Err()
}

// A local probe cannot mutate state or claim vendor connectivity.
func (Transport) ProbeScenario(ctx context.Context) error {
	s, _ := ctx.Value(scopeKey{}).(*Scope)
	if s == nil || s.Scenario == nil || s.Observed || s.Operation != "test_connection" {
		return ErrDenied
	}
	s.Observed = true
	return ctx.Err()
}

// Controls live on the original instance, never in the SDK business registry.
type Control interface {
	ChangeGranted(context.Context, string, []byte, map[string]string) error
	PreviewConnection(string, []byte, map[string]string) ([]byte, error)
}
type EventSigner interface {
	SignScenarioEvent(context.Context, []byte, string, time.Time) ([]byte, map[string][]string, error)
}

func (p *Policy) WithControls(controls map[string]Control) *Policy {
	copy := *p
	copy.controls = maps.Clone(controls)
	return &copy
}
func (p *Policy) Control(tenant, key string) (Control, error) {
	if !p.Offline() || p.tenant != tenant {
		return nil, ErrDenied
	}
	c := p.controls[p.targets[key]]
	if c == nil {
		return nil, ErrDenied
	}
	return c, nil
}

func (p *Policy) ConnectorKey(key string) string {
	kind, _, _ := strings.Cut(p.targets[key], "/")
	return kind
}

type EventSource interface {
	EventSigner
	DrainScenarioEvents([]byte, func(id, kind string) (bool, error)) ([]byte, error)
}

func (p *Policy) EventSources() map[string]EventSource {
	out := map[string]EventSource{}
	if !p.Offline() {
		return out
	}
	for key, grants := range p.grants {
		for name, digest := range grants {
			if strings.HasPrefix(name, "event/") && digest != "" {
				if src, ok := p.controls[p.targets[key]].(EventSource); ok {
					out[key] = src
				}
				break
			}
		}
	}
	return out
}

func (p *Policy) Grants(key string) map[string]string {
	if p.grants == nil {
		return nil
	}
	result := map[string]string{}
	maps.Copy(result, p.grants[key])
	return result
}

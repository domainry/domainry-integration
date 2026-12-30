package capture

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/url"
	"strings"
)

// Policy is an immutable copy of the host allowlist. Keys are installation
// connection keys, never a wildcard or a client-supplied destination.
type Policy struct {
	grants   map[string]map[string]string
	controls map[string]Control
	gate     chan struct{}
	offline  bool
	tenant   string
	targets  map[string]string
}

func NewPolicy(tenant string, targets map[string]string) (*Policy, error) {
	if tenant == "" || strings.TrimSpace(tenant) != tenant || len(targets) == 0 {
		return nil, ErrDenied
	}
	return newPolicy(tenant, targets, false)
}

// NewOfflinePolicy denies every unlisted connection, including other connector
// families. Unlike selective SMTP capture it cannot be mixed with live adapters.
func NewOfflinePolicy(tenant string, targets map[string]string) (*Policy, error) {
	if tenant == "" || strings.TrimSpace(tenant) != tenant || len(targets) == 0 {
		return nil, ErrDenied
	}
	return newPolicy(tenant, targets, true)
}
func (p *Policy) Offline() bool { return p != nil && p.offline }
func newPolicy(tenant string, targets map[string]string, offline bool) (*Policy, error) {
	p := &Policy{gate: make(chan struct{}, 1), offline: offline, tenant: tenant, targets: make(map[string]string, len(targets))}
	for key, kind := range targets {
		if key == "" || strings.TrimSpace(key) != key || (!offline && kind != "email/smtp" && kind != "webhook/http") || !validPair(kind) {
			return nil, ErrDenied
		}
		p.targets[key] = kind
	}
	return p, nil
}

// Check is also required before replaying an existing invocation.
func (p *Policy) Check(tenant, key, connector, provider string) (bool, error) {
	if p == nil {
		return false, nil
	}
	kind, ok := p.targets[key]
	if !p.offline && !ok && connector != "email" && connector != "webhook" {
		return false, nil
	}
	if !ok || tenant != p.tenant || (provider != "" && kind != connector+"/"+provider) || !strings.HasPrefix(kind, connector+"/") {
		return false, ErrDenied
	}
	return true, nil
}

func validPair(pair string) bool {
	kind, name, ok := strings.Cut(pair, "/")
	return ok && kind != "" && name != "" && !strings.Contains(name, "/") && !strings.ContainsAny(pair, " \t\n\r")
}

const ProfileKey = "development_profile"
const Profile = "offline-v1"

func (p *Policy) Defaults(kind string) map[string]any {
	if p.Offline() {
		return map[string]any{ProfileKey: Profile}
	}
	return Defaults(kind)
}
func (p *Policy) ValidateTarget(kind string, cfg map[string]any, secrets int) error {
	if !p.Offline() {
		return ValidateTarget(kind, cfg, secrets)
	}
	if len(cfg) != 1 || cfg[ProfileKey] != Profile || secrets != 0 {
		return ErrDenied
	}
	return nil
}
func Defaults(kind string) map[string]any {
	if kind == "email" {
		return map[string]any{"host": Host, "from_email": "preview@example.invalid"}
	}
	return map[string]any{"url": URL}
}

func ValidateTarget(kind string, cfg map[string]any, secrets int) error {
	if secrets != 0 {
		return ErrDenied
	}
	for k, v := range Defaults(kind) {
		if cfg[k] != v {
			return fmt.Errorf("%w: unexpected %s", ErrDenied, k)
		}
	}
	if cfg["username"] != nil && cfg["username"] != "" || cfg["headers"] != nil || cfg["signature_algorithm"] != nil && cfg["signature_algorithm"] != "" {
		return ErrDenied
	}
	return nil
}

func (p *Policy) BoundaryHash(runtimeID string) string {
	identity := struct {
		RuntimeID, Mode, Tenant string
		Grants                  map[string]map[string]string
		Targets                 map[string]string
	}{RuntimeID: runtimeID, Mode: "standard"}
	if p != nil {
		identity.Mode = "capture"
		if p.offline {
			identity.Mode = "offline-v1"
			identity.Grants = p.grants
		}
		identity.Tenant = p.tenant
		identity.Targets = p.targets
	}
	data, _ := json.Marshal(identity)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func (p *Policy) Reserved(key string) bool { return p != nil && p.targets[key] != "" }

// RejectReservedDestination prevents replaying a copied preview configuration
// through a standard transport. This does not establish that a vendor account
// is live. The test-only host is reserved even with a custom path or port.
func RejectReservedDestination(kind string, cfg map[string]any) error {
	if _, reserved := cfg[ProfileKey]; reserved {
		return ErrDenied
	}
	var host string
	switch strings.TrimSpace(kind) {
	case "email":
		host, _ = cfg["host"].(string)
		if name, _, err := net.SplitHostPort(strings.TrimSpace(host)); err == nil {
			host = name
		}
	case "webhook":
		raw, _ := cfg["url"].(string)
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u == nil {
			return fmt.Errorf("invalid webhook URL")
		}
		host = u.Hostname()
	default:
		return nil
	}
	name := strings.TrimRight(strings.ToLower(strings.TrimSpace(host)), ".")
	if name == Host || strings.HasSuffix(name, "."+Host) {
		return ErrDenied
	}
	return nil
}

// Lock serializes the short, local-only read/transform/commit cycle. No
// external I/O runs under this gate. The database revision is checked as well.
func (p *Policy) Lock(ctx context.Context) (func(), error) {
	if !p.Offline() {
		return func() {}, nil
	}
	select {
	case p.gate <- struct{}{}:
		return func() { <-p.gate }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// WithGrants restricts each logical connection even when several keys use
// the same adapter. Contract mismatches and absent operations fail closed.
func (p *Policy) WithGrants(grants map[string]map[string]string) *Policy {
	copy := *p
	copy.grants = maps.Clone(grants)
	for key, values := range copy.grants {
		copy.grants[key] = maps.Clone(values)
	}
	return &copy
}
func (p *Policy) CheckOperation(key, op, mode, digest string) error {
	if !p.Offline() || p.grants == nil {
		return nil
	}
	if p.grants[key]["op/"+op] != mode+":"+digest {
		return ErrDenied
	}
	return nil
}
func (p *Policy) CheckEvent(key, name string) error {
	if !p.Offline() || p.grants == nil {
		return nil
	}
	if p.grants[key]["event/"+name] == "" {
		return ErrDenied
	}
	return nil
}

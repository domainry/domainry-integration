package integration

import (
	"context"
	"encoding/json"
	isdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	"github.com/domainry/domainry-orm/query"
	"slices"
	"strings"
	"time"
)

// ReleaseCheck is a tenant-scoped read of owner-managed facts. The composition
// root supplies the requirements, never the HTTP client. No token or provider
// response is returned. This method must never send a billable probe.
func (s *ManagementStore) ReleaseCheck(ctx context.Context, tenant, key, connector, provider string, requirements []string) string {
	c, e := s.GetConnection(ctx, tenant, key)
	if e != nil || tenant == "" || c.TenantID != tenant || c.ConnectorKey != connector || c.ProviderKey != provider || c.Status != "active" {
		return "connection_missing_or_inactive"
	}
	if c.Config["development_profile"] != nil || s.delivery == nil || s.delivery.capture.Reserved(key) {
		return "development_only"
	}
	a, ok := s.delivery.providers.Provider(connector, provider)
	if !ok {
		return "provider_unavailable"
	}
	d := a.Descriptor()
	for _, field := range d.SecretFields {
		if field.Required && strings.TrimSpace(c.SecretRefs[field.Key]) == "" {
			return "secret_missing"
		}
	}
	for _, field := range d.ConfigFields {
		if field.Required && len(field.Default) == 0 && absent(c.Config[field.Key]) {
			return "configuration_missing"
		}
	}
	for _, r := range requirements {
		p := strings.Split(r, ":")
		if len(p) < 2 || p[1] == "" {
			return "invalid_requirement"
		}
		switch p[0] {
		case "tool":
			if len(p) != 3 || !toolBound(c.Config, provider, p[1], p[2]) {
				return "tool_unbound_" + p[1]
			}
		case "config":
			found := false
			for _, name := range p[1:] {
				if !absent(c.Config[name]) {
					found = true
				}
			}
			if !found {
				return "missing_" + p[1]
			}
		case "secret":
			if strings.TrimSpace(c.SecretRefs[p[1]]) == "" {
				return "missing_" + p[1]
			}
		case "event":
			subscriptions, err := s.ListWebhookSubscriptions(ctx, tenant)
			if err != nil || !slices.ContainsFunc(subscriptions, func(sub isdk.WebhookSubscription) bool {
				return sub.Status == "active" && sub.ConnectorKey == connector && sub.ConnectionKey == key && slices.Contains(sub.EventTypes, p[1])
			}) {
				return "event_unbound"
			}
		case "resource":
			if len(p) != 3 || !s.hasBinding(ctx, tenant, key, provider, p[1], p[2], c.Config) {
				return "resource_unbound"
			}
		default:
			return "invalid_requirement"
		}
	}
	stmt, args, e := query.NewSelectBuilder(s.dialect, "_integration_invocations").Columns("status", "metadata_json", "updated_at").Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connector_key", connector), query.Equal("provider_key", provider), query.Equal("connection_key", key), query.Equal("operation", connectionTestOperation))).OrderBy(query.Descending("updated_at"), query.Descending("created_at")).Limit(1).Build()
	if e != nil {
		return "probe_unavailable"
	}
	var status, raw string
	var at int64
	if s.database.QueryRowContext(ctx, stmt, args...).Scan(&status, &raw, &at) != nil {
		return "probe_required"
	}
	revision, e := s.probeRevision(ctx, c)
	if e != nil {
		return "configuration_changed"
	}
	return releaseReceipt(status, raw, c.UpdatedAt, revision, time.Since(time.UnixMilli(at)))
}

func absent(v any) bool {
	switch x := v.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(x) == ""
	case []any:
		return len(x) == 0
	case map[string]any:
		return len(x) == 0
	}
	return false
}
func releaseReceipt(status, raw, updated, revision string, age time.Duration) string {
	var m map[string]any
	if status != "succeeded" || json.Unmarshal([]byte(raw), &m) != nil {
		return "probe_failed"
	}
	if m["connection_updated_at"] != updated || m["credential_revision"] != revision || age < 0 || age > 24*time.Hour {
		return "probe_stale"
	}
	if m["kind"] != nil || m["configuration_only"] == true || m["livemode"] == false || m["unavailable"] != nil || m["check_failure"] != nil {
		return "external_unverified"
	}
	return "ready"
}
func (s *ManagementStore) hasBinding(ctx context.Context, tenant, key, provider, kind, object string, config map[string]any) bool {
	// For a configured form require the exact resource, not another form in the account.
	if kind == "form" {
		id, _ := config["survey_id"].(string)
		if id == "" {
			return false
		}
		owner, err := s.delivery.lookupResource(ctx, s.database, tenant, key, resourceHash(provider, kind, id))
		return err == nil && owner.Object == object && owner.Status == "active" && owner.Parent == ""
	}
	stmt, args, e := query.NewSelectBuilder(s.dialect, schema.IntegrationResourceTable).Columns("resource_hash", "status", "object_key", "parent_hash").Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.Equal("provider", provider), query.Equal("resource_kind", kind))).OrderBy(query.Descending("revision")).Build()
	if e != nil {
		return false
	}
	rows, e := s.database.QueryContext(ctx, stmt, args...)
	if e != nil {
		return false
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var hash, status, obj, parent string
		if rows.Scan(&hash, &status, &obj, &parent) != nil {
			return false
		}
		if seen[hash] {
			continue
		}
		seen[hash] = true
		if status == "active" && obj == object && parent == "" {
			return true
		}
	}
	return false
}

func toolBound(config map[string]any, provider, alias, effect string) bool {
	if alias == "" {
		return false
	}
	switch provider {
	case "mcp":
		var names []string
		raw, err := json.Marshal(config["allowed_tools"])
		return err == nil && json.Unmarshal(raw, &names) == nil && slices.Contains(names, alias) && effect == "approved"
	case "composio":
		var tools map[string]struct{ Slug, Version, Effect string }
		raw, err := json.Marshal(config["tools"])
		if err != nil || json.Unmarshal(raw, &tools) != nil {
			return false
		}
		m := tools[alias]
		return m.Slug != "" && m.Version != "" && (effect == "read" || effect == "write") && m.Effect == effect
	}
	return false
}

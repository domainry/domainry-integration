package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"time"

	connectorapi "github.com/domainry/domainry-connector-sdk"
	isdk "github.com/domainry/domainry-integration-sdk"
	service "github.com/domainry/domainry-integration/internal/domain/integration/service"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	"github.com/domainry/domainry-orm/query"
)

// ReleaseCheck is a tenant-scoped read of owner-managed facts. The composition
// root supplies the requirements, never the HTTP client. No token or provider
// response is returned. This method must never send a billable probe.
func (s *ManagementStore) ReleaseCheck(ctx context.Context, tenant, key, connector, provider string, requirements []string) string {
	c, e := s.GetConnection(ctx, tenant, key)
	if e != nil || tenant == "" || c.TenantID != tenant || c.ConnectorKey != connector || c.ProviderKey != provider || c.Status != "active" {
		return "connection_missing_or_inactive"
	}
	if c.Config["development_profile"] != nil || s.delivery != nil && s.delivery.capture.Reserved(key) {
		return "development_only"
	}
	if s.delivery == nil || s.delivery.providers == nil {
		return "provider_unavailable"
	}
	a, ok := s.delivery.providers.Provider(connector, provider)
	if !ok || a == nil {
		return "provider_unavailable"
	}
	if _, ok := a.(connectorapi.ConnectionTester); !ok {
		return "probe_unsupported"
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
	credentials, err := s.credentialReadiness(ctx, c, true)
	if err != nil || credentials.state == "unconfigured" {
		return "credential_unavailable"
	}
	if credentials.state != "configured" {
		return credentials.state
	}
	evidence := []string{}
	var storage []connectorapi.OperationDescriptor
	if connector == "payment" && provider == "stripe" {
		evidence = append(evidence, "live")
		if !absent(c.Config["probe_price_id"]) {
			evidence = append(evidence, "price")
		}
		if !absent(c.Config["probe_webhook_id"]) {
			evidence = append(evidence, "webhook")
		}
	}
	for _, r := range requirements {
		p := strings.Split(r, ":")
		if len(p) < 2 || p[1] == "" {
			return "invalid_requirement"
		}
		switch p[0] {
		case "storage":
			if len(p) != 2 || !storageOperation(connector, provider, p[1]) {
				return "invalid_requirement"
			}
			op, ok := providerOperation(d, p[1])
			if !ok || op.Mode != connectorapi.ModeCall {
				return "operation_unavailable"
			}
			storage = append(storage, op)
		case "probe":
			if len(p) != 2 || !(provider == "slack" && p[1] == "workspace" || provider == "s3" && p[1] == "bucket") {
				return "invalid_requirement"
			}
			evidence = append(evidence, p[1])
		case "oauth":
			if len(p) != 2 {
				return "invalid_requirement"
			}
			if _, available := providerOperation(d, p[1]); !available {
				return "operation_unavailable"
			}
			required, ok := connectorapi.ResolveOAuthOperationScopes(a, p[1])
			if !ok || len(required) == 0 {
				return "oauth_unknown"
			}
			stmt, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").Columns("granted_scopes_json").Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.Equal("updated_at", timestampMillis(c.UpdatedAt)))).Limit(1).Build()
			var raw sql.NullString
			if err != nil || s.database.QueryRowContext(ctx, stmt, args...).Scan(&raw) != nil || !grantMatches(raw, required) {
				return "oauth_missing_" + p[1]
			}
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
			if provider == "stripe" {
				events, _ := c.Config["probe_webhook_events"].(string)
				if !slices.ContainsFunc(strings.Split(events, ","), func(v string) bool { return strings.TrimSpace(v) == p[1] }) {
					return "webhook_event_unverified"
				}
				evidence = append(evidence, "webhook")
			}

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
	if len(storage) > 0 && !slices.Contains(evidence, "bucket") {
		return "invalid_requirement"
	}
	latest, e := s.latestInvocation(ctx, c, connectionTestOperation)
	if e == sql.ErrNoRows {
		return "probe_required"
	}
	if e != nil {
		return "probe_unavailable"
	}
	revision, e := s.probeRevision(ctx, c)
	if e != nil {
		return "configuration_changed"
	}
	if state := releaseReceipt(latest.status, latest.metadata, c.UpdatedAt, revision, time.Since(time.UnixMilli(latest.updatedAt)), evidence...); state != "ready" {
		return state
	}
	for _, op := range storage {
		want := storageTarget{Updated: c.UpdatedAt, Credential: revision, Provider: d.ProviderRevision, Contract: op.ContractSHA256}
		call, err := s.latestInvocation(ctx, c, op.Key)
		if err != nil && err != sql.ErrNoRows {
			return "probe_unavailable"
		}
		if state := want.readiness(op.Key, call, time.Now()); state != "ready" {
			return state
		}
	}
	return "ready"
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
func releaseReceipt(status, raw, updated, revision string, age time.Duration, evidence ...string) string {
	if status == string(isdk.DeliveryStatusRunning) {
		return "probe_incomplete"
	}
	var m map[string]any
	if status != "succeeded" || json.Unmarshal([]byte(raw), &m) != nil {
		return "probe_failed"
	}
	if m["connection_updated_at"] != updated || m["credential_revision"] != revision || age < 0 || age > 24*time.Hour {
		return "probe_stale"
	}
	if updated == "" || revision == "" || m["tester_succeeded"] != true {
		return "external_unverified"
	}
	for _, key := range []string{"capture", "kind", "unavailable", "check_failure"} {
		if _, found := m[key]; found {
			return "external_unverified"
		}
	}
	for key, expected := range map[string]bool{"external_verified": true, "connected": true, "partial": false, "configuration_only": false, "livemode": true} {
		if v, found := m[key]; found && v != expected {
			return "external_unverified"
		}
	}
	for _, resource := range evidence {
		switch resource {
		case "workspace", "bucket":
			if m["resource_check"] != "resource:"+resource {
				return "unverified_" + resource
			}
		case "price", "webhook":
			if m[resource+"_checked"] != true {
				return "unverified_" + resource
			}
		case "live":
			if m["livemode"] != true {
				return "unverified_live"
			}
		default:
			return "invalid_requirement"
		}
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
		return err == nil && owner.Record != "" && owner.Object == object && owner.Status == "active" && owner.Parent == ""
	}
	stmt, args, e := query.NewSelectBuilder(s.dialect, schema.IntegrationResourceTable).Columns("resource_hash", "status", "object_key", "parent_hash", "record_id", "external_id").Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.Equal("provider", provider), query.Equal("resource_kind", kind))).OrderBy(query.Descending("revision")).Build()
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
		var hash, status, obj, parent, record, external string
		if rows.Scan(&hash, &status, &obj, &parent, &record, &external) != nil {
			return false
		}
		if seen[hash] {
			continue
		}
		seen[hash] = true
		if status == "active" && obj == object && parent == "" && record != "" && external != "" && hash == resourceHash(provider, kind, external) {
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

func grantMatches(raw sql.NullString, required [][]string) bool {
	var granted []string
	return raw.Valid && json.Unmarshal([]byte(raw.String), &granted) == nil && service.OAuthScopeState(granted, true, required) == "ready"
}

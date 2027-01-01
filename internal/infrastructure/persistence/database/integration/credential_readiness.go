package integration

import (
	"context"
	"database/sql"
	"strings"
	"time"

	sdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-orm/query"
)

type credentialReadiness struct {
	state  string
	expiry time.Time
}

// The caller has already authorized this connection. Only deployment-owned
// connections can reference environment variables. Never decrypt materials,
// refresh OAuth grants or dispatch a probe while checking readiness.
func (s *ManagementStore) credentialReadiness(ctx context.Context, c sdk.Connection, allowEnvironment bool) (credentialReadiness, error) {
	result := credentialReadiness{state: "unconfigured"}
	refs := c.SecretRefs
	if allowEnvironment {
		refs = make(map[string]string, len(c.SecretRefs))
		for field, reference := range c.SecretRefs {
			reference = strings.TrimSpace(reference)
			if strings.HasPrefix(reference, "env:") {
				if _, err := environmentSecret(reference); err != nil {
					return credentialReadiness{state: "credential_unavailable"}, nil
				}
				continue
			}
			refs[field] = reference
		}
	}
	keys, applicationKey, err := connectionAccountSecretReferences(refs)
	if err != nil {
		return result, nil
	}
	if applicationKey != "" {
		app, ciphertext, err := s.oauthApplication(ctx, c.TenantID, applicationKey)
		if err != nil || !app.Configured || strings.TrimSpace(app.ClientID) == "" || ciphertext == "" ||
			app.ConnectorKey != c.ConnectorKey || app.ProviderKey != c.ProviderKey {
			return credentialReadiness{state: "credential_unavailable"}, nil
		}
	}
	for _, key := range keys {
		secret, err := s.getSecret(ctx, c.TenantID, key)
		if err != nil {
			return result, err
		}
		if secret.Status != "active" {
			result.state = "credential_unavailable"
			return result, nil
		}
		if secret.ExpiresAt != "" {
			expiry, err := time.Parse(time.RFC3339, secret.ExpiresAt)
			if err != nil {
				result.state = "credential_expired"
				return result, nil
			}
			if result.expiry.IsZero() || expiry.Before(result.expiry) {
				result.expiry = expiry
			}
			if !expiry.After(time.Now()) {
				result.state = "credential_expired"
				return result, nil
			}
		}
		if allowEnvironment && strings.HasPrefix(secret.ValueRef, "env:") {
			if _, err := environmentSecret(secret.ValueRef); err != nil {
				result.state = "credential_unavailable"
				return result, nil
			}
			continue
		}
		if !secret.Configured || !strings.HasPrefix(secret.ValueRef, "material:") {
			return result, nil
		}
		statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_secret_materials").Columns("secret_key").
			Where(query.And(query.Equal("tenant_id", c.TenantID), query.Equal("secret_key", key))).Limit(1).Build()
		if err != nil {
			return result, err
		}
		var material string
		if err = s.database.QueryRowContext(ctx, statement, args...).Scan(&material); err == sql.ErrNoRows {
			return result, nil
		} else if err != nil {
			return result, err
		}
	}
	result.state = "configured"
	return result, nil
}

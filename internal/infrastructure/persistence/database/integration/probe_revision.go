package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-orm/query"
)

// Use the same opaque marker at creation and rotation. A fingerprint of
// credential material must never enter invocation history.
func newCredentialRevision() (string, error) {
	return randomOwnerToken("credential_")
}

func (s *ManagementStore) probeRevision(ctx context.Context, c sdk.Connection) (string, error) {
	stmt, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").Columns("credential_revision").Where(query.And(query.Equal("tenant_id", c.TenantID), query.Equal("connection_key", c.Key), query.Equal("updated_at", timestampMillis(c.UpdatedAt)))).Build()
	if err != nil {
		return "", err
	}
	var revision sql.NullString
	if err = s.database.QueryRowContext(ctx, stmt, args...).Scan(&revision); err != nil {
		return "", fmt.Errorf("read tested connection revision: %w", err)
	}
	return revision.String, nil
}

// One bounded metadata query for the already authorized page. Only return
// whether a receipt is historical. Never return the internal marker.
func (s *OperationsStore) projectProbeHistory(ctx context.Context, tenant string, items []model.Invocation) error {
	keys := []string{}
	for _, v := range items {
		if v.Metadata["credential_revision"] != nil {
			keys = append(keys, v.ConnectionKey)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	stmt, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").Columns("connection_key", "credential_revision").Where(query.And(query.Equal("tenant_id", strings.TrimSpace(tenant)), query.In("connection_key", stringsToAny(keys)...))).Build()
	if err != nil {
		return err
	}
	rows, err := s.database.QueryContext(ctx, stmt, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	current := map[string]string{}
	for rows.Next() {
		var key string
		var rev sql.NullString
		if err := rows.Scan(&key, &rev); err != nil {
			return err
		}
		current[key] = rev.String
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, item := range items {
		if rev, found := item.Metadata["credential_revision"]; found {
			value, ok := current[item.ConnectionKey]
			item.Metadata["credential_changed"] = !ok || value != rev
			delete(item.Metadata, "credential_revision")
		}
	}
	return nil
}

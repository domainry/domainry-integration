package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/domainry/domainry-integration-sdk/modulehost"
	"github.com/domainry/domainry-orm/query"
	"github.com/domainry/domainry-orm/sqlhost"
)

// A manual rotation, revocation or expiry changes the effective connection,
// even when its secret reference is unchanged. Invalidate old probes and
// fence stream sessions within the same owner transaction. Do not include
// provider-managed refreshes in this administrative credential lifecycle.
func refreshSecretDependents(ctx context.Context, database sqlhost.DBTX, dialect modulehost.Dialect, subjectLifecycle *SubjectLifecyclePersistence, tenantID, secretKey string, now time.Time) ([]string, error) {
	statement, args, err := query.NewSelectBuilder(dialect, "_integration_connections").Columns("connection_key", "secret_refs_json").Where(query.Equal("tenant_id", strings.TrimSpace(tenantID))).Build()
	if err != nil {
		return nil, err
	}
	rows, err := database.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	var keys []string

	for rows.Next() {
		var connectionKey, refsJSON string

		if err := rows.Scan(&connectionKey, &refsJSON); err != nil {
			_ = rows.Close()
			return nil, err
		}
		refs := map[string]string{}
		if json.Unmarshal([]byte(refsJSON), &refs) != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("decode Integration connection secret references")
		}
		for _, ref := range refs {
			if ref == "secret:"+strings.TrimSpace(secretKey) {
				keys = append(keys, connectionKey)

				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	sort.Strings(keys)
	for _, connectionKey := range keys {
		revision, err := randomOwnerToken("credential_")
		if err != nil {
			return nil, err
		}
		statement, args, err := query.NewUpdateBuilder(dialect, "_integration_connections").
			Set("credential_revision", revision).
			Where(query.And(subjectRowsWriteAllowed(subjectLifecycle, dialect, tenantID, "_integration_connections", ownerID("connection_", tenantID, connectionKey)), query.Equal("tenant_id", tenantID), query.Equal("connection_key", connectionKey))).Build()
		if err != nil {
			return nil, err
		}
		result, err := database.ExecContext(ctx, statement, args...)
		if err != nil {
			return nil, err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return nil, fmt.Errorf("connection changed while updating secret dependencies")
		}
		if err := restartConnectionStreams(ctx, database, dialect, subjectLifecycle, tenantID, connectionKey, now); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

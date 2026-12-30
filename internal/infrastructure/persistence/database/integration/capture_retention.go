package integration

import (
	"context"
	"database/sql"
	"time"

	"github.com/domainry/domainry-integration-sdk/modulehost"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	"github.com/domainry/domainry-orm/query"
)

type retentionExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// ExpireCaptureSummaries runs on development startup and within capture completion
// transactions. Keep the original invocation identity, timestamps and delivery
// result for idempotent replay. No scheduled worker or write on read is needed.
func ExpireCaptureSummaries(ctx context.Context, db retentionExecutor, dialect modulehost.Dialect, policy *capture.Policy, now time.Time) error {
	if policy == nil {
		return nil
	}
	if policy.Offline() {
		remove, values, err := query.NewDeleteBuilder(dialect, scenarioTable).Where(query.And(query.Equal("tenant_id", policy.TenantID()), query.LessThanOrEqual("expires_at", now.UnixMilli()))).Build()
		if err != nil {
			return err
		}
		if _, err = db.ExecContext(ctx, remove, values...); err != nil {
			return err
		}
	}
	statement, args, err := query.NewUpdateBuilder(dialect, schema.IntegrationInvocationsTable).
		Set("metadata_json", capture.ExpiredMetadata).
		Set("capture_expires_at", int64(0)).
		Where(query.And(
			query.Equal("tenant_id", policy.TenantID()),
			query.GreaterThan("capture_expires_at", int64(0)),
			query.LessThanOrEqual("capture_expires_at", now.UnixMilli()),
			query.In("status", "succeeded", "failed"),
		)).Build()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, statement, args...)
	return err
}

package integration

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/domainry/domainry-orm/query"
)

func (s *OperationsStore) ProcessDueEvents(ctx context.Context, workerID string, limit int) (int, error) {
	if strings.TrimSpace(workerID) == "" {
		return 0, fmt.Errorf("Integration event worker ID is required")
	}
	if limit <= 0 || limit > 500 {
		limit = 25
	}
	drainErr := s.drainScenarioEvents(ctx, limit)
	now := time.Now().UTC()
	nowMillis := now.UnixMilli()
	due, args, err := query.NewSelectBuilder(s.dialect, "_integration_events").
		Columns("event_id", "tenant_id", "status", "fencing_token").
		Where(query.Or(
			query.And(query.In("status", "received", "failed", "awaiting_resource"), query.Or(query.Equal("next_retry_at", int64(0)), query.LessThanOrEqual("next_retry_at", nowMillis))),
			query.And(query.Equal("status", "processing"), query.Or(query.Equal("lease_expires_at", int64(0)), query.LessThanOrEqual("lease_expires_at", nowMillis))),
		)).OrderBy(query.Ascending("received_at")).Limit(limit).Build()
	if err != nil {
		return 0, err
	}
	rows, err := s.database.QueryContext(ctx, due, args...)
	if err != nil {
		return 0, fmt.Errorf("list due Integration events: %w", err)
	}
	type candidate struct {
		id, tenantID, status string
		fencingToken         int64
	}
	candidates := []candidate{}
	for rows.Next() {
		var value candidate
		if err := rows.Scan(&value.id, &value.tenantID, &value.status, &value.fencingToken); err != nil {
			_ = rows.Close()
			return 0, err
		}
		candidates = append(candidates, value)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	processed := 0
	var firstErr error
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return processed, err
		}
		claim, claimArgs, err := query.NewUpdateBuilder(s.dialect, "_integration_events").
			Set("status", "processing").Set("lease_owner", workerID).Set("lease_expires_at", now.Add(30*time.Second).UnixMilli()).
			Set("fencing_token", candidate.fencingToken+1).Set("updated_at", nowMillis).
			Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, candidate.tenantID, "_integration_events", candidate.id), query.And(query.Equal("event_id", candidate.id), query.Equal("tenant_id", candidate.tenantID), query.Equal("status", candidate.status), query.Equal("fencing_token", candidate.fencingToken)))).Build()
		if err != nil {
			return processed, err
		}
		result, err := s.database.ExecContext(ctx, claim, claimArgs...)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if affected, _ := result.RowsAffected(); affected != 1 {
			continue
		}
		event, err := s.GetEvent(ctx, candidate.tenantID, candidate.id)
		if err == nil {
			_, err = s.processEvent(ctx, event, nil)
		}
		processed++
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil {
		firstErr = drainErr
	}
	return processed, firstErr
}

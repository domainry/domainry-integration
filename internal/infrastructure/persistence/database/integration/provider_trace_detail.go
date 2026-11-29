package integration

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-integration/internal/monitoringmodel"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	"github.com/domainry/domainry-orm/query"
)

const (
	integrationTraceDetailOwner    = "integration"
	integrationTraceDetailSpanKind = "integration"
)

type providerRunTraceDetailRow struct {
	RunKind, ConnectorKey, ProviderKey, TaskKey, OperationKey, ContractSHA256 string
	ProgressJSON                                                              sql.NullString
	Status, LastErrorCode                                                     string
	AttemptCount, TraceAttempt                                                int
	DueAt, LastSuccessAt, CreatedAt, UpdatedAt                                int64
}

// IntegrationTraceDetail resolves an opaque provider-run selector inside the
// authenticated workspace. Provider state/payload, connection identity,
// credentials, leases, fencing and the durable Trace context never leave the
// Integration owner boundary.
func (s *ManagementStore) IntegrationTraceDetail(ctx context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	if s == nil || s.database == nil || s.dialect == nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, nil)
	}
	expectedKind, validOperation := integrationTraceRunKind(request.OperationKey)
	if err := request.Validate(); err != nil || request.Owner != integrationTraceDetailOwner || request.SpanKind != integrationTraceDetailSpanKind || strings.TrimSpace(request.OwnerExecutionID) == "" || request.Attempt == nil || request.Step != nil || !validOperation {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorInvalid, err)
	}
	if err := principal.Validate(); err != nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorDenied, err)
	}
	if request.ContentReference != monitoringmodel.ContentReference("run", request.OwnerExecutionID) {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, providerRunTable).
		Columns("run_kind", "connector_key", "provider_key", "task_key", "operation_key", "contract_sha256", "progress_json", "status", "last_error_code", "attempt_count", "trace_attempt", "due_at", "last_success_at", "created_at", "updated_at").
		Where(query.And(query.Equal("workspace_id", principal.WorkspaceID), query.Equal("trace_execution_id", request.OwnerExecutionID))).Limit(1).Build()
	if err != nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	var row providerRunTraceDetailRow
	err = s.database.QueryRowContext(ctx, statement, args...).Scan(
		&row.RunKind, &row.ConnectorKey, &row.ProviderKey, &row.TaskKey, &row.OperationKey, &row.ContractSHA256, &row.ProgressJSON,
		&row.Status, &row.LastErrorCode, &row.AttemptCount, &row.TraceAttempt, &row.DueAt, &row.LastSuccessAt, &row.CreatedAt, &row.UpdatedAt,
	)
	if err == sql.ErrNoRows || err == nil && row.RunKind != expectedKind {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}
	if err != nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	if *request.Attempt < 1 || *request.Attempt > row.TraceAttempt {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}
	definition, err := integrationTraceDetailSection("definition", "Provider run", map[string]any{
		"run_kind": row.RunKind, "connector_key": row.ConnectorKey, "provider_key": row.ProviderKey,
		"task_key": row.TaskKey, "operation_key": row.OperationKey, "contract_sha256": row.ContractSHA256,
	})
	if err != nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	stateValue := map[string]any{
		"status": row.Status, "requested_attempt": *request.Attempt, "execution_count": row.TraceAttempt, "failed_attempts": row.AttemptCount,
		"last_error_code": row.LastErrorCode, "due_at": integrationTraceTime(row.DueAt), "last_success_at": integrationTraceTime(row.LastSuccessAt),
		"created_at": integrationTraceTime(row.CreatedAt), "updated_at": integrationTraceTime(row.UpdatedAt),
	}
	if progress, ok, progressErr := integrationTraceProgress(row.ProgressJSON); progressErr != nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, progressErr)
	} else if ok {
		stateValue["progress"] = progress
	}
	state, err := integrationTraceDetailSection("state", "Current durable state", stateValue)
	if err != nil {
		return monitoringcontract.TraceDetail{}, integrationTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	return monitoringcontract.TraceDetail{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           request.Owner, OwnerExecutionID: request.OwnerExecutionID, ContentReference: request.ContentReference,
		SpanKind: request.SpanKind, Title: "Integration provider run", Sections: []monitoringcontract.TraceDetailSection{definition, state},
		Redacted: true, RetrievedAt: time.Now().UTC(),
	}, nil
}

func integrationTraceRunKind(operation string) (string, bool) {
	switch strings.TrimSpace(operation) {
	case providerTaskTraceOperation:
		return providerRunKindState, true
	case providerCommitTraceOperation:
		return providerRunKindCommit, true
	case providerStreamTraceOperation:
		return providerRunKindStream, true
	default:
		return "", false
	}
}

func integrationTraceProgress(raw sql.NullString) (connector.BackgroundProgress, bool, error) {
	if !raw.Valid || strings.TrimSpace(raw.String) == "" || strings.TrimSpace(raw.String) == "{}" {
		return connector.BackgroundProgress{}, false, nil
	}
	var progress connector.BackgroundProgress
	if err := json.Unmarshal([]byte(raw.String), &progress); err != nil {
		return progress, false, err
	}
	if err := progress.Validate(); err != nil {
		return progress, false, err
	}
	return progress, true, nil
}

func integrationTraceTime(value int64) any {
	if value == 0 {
		return nil
	}
	return time.UnixMilli(value).UTC()
}

func integrationTraceDetailSection(key, label string, value any) (monitoringcontract.TraceDetailSection, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	originalBytes, truncated := int64(len(payload)), false
	if len(payload) > monitoringcontract.TraceDetailMaxSectionBytes {
		digest := sha256.Sum256(payload)
		payload, err = json.Marshal(map[string]any{"truncated": true, "original_bytes": originalBytes, "content_sha256": hex.EncodeToString(digest[:])})
		if err != nil {
			return monitoringcontract.TraceDetailSection{}, err
		}
		truncated = true
	}
	digest := sha256.Sum256(payload)
	return monitoringcontract.TraceDetailSection{
		Key: key, Label: label, MediaType: monitoringcontract.TraceDetailMediaTypeJSON, Content: payload,
		PayloadSHA256: hex.EncodeToString(digest[:]), OriginalBytes: originalBytes, Truncated: truncated,
		RedactionLabels: []string{"provider_payload", "provider_state", "connection", "credential", "runtime_trace_context", "lease", "fencing"},
	}, nil
}

func integrationTraceDetailError(code monitoringcontract.TraceDetailErrorCode, err error) error {
	return monitoringcontract.NewTraceDetailError(code, err)
}

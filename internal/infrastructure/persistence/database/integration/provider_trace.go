package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	"github.com/domainry/domainry-integration/internal/monitoringmodel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	providerTaskTraceOperation   = "integration.provider.task"
	providerCommitTraceOperation = "integration.provider.commit"
	providerStreamTraceOperation = "integration.provider.stream"
)

func providerRunExecutionID(workspaceID, runKind, connectionKey, runKey string) string {
	return ownerID("integrationrun_", workspaceID, strings.TrimSpace(runKind)+"\x00"+strings.TrimSpace(connectionKey)+"\x00"+strings.TrimSpace(runKey))
}

func durableProviderTraceContext(ctx context.Context, executionID string) (string, error) {
	ctx = requestcontext.WithOwnerExecutionID(ctx, strings.TrimSpace(executionID))
	encoded, err := json.Marshal(telemetry.CaptureAsyncLink(ctx))
	if err != nil {
		return "", fmt.Errorf("encode Integration Provider durable trace context: %w", err)
	}
	return string(encoded), nil
}

type providerTraceWork struct {
	executionID, traceContext, runKind string
	traceAttempt                       int
	dueAt                              int64
}

func startProviderRunTrace(ctx context.Context, work providerTraceWork, now time.Time) (context.Context, trace.Span) {
	operation := providerTaskTraceOperation
	switch work.runKind {
	case providerRunKindCommit:
		operation = providerCommitTraceOperation
	case providerRunKindStream:
		operation = providerStreamTraceOperation
	}
	link := parseProviderTraceContext(work.traceContext)
	if link.OwnerExecutionID == "" {
		link.OwnerExecutionID = work.executionID
	}
	ctx = requestcontext.WithOwnerExecutionID(ctx, work.executionID)
	wait := now.Sub(time.UnixMilli(work.dueAt))
	if wait < 0 {
		wait = 0
	}
	return telemetry.StartAsyncSpan(ctx, "github.com/domainry/domainry-integration/provider", operation, link,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("domainry.owner", "integration"),
			attribute.String("domainry.module", "integration"),
			attribute.String("domainry.operation.key", operation),
			attribute.String("domainry.operation.kind", "execute"),
			attribute.String("domainry.span.kind", "integration"),
			attribute.String("domainry.execution_id", work.executionID),
			attribute.String("domainry.content.reference", monitoringmodel.ContentReference("run", work.executionID)),
			attribute.Int("domainry.attempt", work.traceAttempt),
			attribute.Float64("domainry.queue.wait_ms", float64(wait)/float64(time.Millisecond)),
		),
	)
}

func finishProviderRunTrace(span trace.Span, outcome string, err error) {
	if span == nil {
		return
	}
	outcome = strings.TrimSpace(outcome)
	if outcome == "" {
		outcome = "completed"
	}
	if err != nil {
		outcome = "error"
		code := "integration.provider_run_failed"
		if providerCode, ok := connector.ProviderErrorCodeOf(err); ok {
			code = providerCode
		}
		span.SetStatus(codes.Error, code)
		span.SetAttributes(attribute.String("domainry.error.code", code), attribute.String("domainry.error.kind", "integration_provider"))
	}
	span.SetAttributes(attribute.String("domainry.outcome", outcome))
	span.End()
}

func parseProviderTraceContext(raw string) telemetry.AsyncLink {
	var payload map[string]any
	if strings.TrimSpace(raw) == "" || json.Unmarshal([]byte(raw), &payload) != nil {
		return telemetry.AsyncLink{}
	}
	return telemetry.ParseAsyncLink(payload)
}

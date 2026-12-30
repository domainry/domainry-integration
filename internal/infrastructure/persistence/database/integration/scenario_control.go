package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	connector "github.com/domainry/domainry-connector-sdk"
	"sort"
	"time"

	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-orm/query"
)

type localEventContext struct{}

// ManageScenario is a development-only administrative port. Only event IDs
// from the saved snapshot can enter the normal signed inbound pipeline.
func (s *OperationsStore) ManageScenario(ctx context.Context, tenant, key, command string, input json.RawMessage) (json.RawMessage, error) {
	access, ok := integrationmodel.AccessScopeFromContext(ctx)
	if !ok || !access.Valid() || access.TenantID != tenant || !access.Unrestricted || access.DeniedAll || len(access.DeniedOrgIDs)+len(access.DeniedUserIDs) > 0 {
		return nil, capture.ErrDenied
	}
	var req struct{ Action, ID, Target string }
	if len(input) > 1<<20 || json.Unmarshal(input, &req) != nil || req.Action == "" {
		return nil, capture.ErrDenied
	}
	permission := integrationmodel.DevelopmentPermission(req.Action)
	if access.PermissionKey != permission {
		return nil, capture.ErrDenied
	}
	p := s.delivery.capture
	control, err := p.Control(tenant, key)
	if err != nil {
		return nil, err
	}
	release, err := p.Lock(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	conn, err := s.delivery.connection(ctx, integrationmodel.DeliveryRequest{TenantID: tenant, ConnectionKey: key, ConnectorKey: p.ConnectorKey(key)})
	if err != nil {
		return nil, err
	}
	if req.Action == "inspect" || req.Action == "dispatch" {
		raw, _, err := s.delivery.readScenario(ctx, tenant, key, scenarioSnapshot)
		if err != nil {
			return nil, err
		}
		if req.Action == "inspect" {
			return control.PreviewConnection(key, raw, p.Grants(key))
		}
		signer, ok := control.(capture.EventSigner)
		if !ok || req.ID == "" {
			return nil, capture.ErrDenied
		}
		value, err := s.deliverScenarioEvent(ctx, signer, tenant, key, conn.ConnectorKey, req.ID, raw)
		if err != nil {
			return nil, err
		}
		return json.Marshal(map[string]string{"event_id": value.Event.EventID, "status": value.Event.Status})
	}
	if len(command) == 0 || len(command) > 128 {
		return nil, capture.ErrDenied
	}
	const op = "development.control"
	id := "control-" + scenarioHash(op, []byte(command), access.ActorID)
	if raw, _, err := s.delivery.readScenario(ctx, tenant, key, id); err != nil {
		return nil, err
	} else if len(raw) > 0 {
		return s.delivery.replayScenario(ctx, tenant, key, id, op, input, access.ActorID)
	}
	ctx, unit, err := p.Begin(ctx, tenant, key, conn.ConnectorKey, conn.ProviderKey, op, id)
	if err != nil {
		return nil, err
	}
	if err := s.delivery.loadScenario(ctx, unit, input, access.ActorID); err != nil {
		return nil, err
	}
	change := input
	var link connector.DevelopmentTarget
	if req.Target != "" {
		if req.Action != "receive" {
			return nil, capture.ErrDenied
		}
		link, err = connector.ResolveDevelopmentTarget(req.Target, tenant, access.ActorID, key)
		if err != nil {
			return nil, capture.ErrDenied
		}
		change, _ = json.Marshal(map[string]any{"action": "receive", "inbound": developmentInbound(link)})
	}
	if err := unit.Verify(control.ChangeGranted(ctx, key, change, p.Grants(key))); err != nil {
		return nil, err
	}
	unit.Scenario.Reply = json.RawMessage(`{"applied":true}`)
	// An object-level create has no local target yet. Return the exact
	// generated event ID for signed delivery and command replay in both modes.
	if req.Action == "receive" {
		var snapshot struct{ Events []struct{ ID string } }
		if json.Unmarshal(unit.Scenario.After, &snapshot) != nil || len(snapshot.Events) == 0 {
			return nil, capture.ErrDenied
		}
		generated := snapshot.Events[len(snapshot.Events)-1].ID
		if generated == "" {
			return nil, capture.ErrDenied
		}
		unit.Scenario.Reply, _ = json.Marshal(map[string]any{"applied": true, "event_id": generated})
	}
	tx, err := s.transactions.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if req.Action == "reset" {
		stmt, args, err := query.NewDeleteBuilder(s.dialect, scenarioTable).Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.NotEqual("state_key", scenarioSnapshot))).Build()
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, stmt, args...); err != nil {
			return nil, fmt.Errorf("reset scenario: %w", err)
		}
	}
	if link.Record != "" {
		resource := developmentResource(link.Object, link.ExternalReference())
		raw, _ := json.Marshal(link.Record)
		var existing string
		where := query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.Equal("state_key", resource))
		check, params, e := query.NewSelectBuilder(s.dialect, scenarioTable).Columns("value_json").Where(where).Build()
		if e != nil {
			return nil, e
		}
		e = tx.QueryRowContext(ctx, check, params...).Scan(&existing)
		if e != nil && e != sql.ErrNoRows {
			return nil, e
		}
		if existing != "" && existing != string(raw) {
			return nil, capture.ErrDenied
		}
		stmt, args, e := query.NewDeleteBuilder(s.dialect, scenarioTable).Where(where).Build()
		if e != nil {
			return nil, e
		}
		if _, e = tx.ExecContext(ctx, stmt, args...); e != nil {
			return nil, e
		}
		stmt, args, e = query.NewInsertBuilder(s.dialect, scenarioTable).Columns("tenant_id", "connection_key", "state_key", "revision", "value_json", "expires_at").Values(tenant, key, resource, link.Version, string(raw), unit.ExpiresAt().UnixMilli()).Build()
		if e != nil {
			return nil, e
		}
		if _, e = tx.ExecContext(ctx, stmt, args...); e != nil {
			return nil, e
		}
	}
	if err := s.delivery.commitScenario(ctx, tx, unit); err != nil {
		return nil, err
	}
	if err := ExpireCaptureSummaries(ctx, tx, s.dialect, p, time.Now()); err != nil {
		return nil, err
	}
	return unit.Scenario.Reply, tx.Commit()
}

func developmentInbound(link connector.DevelopmentTarget) map[string]any {
	inbound := map[string]any{"reference": link.ExternalReference(), "text": link.Label}
	if len(link.Fields) == 0 {
		return inbound
	}
	keys := make([]string, 0, len(link.Fields))
	for field := range link.Fields {
		keys = append(keys, field)
	}
	sort.Strings(keys)
	answers := make([]map[string]any, 0, len(keys))
	for _, field := range keys {
		value := link.Fields[field]
		kind := "INPUT_TEXT"
		switch value.(type) {
		case bool, int, int64, float64, json.Number:
			kind = "INPUT_NUMBER"
		}
		answers = append(answers, map[string]any{"key": field, "label": field, "type": kind, "value": value})
	}
	inbound["answers"] = answers
	return inbound
}

func developmentResource(object, external string) string {
	return "resource-" + scenarioHash("link", []byte(external), object)
}

func (s *OperationsStore) attachDevelopmentLink(ctx context.Context, r integrationmodel.WebhookRequest, provider string, v connector.VerifiedWebhook) (json.RawMessage, error) {
	m, found, err := s.eventMapping(ctx, integrationmodel.Event{TenantID: r.TenantID, Provider: provider, EventType: v.EventType, Payload: v.Payload})
	if err != nil || !found || m.RecordIDPath == "" {
		return v.Payload, err
	}
	var payload map[string]any
	if json.Unmarshal(v.Payload, &payload) != nil {
		return nil, capture.ErrDenied
	}
	external, ok := integrationPayloadPath(payload, m.RecordIDPath)
	if !ok {
		return nil, capture.ErrDenied
	}
	record, _, err := s.delivery.readScenario(ctx, r.TenantID, r.ConnectionKey, developmentResource(m.ObjectKey, fmt.Sprint(external)))
	if err != nil {
		return nil, err
	}
	if len(record) == 0 {

		return v.Payload, nil
	}
	origin, ok := payload["_integration_context"].(map[string]any)
	if !ok {
		return nil, capture.ErrDenied
	}
	var id string
	if json.Unmarshal(record, &id) != nil || id == "" {
		return nil, capture.ErrDenied
	}
	origin["linked_record"] = id
	return json.Marshal(payload)
}

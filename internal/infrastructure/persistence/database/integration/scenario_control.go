package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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
	var req struct{ Action, ID string }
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
	if err := unit.Verify(control.ChangeGranted(ctx, key, input, p.Grants(key))); err != nil {
		return nil, err
	}
	unit.Scenario.Reply = json.RawMessage(`{"applied":true}`)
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
	if err := s.delivery.commitScenario(ctx, tx, unit); err != nil {
		return nil, err
	}
	if err := ExpireCaptureSummaries(ctx, tx, s.dialect, p, time.Now()); err != nil {
		return nil, err
	}
	return unit.Scenario.Reply, tx.Commit()
}

package integration

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	connector "github.com/domainry/domainry-connector-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"time"

	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	"github.com/domainry/domainry-orm/query"
	"github.com/domainry/domainry-orm/sqlhost"
)

func scenarioActor(ctx context.Context, r integrationmodel.ProviderCallRequest) string {
	var content string
	if r.Content != nil {
		content = fmt.Sprintf("%x:%s:%s", sha256.Sum256(r.Content.Data), r.Content.SHA256, r.Content.ContentType)
	}
	facts, _ := connector.DevelopmentProjectionFromContext(ctx)
	raw, _ := json.Marshal([]any{facts, content, r.ActorID, r.RoleKey, r.Source, r.PersistenceMode, r.GuardedCallSHA256(), r.ExpectedConnection})
	return string(raw)
}

const scenarioTable = schema.IntegrationScenarioTable
const scenarioSnapshot = "snapshot"

type scenarioReply struct {
	Fingerprint string          `json:"fingerprint"`
	Result      json.RawMessage `json:"result,omitempty"`
}

func scenarioHash(op string, payload []byte, actor string) string {
	raw, _ := json.Marshal([]string{op, actor, string(payload)})
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func (s *DeliveryStore) readScenario(ctx context.Context, tenant, key, resource string) (json.RawMessage, int64, error) {
	if !s.capture.Offline() || s.capture.TenantID() != tenant || !s.capture.Reserved(key) {
		return nil, 0, capture.ErrDenied
	}
	stmt, args, err := query.NewSelectBuilder(s.dialect, scenarioTable).Columns("value_json", "revision", "expires_at").Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.Equal("state_key", resource))).Build()
	if err != nil {
		return nil, 0, err
	}
	var raw string
	var rev, expires int64
	err = s.database.QueryRowContext(ctx, stmt, args...).Scan(&raw, &rev, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	if expires <= time.Now().UnixMilli() {
		return nil, rev, nil
	}
	return json.RawMessage(raw), rev, nil
}

func (s *DeliveryStore) loadScenario(ctx context.Context, scope *capture.Scope, body []byte, actor string) error {
	sc := scope.Scenario
	if sc == nil {
		return nil
	}
	sc.Fingerprint = scenarioHash(scope.Operation, body, actor)
	var err error
	sc.Before, sc.Revision, err = s.readScenario(ctx, sc.Tenant, sc.Connection, scenarioSnapshot)
	return err
}

// ensureOfflineScenario creates the first development snapshot lazily. The
// offline provider adapters already contain deterministic business fixtures,
// but RunScenario requires a persisted snapshot before it will execute. This
// bootstrap is internal to Integration and never accepts a user-supplied
// provider payload or secret.
func (s *DeliveryStore) ensureOfflineScenario(ctx context.Context, tenant, key, connectorKey, providerKey string) error {
	if s.capture == nil || !s.capture.Offline() {
		return nil
	}
	raw, _, err := s.readScenario(ctx, tenant, key, scenarioSnapshot)
	if err != nil || len(raw) != 0 {
		return err
	}
	control, err := s.capture.Control(tenant, key)
	if err != nil {
		return err
	}
	const input = `{"action":"reset"}`
	id := "bootstrap-" + scenarioHash("development.bootstrap", []byte(key), tenant)
	bootstrapCtx, scope, err := s.capture.Begin(ctx, tenant, key, connectorKey, providerKey, "development.bootstrap", id)
	if err != nil {
		return err
	}
	if err := s.loadScenario(bootstrapCtx, scope, []byte(input), tenant); err != nil {
		return err
	}
	if err := control.ChangeGranted(bootstrapCtx, key, []byte(input), s.capture.Grants(key)); err != nil {
		return err
	}
	if len(scope.Scenario.After) == 0 {
		return capture.ErrDenied
	}
	scope.Scenario.Reply = json.RawMessage(`{"seeded":true}`)
	tx, err := s.database.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.commitScenario(ctx, tx, scope); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *DeliveryStore) replayScenario(ctx context.Context, tenant, key, id, op string, body []byte, actor string) (json.RawMessage, error) {
	raw, _, err := s.readScenario(ctx, tenant, key, id)
	if err != nil {
		return nil, err
	}
	var reply scenarioReply
	if len(raw) == 0 {
		return nil, errors.New("development scenario receipt expired or reset")
	}
	if json.Unmarshal(raw, &reply) != nil || reply.Fingerprint != scenarioHash(op, body, actor) {
		return nil, errors.New("development request identity conflict")
	}
	return reply.Result, nil
}

// The snapshot, the private retry response and the public invocation receipt
// commit together. Revision comparison prevents a lost update on concurrent calls.
func (s *DeliveryStore) commitScenario(ctx context.Context, tx sqlhost.DBTX, scope *capture.Scope) error {
	sc := scope.Scenario
	if sc == nil {
		return nil
	}
	if !s.capture.Offline() || len(sc.After) == 0 || sc.Fingerprint == "" {
		return capture.ErrDenied
	}
	expires := scope.ExpiresAt().UnixMilli()
	insert := func(key string, data []byte) error {
		stmt, args, err := query.NewInsertBuilder(s.dialect, scenarioTable).Columns("tenant_id", "connection_key", "state_key", "revision", "value_json", "expires_at").Values(sc.Tenant, sc.Connection, key, int64(1), string(data), expires).Build()
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, stmt, args...)
		return err
	}
	if sc.Revision == 0 {
		if err := insert(scenarioSnapshot, sc.After); err != nil {
			return err
		}
	} else {
		stmt, args, err := query.NewUpdateBuilder(s.dialect, scenarioTable).Set("revision", sc.Revision+1).Set("value_json", string(sc.After)).Set("expires_at", expires).Where(query.And(query.Equal("tenant_id", sc.Tenant), query.Equal("connection_key", sc.Connection), query.Equal("state_key", scenarioSnapshot), query.Equal("revision", sc.Revision))).Build()
		if err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, stmt, args...)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("development scenario changed during operation")
		}
	}
	data, err := json.Marshal(scenarioReply{sc.Fingerprint, sc.Reply})
	if err != nil {
		return err
	}
	return insert(sc.Command, data)
}

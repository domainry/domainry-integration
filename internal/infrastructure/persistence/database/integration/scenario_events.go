package integration

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-orm/query"
)

func (s *OperationsStore) deliverScenarioEvent(ctx context.Context, signer capture.EventSigner, tenant, key, kind, id string, raw []byte) (model.WebhookReceipt, error) {
	now := time.Now().UTC()
	body, headers, err := signer.SignScenarioEvent(ctx, raw, id, now)
	if err != nil {
		return model.WebhookReceipt{}, err
	}
	return s.AcceptWebhook(context.WithValue(ctx, localEventContext{}, s), model.WebhookRequest{TenantID: tenant, ConnectionKey: key, ConnectorKey: kind, Body: body, Headers: headers, ReceivedAt: now})
}

// Only the compiled project's event grants may trigger automatic delivery.
// The owner inbox deduplicates a retry after a crash between accept and ack.
func (s *OperationsStore) drainScenarioEvents(ctx context.Context, limit int) error {
	if s.delivery == nil || !s.delivery.capture.Offline() {
		return nil
	}
	p := s.delivery.capture
	sources := p.EventSources()
	if len(sources) == 0 {
		return nil
	}
	release, err := p.Lock(ctx)
	if err != nil {
		return err
	}
	defer release()
	tenant := p.TenantID()
	for _, key := range slices.Sorted(maps.Keys(sources)) {
		if limit == 0 {
			break
		}
		raw, rev, err := s.delivery.readScenario(ctx, tenant, key, scenarioSnapshot)
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			continue
		}
		src := sources[key]
		next, err := src.DrainScenarioEvents(raw, func(id, kind string) (bool, error) {
			if limit == 0 || p.CheckEvent(key, kind) != nil {
				return false, nil
			}
			_, err := s.deliverScenarioEvent(ctx, src, tenant, key, p.ConnectorKey(key), id, raw)
			if err != nil {
				return false, err
			}
			limit--
			return true, nil
		})
		if err != nil {
			return err
		}
		if len(next) == 0 {
			continue
		}
		if !json.Valid(next) || len(next) > 4<<20 {
			return capture.ErrDenied
		}
		stmt, args, err := query.NewUpdateBuilder(s.dialect, scenarioTable).Set("value_json", string(next)).Set("revision", rev+1).Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", key), query.Equal("state_key", scenarioSnapshot), query.Equal("revision", rev))).Build()
		if err != nil {
			return err
		}
		res, err := s.database.ExecContext(ctx, stmt, args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return errors.New("development event acknowledgement conflict")
		}
	}
	return nil
}

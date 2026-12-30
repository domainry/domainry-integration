package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	"github.com/domainry/domainry-orm/query"
	"github.com/domainry/domainry-orm/sqlhost"
	"strings"
	"time"
)

type resourceOwner struct {
	Object, Record, Status, Parent string
	Revision                       int64
}

func resourceHash(provider, kind, external string) string {
	return scenarioHash(kind, []byte(external), provider)
}
func (s *DeliveryStore) lookupResource(ctx context.Context, db sqlhost.DBTX, tenant, connection, hash string) (resourceOwner, error) {
	var owner resourceOwner
	stmt, args, e := query.NewSelectBuilder(s.dialect, schema.IntegrationResourceTable).Columns("object_key", "record_id", "status", "parent_hash", "revision").Where(query.And(query.Equal("tenant_id", tenant), query.Equal("connection_key", connection), query.Equal("resource_hash", hash))).OrderBy(query.Descending("revision")).Limit(1).Build()
	if e != nil {
		return owner, e
	}
	e = db.QueryRowContext(ctx, stmt, args...).Scan(&owner.Object, &owner.Record, &owner.Status, &owner.Parent, &owner.Revision)
	if errors.Is(e, sql.ErrNoRows) {
		e = nil
	}
	return owner, e
}

// Every mutation is an immutable audit revision. Delivery of an older message
// after an unlink must return its original receipt without reactivating it.
func (s *DeliveryStore) commitResource(ctx context.Context, r model.DeliveryRequest) (model.DeliveryReceipt, error) {
	var zero model.DeliveryReceipt
	var link sdk.ResourceLink
	if !strings.HasPrefix(r.MessageID, "resource:") || r.ConnectionKey == "" || json.Unmarshal(r.Payload, &link) != nil || link.Validate() != nil {
		return zero, errors.New("invalid committed resource link")
	}
	conn, e := s.connection(ctx, r)
	if e != nil {
		return zero, e
	}
	tx, e := s.database.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if e != nil {
		return zero, e
	}
	defer tx.Rollback()
	raw, _ := json.Marshal(link)
	digest := scenarioHash(conn.ProviderKey, raw, r.ConnectionKey)
	result := model.DeliveryReceipt{MessageID: r.MessageID, InvocationID: r.MessageID, Status: "accepted"}
	check, params, e := query.NewSelectBuilder(s.dialect, schema.IntegrationResourceTable).Columns("command_hash").Where(query.And(query.Equal("tenant_id", r.TenantID), query.Equal("message_id", r.MessageID))).Build()
	if e != nil {
		return zero, e
	}
	var prior string
	e = tx.QueryRowContext(ctx, check, params...).Scan(&prior)
	if e == nil {
		if prior != digest {
			return zero, errors.New("resource message conflict")
		}
		return result, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return zero, e
	}
	hash := resourceHash(conn.ProviderKey, link.Kind, link.External)
	last, e := s.lookupResource(ctx, tx, r.TenantID, r.ConnectionKey, hash)
	if e != nil {
		return zero, e
	}
	status, parent := "active", ""
	if link.Parent != "" {
		parent = resourceHash(conn.ProviderKey, link.ParentKind, link.Parent)
		ancestor, e := s.lookupResource(ctx, tx, r.TenantID, r.ConnectionKey, parent)
		if e != nil {
			return zero, e
		}
		if !link.Release && (ancestor.Status != "active" || ancestor.Parent != "" || ancestor.Object != link.Object || ancestor.Record != link.Record) {
			return zero, errors.New("resource parent not active for record")
		}
	}
	if link.Release {
		status = "released"
		if last.Status != "active" {
			return zero, errors.New("resource not active")
		}
	}
	if last.Status == "active" && (last.Object != link.Object || last.Record != link.Record || last.Parent != parent) {
		return zero, errors.New("resource owner conflict")
	}
	stmt, args, e := query.NewInsertBuilder(s.dialect, schema.IntegrationResourceTable).Columns("tenant_id", "connection_key", "provider", "resource_hash", "revision", "message_id", "command_hash", "object_key", "record_id", "resource_kind", "external_id", "parent_hash", "actor_id", "source_id", "status", "created_at").Values(r.TenantID, r.ConnectionKey, conn.ProviderKey, hash, last.Revision+1, r.MessageID, digest, link.Object, link.Record, link.Kind, link.External, parent, link.Actor, link.Source, status, time.Now().UnixMilli()).Build()
	if e != nil {
		return zero, e
	}
	if _, e = tx.ExecContext(ctx, stmt, args...); e != nil {
		return zero, e
	}
	if status == "active" {
		// Re-resolve the signed payload against its mapping before running any
		// action. Only parked events for this tenant/provider/connection wake.
		wake, values, err := query.NewUpdateBuilder(s.dialect, "_integration_events").Set("next_retry_at", int64(0)).Where(query.And(query.Equal("tenant_id", r.TenantID), query.Equal("provider", conn.ProviderKey), query.Equal("connection_key", r.ConnectionKey), query.Equal("status", "awaiting_resource"))).Build()
		if err != nil {
			return zero, err
		}
		if _, err = tx.ExecContext(ctx, wake, values...); err != nil {
			return zero, err
		}
	}
	return result, tx.Commit()
}

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-orm/query"
)

func (s *ManagementStore) ListExternalIdentities(ctx context.Context, tenantID string) ([]integrationsdk.ExternalIdentity, error) {
	tenantID, err := requiredOwnerValue("tenant ID", tenantID)
	if err != nil {
		return nil, err
	}
	where, err := scopedWhere(ctx, tenantID, "", "")
	if err != nil {
		return nil, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_external_identities").Columns(
		"identity_key", "tenant_id", "provider", "external_subject", "external_subject_type", "external_name", "external_organization", "external_department", "external_group", "external_bot_id", "actor_id", "role_key", "status", "last_resolved_at", "created_by", "created_at", "updated_at", "disabled_at",
	).Where(where).OrderBy(query.Ascending("identity_key")).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.database.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("list Integration external identities: %w", err)
	}
	defer rows.Close()
	values := []integrationsdk.ExternalIdentity{}
	for rows.Next() {
		value, err := scanExternalIdentity(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

func scanExternalIdentity(row rowScanner) (integrationsdk.ExternalIdentity, error) {
	var value integrationsdk.ExternalIdentity
	var subjectType, name, organization, department, group, botID, createdBy sql.NullString
	var lastResolved, disabledAt sql.NullInt64
	var createdAt, updatedAt int64
	if err := row.Scan(&value.Key, &value.TenantID, &value.Provider, &value.ExternalSubject, &subjectType, &name, &organization, &department, &group, &botID, &value.ActorID, &value.RoleKey, &value.Status, &lastResolved, &createdBy, &createdAt, &updatedAt, &disabledAt); err != nil {
		return value, err
	}
	value.ExternalSubjectType, value.ExternalName, value.ExternalOrganization = subjectType.String, name.String, organization.String
	value.ExternalDepartment, value.ExternalGroup, value.ExternalBotID = department.String, group.String, botID.String
	value.LastResolvedAt, value.CreatedBy, value.DisabledAt = timestampString(lastResolved.Int64), createdBy.String, timestampString(disabledAt.Int64)
	value.CreatedAt, value.UpdatedAt = timestampString(createdAt), timestampString(updatedAt)
	return value, nil
}

func (s *ManagementStore) getExternalIdentity(ctx context.Context, tenantID, key string) (integrationsdk.ExternalIdentity, error) {
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("identity_key", strings.TrimSpace(key)))
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_external_identities").Columns(
		"identity_key", "tenant_id", "provider", "external_subject", "external_subject_type", "external_name", "external_organization", "external_department", "external_group", "external_bot_id", "actor_id", "role_key", "status", "last_resolved_at", "created_by", "created_at", "updated_at", "disabled_at",
	).Where(where).Limit(1).Build()
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	value, err := scanExternalIdentity(s.database.QueryRowContext(ctx, statement, args...))
	if err == sql.ErrNoRows {
		return value, fmt.Errorf("Integration external identity %q was not found", key)
	}
	return value, err
}

func (s *ManagementStore) UpsertExternalIdentity(ctx context.Context, tenantID, key, actorID string, input integrationsdk.ExternalIdentityInput) (integrationsdk.ExternalIdentity, error) {
	if err := requireAllDataScope(ctx, strings.TrimSpace(tenantID)); err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	if s.transactions != nil {
		var value integrationsdk.ExternalIdentity
		err := s.withTransaction(ctx, func(store *ManagementStore) error {
			var operationErr error
			value, operationErr = store.UpsertExternalIdentity(ctx, tenantID, key, actorID, input)
			return operationErr
		})
		return value, err
	}
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, tenantID, subjectFenceReference{"subject", "", input.ActorID}, subjectFenceReference{"external", strings.TrimSpace(input.Provider), oauthHash(strings.TrimSpace(input.ExternalSubject))}); err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	tenantID, err := requiredOwnerValue("tenant ID", tenantID)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	key, err = requiredOwnerValue("external identity key", key)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	input.Provider, err = requiredOwnerValue("external identity provider", input.Provider)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	input.ExternalSubject, err = requiredOwnerValue("external subject", input.ExternalSubject)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	input.ActorID, err = requiredOwnerValue("external identity actor ID", input.ActorID)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	input.RoleKey, err = requiredOwnerValue("external identity role key", input.RoleKey)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	if strings.TrimSpace(input.Status) == "" {
		input.Status = "active"
	}
	now := ownerNow()
	where, err := scopedWhere(ctx, tenantID, "", "", query.Equal("identity_key", key))
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	lookup, lookupArgs, err := query.NewSelectBuilder(s.dialect, "_integration_external_identities").Columns("identity_key").Where(where).Limit(1).Build()
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	var existingKey string
	lookupErr := s.database.QueryRowContext(ctx, lookup, lookupArgs...).Scan(&existingKey)
	if lookupErr != nil && lookupErr != sql.ErrNoRows {
		return integrationsdk.ExternalIdentity{}, lookupErr
	}
	if lookupErr == sql.ErrNoRows {
		actorID, _ = scopeOwner(ctx, actorID)
		statement, args, buildErr := query.NewInsertBuilder(s.dialect, "_integration_external_identities").Columns(
			"identity_key", "tenant_id", "provider", "external_subject", "external_subject_type", "external_name", "external_organization", "external_department", "external_group", "external_bot_id", "actor_id", "role_key", "status", "last_resolved_at", "created_by", "created_at", "updated_at", "disabled_at",
		).Values(key, tenantID, input.Provider, input.ExternalSubject, input.ExternalSubjectType, input.ExternalName, input.ExternalOrganization, input.ExternalDepartment, input.ExternalGroup, input.ExternalBotID, input.ActorID, input.RoleKey, input.Status, int64(0), actorID, timestampMillis(now), timestampMillis(now), int64(0)).Build()
		if buildErr != nil {
			return integrationsdk.ExternalIdentity{}, buildErr
		}
		if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
			return integrationsdk.ExternalIdentity{}, fmt.Errorf("insert Integration external identity: %w", err)
		}
	} else {
		statement, args, buildErr := query.NewUpdateBuilder(s.dialect, "_integration_external_identities").Set("provider", input.Provider).Set("external_subject", input.ExternalSubject).Set("external_subject_type", input.ExternalSubjectType).Set("external_name", input.ExternalName).Set("external_organization", input.ExternalOrganization).Set("external_department", input.ExternalDepartment).Set("external_group", input.ExternalGroup).Set("external_bot_id", input.ExternalBotID).Set("actor_id", input.ActorID).Set("role_key", input.RoleKey).Set("status", input.Status).Set("disabled_at", int64(0)).Set("updated_at", timestampMillis(now)).Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, tenantID, "_integration_external_identities", ownerID("external_identity_", tenantID, key)), where)).Build()
		if buildErr != nil {
			return integrationsdk.ExternalIdentity{}, buildErr
		}
		if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
			return integrationsdk.ExternalIdentity{}, fmt.Errorf("update Integration external identity: %w", err)
		}
	}
	return s.getExternalIdentity(ctx, tenantID, key)
}

func (s *ManagementStore) DisableExternalIdentity(ctx context.Context, tenantID, key, _ string) (integrationsdk.ExternalIdentity, error) {
	if err := requireAllDataScope(ctx, strings.TrimSpace(tenantID)); err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	if s.transactions != nil {
		var value integrationsdk.ExternalIdentity
		err := s.withTransaction(ctx, func(store *ManagementStore) error {
			var operationErr error
			value, operationErr = store.DisableExternalIdentity(ctx, tenantID, key, "")
			return operationErr
		})
		return value, err
	}
	if _, err := s.getExternalIdentity(ctx, tenantID, key); err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	now := ownerNow()
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("identity_key", strings.TrimSpace(key)))
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	statement, args, err := query.NewUpdateBuilder(s.dialect, "_integration_external_identities").Set("status", "disabled").Set("disabled_at", timestampMillis(now)).Set("updated_at", timestampMillis(now)).Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, strings.TrimSpace(tenantID), "_integration_external_identities", ownerID("external_identity_", tenantID, key)), where)).Build()
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	result, err := s.database.ExecContext(ctx, statement, args...)
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return integrationsdk.ExternalIdentity{}, fmt.Errorf("Integration external identity %q was not found", key)
	}
	return s.getExternalIdentity(ctx, tenantID, key)
}

func (s *ManagementStore) ResolveExternalIdentity(ctx context.Context, tenantID, provider, externalSubject string) (integrationsdk.ExternalIdentity, error) {
	if err := requireAllDataScope(ctx, strings.TrimSpace(tenantID)); err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	if s.transactions != nil {
		var value integrationsdk.ExternalIdentity
		err := s.withTransaction(ctx, func(store *ManagementStore) error {
			var operationErr error
			value, operationErr = store.ResolveExternalIdentity(ctx, tenantID, provider, externalSubject)
			return operationErr
		})
		return value, err
	}
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("provider", strings.TrimSpace(provider)), query.Equal("external_subject", strings.TrimSpace(externalSubject)), query.Equal("status", "active"))
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_external_identities").Columns(
		"identity_key", "tenant_id", "provider", "external_subject", "external_subject_type", "external_name", "external_organization", "external_department", "external_group", "external_bot_id", "actor_id", "role_key", "status", "last_resolved_at", "created_by", "created_at", "updated_at", "disabled_at",
	).Where(where).Limit(1).Build()
	if err != nil {
		return integrationsdk.ExternalIdentity{}, err
	}
	value, err := scanExternalIdentity(s.database.QueryRowContext(ctx, statement, args...))
	if err == sql.ErrNoRows {
		return value, fmt.Errorf("Integration external identity was not found")
	}
	if err != nil {
		return value, err
	}
	now := ownerNow()
	updateWhere, whereErr := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("identity_key", value.Key))
	if whereErr != nil {
		return value, whereErr
	}
	update, updateArgs, err := query.NewUpdateBuilder(s.dialect, "_integration_external_identities").Set("last_resolved_at", timestampMillis(now)).Set("updated_at", timestampMillis(now)).Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, strings.TrimSpace(tenantID), "_integration_external_identities", ownerID("external_identity_", tenantID, value.Key)), updateWhere)).Build()
	if err == nil {
		_, err = s.database.ExecContext(ctx, update, updateArgs...)
	}
	if err != nil {
		return value, err
	}
	value.LastResolvedAt, value.UpdatedAt = now, now
	return value, nil
}

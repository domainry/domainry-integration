package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/domainry/domainry-integration-sdk/modulehost"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	metadatasdk "github.com/domainry/domainry-metadata-sdk"
	"github.com/domainry/domainry-orm/query"
)

// PinExecutionBoundary binds one database to one execution profile. The
// unique installation key fences concurrent first starts, including when
// another host starts without the development options.
func PinExecutionBoundary(ctx context.Context, db modulehost.Database, dialect modulehost.Dialect, runtimeID string, policy *capture.Policy) error {
	const key = "integration"
	expected := policy.BoundaryHash(runtimeID)
	stmt, args, err := query.NewSelectBuilder(dialect, schema.IntegrationExecutionBoundaryTable).Columns("boundary_hash").Where(query.Equal("installation_key", key)).Limit(1).Build()
	if err != nil {
		return err
	}
	var actual string
	err = db.QueryRowContext(ctx, stmt, args...).Scan(&actual)
	if errors.Is(err, sql.ErrNoRows) {
		insert, values, err := query.NewInsertBuilder(dialect, schema.IntegrationExecutionBoundaryTable).Columns("installation_key", "boundary_hash").Values(key, expected).Build()
		if err != nil {
			return err
		}
		if _, err = db.ExecContext(ctx, insert, values...); err == nil {
			return nil
		}
		if db.QueryRowContext(ctx, stmt, args...).Scan(&actual) != nil {
			return fmt.Errorf("pin Integration execution boundary: %w", err)
		}
	} else if err != nil {
		return err
	}
	if actual != expected {
		return errors.New("Integration execution boundary changed: use a separate installation database")
	}
	return nil
}

// NewExecutionStores binds validation and dispatch to the same immutable
// registry and policy. There is no runtime mode setter.
func NewExecutionStores(database modulehost.Database, dialect modulehost.Dialect, providers modulehost.ProviderRegistry, secrets SecretReferenceResolver, webPush *WebPushSubscriptionStore, lifecycle *SubjectLifecyclePersistence, definitions metadatasdk.DefinitionStore, policy *capture.Policy) (*DeliveryStore, *RequirementsStore) {
	delivery := NewDeliveryStore(database, dialect, providers, secrets, webPush)
	delivery.subjectLifecycle = lifecycle
	requirements := NewRequirementsStore(database, dialect, providers, definitions, lifecycle)
	delivery.capture, requirements.capture = policy, policy
	return delivery, requirements
}

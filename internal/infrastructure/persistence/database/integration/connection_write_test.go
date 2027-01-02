package integration

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
	ormdialect "github.com/domainry/domainry-orm/dialect"
	ormsqlite "github.com/domainry/domainry-orm/sqlite"
	_ "modernc.org/sqlite"
)

func TestConnectionDeleteRechecksScopeAfterConcurrentCommit(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "connections.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := ormsqlite.InitializeOwned(ctx, db, ormsqlite.DefaultOwnedConnectionConfig(path)); err != nil {
		t.Fatal(err)
	}
	raw, err := ormdialect.New(ormdialect.SQLite)
	if err != nil {
		t.Fatal(err)
	}
	dialect := raw.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	delivery := NewDeliveryStore(db, dialect, deliveryTestProviders{provider: &backgroundOperationsTestProvider{}}, emptyDeliveryTestSecrets{})
	store := NewManagementStore(db, dialect, nil, delivery)
	create := func(key string) {
		t.Helper()
		if _, err := store.UpsertConnection(ctx, "tenant-a", key, "admin", integrationsdk.ConnectionInput{
			ConnectorKey: "crm", ProviderKey: "background", Name: key, Status: "active",
		}); err != nil {
			t.Fatal(err)
		}
	}
	create("primary")
	attempts := 0
	err = store.withConnectionWrite(ctx, func(tx *ManagementStore) error {
		attempts++
		if err := tx.requireScopedCandidate(ctx, "_integration_connections", "connection_key", "tenant-a", "primary"); err != nil {
			return err
		}
		// Advance the WAL on another connection after this transaction read its snapshot.
		if attempts == 1 {
			create("concurrent")
		}
		return tx.DeleteConnection(ctx, "tenant-a", "primary")
	})
	if err != nil || attempts != 2 {
		t.Fatalf("delete attempts=%d err=%v", attempts, err)
	}
	if _, err := store.GetConnection(ctx, "tenant-a", "primary"); err == nil {
		t.Fatal("primary connection survived deletion")
	}
	if _, err := store.GetConnection(ctx, "tenant-a", "concurrent"); err != nil {
		t.Fatal(err)
	}
	for _, failure := range []error{errors.New("database is locked (SQLITE_BUSY)"), context.Canceled} {
		attempts = 0
		err = store.withConnectionWrite(ctx, func(*ManagementStore) error {
			attempts++
			return failure
		})
		if !errors.Is(err, failure) || attempts != 1 {
			t.Fatalf("non-driver error=%v attempts=%d", err, attempts)
		}
	}
}

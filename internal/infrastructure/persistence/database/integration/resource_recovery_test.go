package integration

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"testing"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	ormdialect "github.com/domainry/domainry-orm/dialect"
)

// Run the actual DeliveryStore on a second process against the file-backed
// owner database. Exit after commit without returning the receipt to the caller.
func deliverWithoutAcknowledgement(t *testing.T, dsn string, link []byte) {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestResourceDeliveryChild$")
	cmd.Env = append(os.Environ(), "DOMAINRY_TEST_LINK_DB="+dsn)
	cmd.Stdin = bytes.NewReader(link)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 76 {
		t.Fatalf("child %v %s", err, out)
	}
}

func TestResourceDeliveryChild(t *testing.T) {
	dsn := os.Getenv("DOMAINRY_TEST_LINK_DB")
	if dsn == "" {
		return
	}
	var payload json.RawMessage
	if err := json.NewDecoder(os.Stdin).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ormdialect.New(ormdialect.SQLite)
	if err != nil {
		t.Fatal(err)
	}
	store := NewDeliveryStore(db, raw.WithSchema(""), deliveryTestProviders{provider: &operationsTestProvider{}}, deliveryTestSecrets{})
	receipt, err := store.Accept(t.Context(), model.DeliveryRequest{Operation: integrationsdk.ResourceLinkOperation, MessageID: "resource:one", TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Payload: payload})
	if err != nil || receipt.Status != "accepted" {
		t.Fatal(receipt, err)
	}
	os.Exit(76)
}

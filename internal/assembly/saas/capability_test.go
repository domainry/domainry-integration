package saas_test

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/domainry/domainry-foundation/modulehttp"
	sdk "github.com/domainry/domainry-integration-sdk"
)

// The current capability boundary is the public catalog and typed HTTP
// contract. Exercise both transports against a real registered provider.
func TestIntegrationCapabilityTracksRoutesConnectorsAndValidation(t *testing.T) {
	for name, open := range map[string]func(*testing.T) publicFlowTopology{"module": openModuleFlow, "saas": openSaaSFlow} {
		t.Run(name, func(t *testing.T) {
			flow := open(t)
			defer flow.close()
			binding := flow.binding
			routes := binding.(modulehttp.Provider).HTTPAdapters()[0].Routes()
			declared := sdk.IntegrationHTTPAdapterContract().Routes
			if len(routes) == 0 || len(routes) != len(declared) {
				t.Fatalf("routes %d vs %d", len(routes), len(declared))
			}
			for i, d := range declared {
				expected, e := modulehttp.RouteFromAction(d.Action)
				if e != nil || !reflect.DeepEqual(routes[i], expected) {
					t.Fatalf("route %s drift: %v", d.Pattern(), e)
				}
			}
			defs, err := binding.Catalog().ListConnectorDefinitions(t.Context())
			if err != nil || !catalogContainsProvider(t, defs, flowConnector, flowProvider) || catalogContainsProvider(t, defs, flowConnector, "planned") {
				t.Fatal("unexpected connector exposure", err)
			}
			for _, d := range defs {
				if d.Key == flowConnector && !bytes.Contains(d.Definition, []byte(flowOperation)) {
					t.Fatal("missing operation")
				}
			}
			management := binding.(sdk.ManagementBinding).Management()
			if _, err := management.UpsertConnection(t.Context(), flowTenant, "invalid", "admin-flow", sdk.ConnectionInput{ConnectorKey: flowConnector, ProviderKey: "planned", Name: "Planned", Status: "active", Config: map[string]any{"endpoint": "https://provider.example"}}); err == nil {
				t.Fatal("accepted unregistered provider")
			}
			if _, err := management.GetConnection(t.Context(), flowTenant, "invalid"); err == nil {
				t.Fatal("failed validation persisted a connection")
			}
		})
	}
}

package main

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	connectormodule "github.com/domainry/domainry-connectors/module"
	monitoringsdk "github.com/domainry/domainry-monitoring-sdk"
)

func TestIntegrationHTTPHandlerRoutesOperationsOnTheSingleListener(t *testing.T) {
	public := http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("X-Handler", "public")
		response.WriteHeader(http.StatusNoContent)
	})
	operations := http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("X-Handler", "operations")
		response.WriteHeader(http.StatusAccepted)
	})
	handler := integrationHTTPHandler(public, operations, nil)
	for _, test := range []struct {
		path string
		want string
		code int
	}{
		{path: "/metrics", want: "operations", code: http.StatusAccepted},
		{path: monitoringsdk.InternalDescriptorPath, want: "operations", code: http.StatusAccepted},
		{path: monitoringsdk.InternalSnapshotPath, want: "operations", code: http.StatusAccepted},
		{path: "/integration/v1/descriptor", want: "public", code: http.StatusNoContent},
	} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, test.path, nil))
		if recorder.Code != test.code || recorder.Header().Get("X-Handler") != test.want {
			t.Fatalf("path %s routed to %q with status %d", test.path, recorder.Header().Get("X-Handler"), recorder.Code)
		}
	}
}

func TestStandaloneConfigurationRequiresKeyAndPublishesOAuthProviders(t *testing.T) {
	for _, invalid := range []string{"", "invalid", base64.StdEncoding.EncodeToString([]byte("short"))} {
		if _, err := configuredCipher(invalid); err == nil {
			t.Fatal("invalid key accepted")
		}
	}
	if _, err := configuredCipher(base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))); err != nil {
		t.Fatal(err)
	}
	providers, err := configuredProviders("")
	if err != nil {
		t.Fatal(err)
	}
	registry, err := connectormodule.NewFactory(connectormodule.Options{Providers: providers}).Registry()
	if err != nil {
		t.Fatal(err)
	}
	if len(registry.Descriptors()) != 2 {
		t.Fatal("unexpected standalone catalog")
	}
	for _, keys := range [][2]string{{"google_workspace", "google"}, {"microsoft_365", "microsoft"}} {
		provider, ok := registry.Provider(keys[0], keys[1])
		if !ok {
			t.Fatal("provider missing")
		}
		if _, ok := connector.ResolveOAuthAuthorizer(provider); !ok {
			t.Fatal("OAuth capability lost at public composition boundary")
		}
	}
}

func TestStandaloneWebIsExplicitAndHasSeparateTransport(t *testing.T) {
	if _, err := configuredProviders("http://public.example.com"); err == nil {
		t.Fatal("insecure remote origin accepted")
	}
	providers, err := configuredProviders("https://proxy.example.com")
	if err != nil || len(providers.Providers) != 3 {
		t.Fatal("web opt-in failed", err)
	}
	registry, err := connectormodule.NewFactory(connectormodule.Options{Providers: providers}).Registry()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := registry.Provider("web", "llm_proxy"); !ok {
		t.Fatal("web missing")
	}
}

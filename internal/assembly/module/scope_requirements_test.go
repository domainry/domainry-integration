package moduleassembly

import (
	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connector-sdk/mail"
	"github.com/domainry/domainry-connector-sdk/mailwrite"
	"github.com/domainry/domainry-connectors/providers/google_workspace/google"
	"testing"
)

func TestLoadedProviderGoogleScopeRequirements(t *testing.T) {
	// Any attempted I/O would panic.
	adapter, err := google.New(struct{ connector.Transport }{})
	if err != nil {
		t.Fatal(err)
	}
	reg := connector.NewRegistry()
	if err = reg.Register(adapter); err != nil {
		t.Fatal(err)
	}
	reg.Freeze()
	loaded, err := loadedProviders(reg)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("registered providers: %v %v", loaded, err)
	}
	grants := loaded[0].OAuthScopes
	if grants == nil || len(grants.Operations[mail.ListOperationKey]) < 2 {
		t.Fatalf("missing alternative grants: %#v", grants)
	}
	for _, alt := range grants.Operations[mailwrite.ReplyOperationKey] {
		if len(alt) > 1 {
			return
		}
	}
	t.Fatal("lost conjunctive reply scopes")
}

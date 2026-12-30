package moduleassembly

import (
	"context"
	"encoding/json"
	"errors"

	identity "github.com/domainry/domainry-identity-sdk"
	sdk "github.com/domainry/domainry-integration-sdk"
	adapter "github.com/domainry/domainry-integration/internal/adapter/integrationsdk"
	app "github.com/domainry/domainry-integration/internal/application/integration"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

// ManageDevelopmentScenario authorizes the authenticated host principal. No
// tenant selector or permission key is accepted from the input document.
func ManageDevelopmentScenario(ctx context.Context, b sdk.Binding, p identity.Principal, key, commandID string, input json.RawMessage) (json.RawMessage, error) {
	local, ok := b.(*adapter.Binding)
	if !ok || local.Development() == nil {
		return nil, errors.New("development controls unavailable")
	}
	var c struct{ Action string }
	if err := json.Unmarshal(input, &c); err != nil {
		return nil, err
	}
	permission := model.DevelopmentPermission(c.Action)
	scope, err := app.AuthorizeDataAccess(p, permission)
	if err != nil {
		return nil, err
	}
	return local.Development().ManageScenario(model.WithAccessScope(ctx, scope), p.TenantID, key, commandID, input)
}

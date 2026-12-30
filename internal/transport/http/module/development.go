package module

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

// Only install handlers declared by the owner SDK. A production or remote
// binding without a local development port never forwards these commands.
func developmentHandlers(binding sdk.Binding, routes map[string]http.HandlerFunc) {
	for _, route := range sdk.IntegrationHTTPAdapterContract().Routes {
		permission := route.Action.Key
		switch permission {
		case model.DevelopmentInspect, model.DevelopmentChange, model.DevelopmentDispatch:
		default:
			continue
		}
		routes[permission] = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			local, ok := binding.(interface{ Development() model.Development })
			if !ok || local.Development() == nil {
				http.NotFound(w, r)
				return
			}
			principal, ok := requestPrincipal(r)
			if !ok {
				writeError(w, 401, "auth.principal_required")
				return
			}
			key := strings.TrimSpace(r.PathValue("connectionKey"))
			var body struct {
				ID        string          `json:"id"`
				CommandID string          `json:"command_id"`
				Command   json.RawMessage `json:"command"`
			}
			input := json.RawMessage(`{"action":"inspect"}`)
			if permission != model.DevelopmentInspect {
				d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
				d.DisallowUnknownFields()
				if d.Decode(&body) != nil || d.Decode(new(any)) != io.EOF {
					writeError(w, 400, "integration.invalid_request")
					return
				}
				if permission == model.DevelopmentDispatch {
					if body.ID == "" || len(body.Command) != 0 || body.CommandID != "" {
						writeError(w, 400, "integration.invalid_request")
						return
					}
					input, _ = json.Marshal(map[string]string{"action": "dispatch", "id": body.ID})
				} else {
					var c struct{ Action string }
					if body.CommandID == "" || body.ID != "" || json.Unmarshal(body.Command, &c) != nil || c.Action == "" || model.DevelopmentPermission(c.Action) != permission {
						writeError(w, 400, "integration.invalid_request")
						return
					}
					input = body.Command
				}
			}
			out, err := local.Development().ManageScenario(r.Context(), principal.TenantID, key, body.CommandID, input)
			if err != nil {
				writeError(w, 400, "integration.invalid_request")
				return
			}
			writeJSON(w, 200, out)
		}
	}
}

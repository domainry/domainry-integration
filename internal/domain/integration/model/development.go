package integrationmodel

import (
	"context"
	"encoding/json"
)

type Development interface {
	ManageScenario(context.Context, string, string, string, json.RawMessage) (json.RawMessage, error)
}

const (
	DevelopmentInspect  = "integration.development.get"
	DevelopmentChange   = "integration.development.upsert"
	DevelopmentDispatch = "integration.development.replay"
)

func DevelopmentPermission(action string) string {
	switch action {
	case "inspect":
		return DevelopmentInspect
	case "dispatch":
		return DevelopmentDispatch
	default:
		return DevelopmentChange
	}
}

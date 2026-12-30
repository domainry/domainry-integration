package main

import (
	"fmt"
	connector "github.com/domainry/domainry-connector-sdk"
	"maps"

	smtp "github.com/domainry/domainry-connectors/providers/email/smtp"
	webhook "github.com/domainry/domainry-connectors/providers/webhook/http"
	moduleassembly "github.com/domainry/domainry-integration/internal/assembly/module"
)

type offlineBindings struct {
	usageHash    string
	targets      map[string]string
	grants       map[string]map[string]string
	constructors map[string]func(connector.Transport) (connector.Adapter, error)
}

var offlineProject *offlineBindings

// No default target. Host operators must explicitly bind the development
// installation and select each logical connection, independent of catalog size.
func configuredCapture(runtimeID string, getenv func(string) string) (*moduleassembly.DevelopmentCapture, error) {
	c, err := moduleassembly.CaptureFromEnvironment(getenv)
	if offlineProject != nil {
		if err != nil || c == nil || !c.Offline || !maps.Equal(c.Targets, offlineProject.targets) || getenv("INTEGRATION_CAPTURE_USAGE_SHA256") != offlineProject.usageHash {
			return nil, fmt.Errorf("offline server requires matching development project scope")
		}
		c.Constructors = offlineProject.constructors
		c.Grants = offlineProject.grants
	} else if c != nil && c.Offline || getenv("INTEGRATION_CAPTURE_USAGE_SHA256") != "" {
		return nil, fmt.Errorf("missing offline server composition")
	}
	if err != nil || c == nil {
		return nil, err
	}
	if c.RuntimeID != runtimeID {
		return nil, fmt.Errorf("capture runtime mismatch")
	}
	if c.Offline {
		return c, nil
	}
	for _, kind := range c.Targets {
		switch kind {
		case "email/smtp":
			c.SMTP = smtp.New
		case "webhook/http":
			c.Webhook = webhook.New
		}
	}
	return c, nil
}

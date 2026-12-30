package main

import "testing"

func TestConfiguredCapture(t *testing.T) {
	env := map[string]string{}
	get := func(k string) string { return env[k] }
	if c, err := configuredCapture("app", get); err != nil || c != nil {
		t.Fatal("unexpected default")
	}
	env["INTEGRATION_CAPTURE_SMTP_KEY"] = "mail"
	env["INTEGRATION_CAPTURE_TENANT_ID"] = "tenant"
	env["INTEGRATION_CAPTURE_RUNTIME_ID"] = "app"
	if _, err := configuredCapture("app", get); err == nil {
		t.Fatal("enabled without development opt-in")
	}
	env["INTEGRATION_ENVIRONMENT"] = "development"
	c, err := configuredCapture("app", get)
	if err != nil || c.SMTP == nil || c.Webhook != nil || len(c.Targets) != 1 {
		t.Fatal("incorrect registration")
	}
	if _, err := configuredCapture("other", get); err == nil {
		t.Fatal("wrong runtime")
	}
	env["INTEGRATION_CAPTURE_WEBHOOK_KEY"] = "mail"
	if _, err := configuredCapture("app", get); err == nil {
		t.Fatal("ambiguous key")
	}
}

func TestOfflineProjectRequiresExactEnvironment(t *testing.T) {
	original := offlineProject
	defer func() { offlineProject = original }()
	offlineProject = &offlineBindings{usageHash: "expected", targets: map[string]string{"checkout": "payment/stripe"}}
	env := map[string]string{
		"INTEGRATION_ENVIRONMENT": "development", "INTEGRATION_CAPTURE_RUNTIME_ID": "local", "INTEGRATION_CAPTURE_TENANT_ID": "demo",
		"INTEGRATION_CAPTURE_OFFLINE_TARGETS": `[{"key":"checkout","target":"payment/stripe"}]`,
		"INTEGRATION_CAPTURE_USAGE_SHA256":    "expected",
	}
	get := func(k string) string { return env[k] }
	if c, e := configuredCapture("local", get); e != nil || !c.Offline {
		t.Fatal(e)
	}
	for k, v := range env {
		delete(env, k)
		if _, e := configuredCapture("local", get); e == nil {
			t.Fatal("accepted missing", k)
		}
		env[k] = v
	}
	env["INTEGRATION_CAPTURE_OFFLINE_TARGETS"] = `[{"key":"checkout","target":"email/smtp"}]`
	if _, e := configuredCapture("local", get); e == nil {
		t.Fatal("accepted modified bindings")
	}
}

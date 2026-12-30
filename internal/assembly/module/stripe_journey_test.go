package moduleassembly

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/providers/payment/stripe"
	sdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
)

// These are local protocol fixtures. The test exercises the released Stripe
// adapter, verifier, event queue and Runtime trigger port. No vendor request,
// sandbox identity, actual payment or provider-signed evidence is involved.
type stripeFixtureTransport struct {
	connector.Transport
	calls int
}

func (s *stripeFixtureTransport) RoundTripHTTP(_ context.Context, r connector.HTTPRequest) (connector.HTTPResponse, error) {
	s.calls++
	if r.Method != "POST" || strings.Join(r.SecretHeaders["Authorization"], "") != "Bearer fixture-api" {
		return connector.HTTPResponse{}, fmt.Errorf("unexpected payment request")
	}
	form, err := url.ParseQuery(string(r.Body))
	if err != nil {
		return connector.HTTPResponse{}, err
	}
	key := strings.Join(r.Headers["Idempotency-Key"], "")
	switch r.URL {
	case "https://api.stripe.com/v1/payment_intents":
		if key == "order_42" && form.Get("amount") == "1200" && form.Get("currency") == "usd" {
			return connector.HTTPResponse{StatusCode: 200, Body: []byte(`{"id":"pi_42","livemode":false,"status":"requires_payment_method"}`)}, nil
		}
	case "https://api.stripe.com/v1/subscriptions":
		if key == "membership_42" && form.Get("customer") == "cus_42" && form.Get("items[0][price]") == "price_fixture" {
			return connector.HTTPResponse{StatusCode: 200, Body: []byte(`{"id":"sub_42","livemode":false,"status":"incomplete"}`)}, nil
		}
	}
	return connector.HTTPResponse{}, fmt.Errorf("unexpected payment parameters")
}

type stripeJourneyHost struct {
	*testHost
	providers modulehost.ProviderRegistry
	binding   sdk.Binding
	callbacks int
}

func (h *stripeJourneyHost) Providers() modulehost.ProviderRegistry { return h.providers }
func (h *stripeJourneyHost) RuntimeTriggers() sdk.TriggerSink       { return h }

// The order and entitlement rules belong to the sample project only.
// Deduplicate fulfillment by business action, even across distinct event IDs.
func (h *stripeJourneyHost) Trigger(ctx context.Context, r sdk.TriggerRequest) (sdk.RuntimeExecutionReceipt, error) {
	h.callbacks++
	receipt := sdk.RuntimeExecutionReceipt{EventID: r.EventID, MappingKey: r.MappingKey, ExecutionID: r.IdempotencyKey, TargetType: r.Target.Type, Status: "succeeded", CompletedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	input := r.Target.Input
	if r.TenantID != "tenant-a" || r.Source.Provider != "stripe" || r.Target.ActionKey != "settle" || input["live"] != false || input["account"] != "acct_fixture" {
		return receipt, fmt.Errorf("payment scope mismatch")
	}
	object := input["id"]
	switch r.Source.EventType {
	case "payment_intent.payment_failed":
		_, err := h.database.ExecContext(ctx, "UPDATE fixture_order SET state='failed' WHERE intent=? AND state='pending'", object)
		return receipt, err
	case "charge.refunded":
		_, err := h.database.ExecContext(ctx, "UPDATE fixture_order SET state='refunded' WHERE intent=? AND amount=? AND currency=? AND state='paid'", input["intent"], input["amount_refunded"], input["currency"])
		return receipt, err
	case "payment_intent.succeeded":
		result, err := h.database.ExecContext(ctx, "UPDATE fixture_order SET state='paid', shipments=shipments+1 WHERE intent=? AND amount=? AND currency=? AND state IN ('pending','failed')", object, input["amount"], input["currency"])
		if err != nil {
			return receipt, err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return receipt, err
		}
		for _, delivery := range []sdk.DeliveryRequest{
			{MessageID: "order_42-mail", TenantID: "tenant-a", ConnectorKey: "email", ConnectionKey: "mail", Operation: "send_email", Payload: []byte(`{"to":["buyer@example.invalid"],"subject":"Receipt","text":"order_42"}`)},
			{MessageID: "order_42-hook", TenantID: "tenant-a", ConnectorKey: "webhook", ConnectionKey: "out", Operation: "send", Payload: []byte(`{"order":"order_42","state":"paid"}`)},
		} {
			delivery.DeduplicationKey = delivery.MessageID
			ack, err := h.binding.Delivery().Accept(ctx, delivery)
			if err != nil || ack.ResultRef != "capture:accepted" {
				return receipt, fmt.Errorf("missing development receipt: %v", err)
			}
		}
		return receipt, nil
	case "invoice.paid":
		// The fixture project knows which period was sold. Never extend by
		// "one month from now" on a retry or from an unrelated invoice.
		_, err := h.database.ExecContext(ctx, `
    UPDATE fixture_plan AS p SET state='active', last_event=?, paid_until=i.period_end
    FROM fixture_invoice AS i
    WHERE p.sub=? AND p.sub=i.sub AND i.id=? AND i.amount=? AND i.currency=?
      AND p.last_event<=? AND p.paid_until<i.period_end AND p.state!='cancelled'`,
			input["created"], input["subscription"], object, input["amount_paid"], input["currency"], input["created"])
		return receipt, err
	case "invoice.payment_failed":
		_, err := h.database.ExecContext(ctx, `
    UPDATE fixture_plan AS p SET state='past_due', last_event=?
    FROM fixture_invoice AS i
    WHERE p.sub=? AND p.sub=i.sub AND i.id=? AND p.last_event<?
      AND p.paid_until<i.period_end AND p.state!='cancelled'`,
			input["created"], input["subscription"], object, input["created"])
		return receipt, err
	case "customer.subscription.deleted":
		_, err := h.database.ExecContext(ctx, `UPDATE fixture_plan SET state='cancelled',last_event=?
    WHERE sub=? AND last_event<=?`, input["created"], object, input["created"])
		return receipt, err
	}
	return receipt, fmt.Errorf("unhandled event")
}

func fixtureStripeWebhook(id, kind, object string, created int, live bool, account string) sdk.WebhookRequest {
	now := time.Now().UTC().Truncate(time.Second)
	body := []byte(fmt.Sprintf(`{"id":%q,"type":%q,"livemode":%t,"account":%q,"created":%d,"data":{"object":%s}}`, id, kind, live, account, created, object))
	mac := hmac.New(sha256.New, []byte("fixture-signing"))
	fmt.Fprintf(mac, "%d.%s", now.Unix(), body)
	return sdk.WebhookRequest{TenantID: "tenant-a", ConnectorKey: "payment", ConnectionKey: "checkout", ReceivedAt: now, Body: body, Headers: map[string][]string{"Stripe-Signature": {fmt.Sprintf("t=%d,v1=%x", now.Unix(), mac.Sum(nil))}}}
}

func TestOfflineStripeOrderAndSubscription(t *testing.T) {
	ctx := t.Context()
	transport := &stripeFixtureTransport{}
	provider, err := stripe.New(transport)
	if err != nil {
		t.Fatal(err)
	}
	registry := connector.NewRegistry()
	if err = registry.Register(provider); err != nil {
		t.Fatal(err)
	}
	registry.Freeze()
	host := &stripeJourneyHost{testHost: openTestHost(t), providers: registry}
	binding, err := OpenHosted(ctx, sdk.ApplicationRef{RuntimeID: "runtime-a"}, host, sdk.DeploymentModeModule, developmentOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer binding.Close(ctx)
	host.binding = binding
	for _, stmt := range []string{
		"CREATE TEMP TABLE fixture_order (id TEXT PRIMARY KEY,intent TEXT, amount INTEGER,currency TEXT,state TEXT,shipments INTEGER)",
		"INSERT INTO fixture_order VALUES ('order_42','',1200,'usd','pending',0)",
		"CREATE TEMP TABLE fixture_plan (sub TEXT PRIMARY KEY,state TEXT,last_event INTEGER,paid_until INTEGER)",
		"CREATE TEMP TABLE fixture_invoice (id TEXT PRIMARY KEY,sub TEXT,amount INTEGER,currency TEXT,period_end INTEGER)",
		"INSERT INTO fixture_invoice VALUES ('in_first','sub_42',1200,'usd',20),('in_42','sub_42',1200,'usd',50),('in_future','sub_42',1200,'usd',80)",
	} {
		if _, err := host.database.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := binding.Requirements().SynchronizeConnections(ctx, []sdk.ConnectionRequirement{
		{Key: "mail", TenantID: "tenant-a", ConnectorKey: "email", ProviderKey: "smtp", Config: []byte("{}")},
		{Key: "out", TenantID: "tenant-a", ConnectorKey: "webhook", ProviderKey: "http", Config: []byte("{}")},
	}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOMAINRY_FIXTURE_STRIPE", "fixture-api")
	t.Setenv("DOMAINRY_FIXTURE_SIGNING", "fixture-signing")
	m := binding.(sdk.ManagementBinding).Management()
	for _, key := range []string{"checkout", "other"} {
		if _, err = m.UpsertConnection(ctx, "tenant-a", key, "actor", sdk.ConnectionInput{ConnectorKey: "payment", ProviderKey: "stripe", Status: "active", SecretRefs: map[string]string{"api_key": "env:DOMAINRY_FIXTURE_STRIPE", "webhook_secret": "env:DOMAINRY_FIXTURE_SIGNING"}}); err != nil {
			t.Fatal(err)
		}
	}
	ops := binding.(sdk.OperationsBinding).Operations()
	var id, currency string
	var amount int
	if err := host.database.QueryRowContext(ctx, "SELECT id, amount,currency FROM fixture_order").Scan(&id, &amount, &currency); err != nil {
		t.Fatal(err)
	}
	charge, _ := json.Marshal(map[string]any{"amount": amount, "currency": currency})
	for _, item := range []struct {
		id, key string
		payload []byte
	}{
		{id, "create_payment_intent", charge}, {"membership_42", "create_subscription", []byte(`{"customer":"cus_42","price":"price_fixture"}`)},
	} {
		for range 2 {
			result, err := ops.Call(ctx, sdk.ProviderCallRequest{TenantID: "tenant-a", RequestID: item.id, ConnectorKey: "payment", ConnectionKey: "checkout", Operation: item.key, Payload: item.payload})
			if err != nil {
				t.Fatal(err)
			}
			var resource struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(result.Response, &resource) != nil || resource.ID == "" {
				t.Fatalf("missing resource %s", result.Response)
			}
			if item.id == id {
				_, err = host.database.ExecContext(ctx, "UPDATE fixture_order SET intent=? WHERE id=?", resource.ID, id)
			} else {
				_, err = host.database.ExecContext(ctx, "INSERT OR IGNORE INTO fixture_plan VALUES (?,'incomplete',0,0)", resource.ID)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if transport.calls != 2 {
		t.Fatalf("provider writes=%d", transport.calls)
	}
	mappings := []sdk.EventMappingRequirement{}
	for i, kind := range []string{"payment_intent.succeeded", "payment_intent.payment_failed", "charge.refunded", "invoice.paid", "invoice.payment_failed", "customer.subscription.deleted"} {
		mapping := sdk.EventMappingRequirement{Key: fmt.Sprintf("payment-%d", i), TenantID: "tenant-a", Provider: "stripe", ConnectionKey: "checkout", EventType: kind, TargetType: "action", ActionKey: "settle", ObjectKey: "order", RecordID: "order_42", Enabled: true, ActionInput: map[string]string{}}
		for _, field := range []struct{ key, path, kind string }{
			{"amount_paid", "data.object.amount_paid", "integer"}, {"live", "livemode", "boolean"}, {"account", "account", "text"}, {"created", "created", "integer"}, {"id", "data.object.id", "text"}, {"amount", "data.object.amount", "integer"}, {"currency", "data.object.currency", "text"}, {"amount_refunded", "data.object.amount_refunded", "integer"}, {"intent", "data.object.payment_intent", "text"}, {"subscription", "data.object.subscription", "text"},
		} {
			mapping.EventFields = append(mapping.EventFields, sdk.EventFieldRequirement{Path: field.path, Type: field.kind})
			mapping.ActionInput[field.key] = field.path
		}
		mappings = append(mappings, mapping)
	}
	if err := binding.Requirements().SynchronizeEventMappings(ctx, mappings); err != nil {
		t.Fatal(err)
	}
	workers, ok := binding.(sdk.LocalWorkerBinding).LocalWorkers()
	if !ok || workers == nil {
		t.Fatal("missing event worker")
	}
	const paid = `{"id":"pi_42","amount":1200,"currency":"usd"}`
	expired := fixtureStripeWebhook("expired", "payment_intent.succeeded", paid, 1, false, "acct_fixture")
	expired.ReceivedAt = expired.ReceivedAt.Add(10 * time.Minute)
	if _, err := ops.AcceptWebhook(ctx, expired); err == nil {
		t.Fatal("accepted expired signature")
	}
	invalid := fixtureStripeWebhook("tampered", "payment_intent.succeeded", paid, 1, false, "acct_fixture")
	invalid.Body = append(invalid.Body, ' ')
	if _, err := ops.AcceptWebhook(ctx, invalid); err == nil {
		t.Fatal("accepted modified body")
	}
	check := func(event, kind, object string, created int, order string, shipments int, subscription string) {
		t.Helper()
		req := fixtureStripeWebhook(event, kind, object, created, false, "acct_fixture")
		before := host.callbacks
		receipt, err := ops.AcceptWebhook(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		again, err := ops.AcceptWebhook(ctx, req)
		if err != nil || again.Event.EventID != receipt.Event.EventID || host.callbacks != before {
			t.Fatal("event not queued exactly once", err)
		}
		n, err := workers.ProcessDueEvents(ctx, 10)
		saved, readErr := ops.GetEvent(ctx, "tenant-a", receipt.Event.EventID)
		if err != nil || readErr != nil || n != 1 || host.callbacks != before+1 || saved.Status != "processed" {
			t.Fatalf("%s n=%d %v %v status=%s error=%s", event, n, err, readErr, saved.Status, saved.Error)
		}
		replayed, err := ops.AcceptWebhook(ctx, req)
		if err != nil || replayed.Event.Status != "processed" || replayed.Event.EventID != receipt.Event.EventID {
			t.Fatal("processed receipt lost", err)
		}
		req.ConnectionKey = "other"
		if _, err := ops.AcceptWebhook(ctx, req); err == nil || !strings.Contains(err.Error(), "connection mismatch") {
			t.Fatal("wrong connection replay", err)
		}
		var state, plan string
		var count int
		if err := host.database.QueryRowContext(ctx, "SELECT state,shipments FROM fixture_order").Scan(&state, &count); err != nil {
			t.Fatal(err)
		}
		if err := host.database.QueryRowContext(ctx, "SELECT state FROM fixture_plan").Scan(&plan); err != nil {
			t.Fatal(err)
		}
		if state != order || count != shipments || plan != subscription {
			t.Fatalf("%s order=%s shipped=%d plan=%s", event, state, count, plan)
		}
	}
	check("fail", "payment_intent.payment_failed", paid, 1, "failed", 0, "incomplete")
	check("wrong", "payment_intent.succeeded", `{"id":"pi_42","amount":9,"currency":"usd"}`, 2, "failed", 0, "incomplete")
	check("currency", "payment_intent.succeeded", `{"id":"pi_42","amount":1200,"currency":"eur"}`, 2, "failed", 0, "incomplete")
	check("paid", "payment_intent.succeeded", paid, 3, "paid", 1, "incomplete")
	check("retry", "payment_intent.succeeded", paid, 4, "paid", 1, "incomplete")
	check("late", "payment_intent.payment_failed", paid, 1, "paid", 1, "incomplete")
	check("refund", "charge.refunded", `{"id":"ch_42","payment_intent":"pi_42","amount_refunded":1200,"currency":"usd"}`, 5, "refunded", 1, "incomplete")
	check("late_paid", "payment_intent.succeeded", paid, 3, "refunded", 1, "incomplete")
	// Fixture policy keeps the paid interval [start, end) after cancellation.
	entitled := func(at int, want bool) {
		t.Helper()
		var active bool
		if err := host.database.QueryRowContext(ctx, "SELECT paid_until>? FROM fixture_plan WHERE sub='sub_42'", at).Scan(&active); err != nil || active != want {
			t.Fatalf("entitled at %d = %v, want %v, err=%v", at, active, want, err)
		}
	}
	const first = `{"id":"in_first","subscription":"sub_42","currency":"usd","amount_paid":1200}`
	const invoice = `{"id":"in_42","subscription":"sub_42","currency":"usd","amount_paid":1200}`
	const failed = `{"id":"in_42","subscription":"sub_42","currency":"usd","amount_paid":0}`
	check("underpaid", "invoice.paid", failed, 8, "refunded", 1, "incomplete")
	check("unknown", "invoice.paid", `{"id":"unbound","subscription":"sub_42","currency":"usd","amount_paid":1200}`, 9, "refunded", 1, "incomplete")
	entitled(9, false)
	check("first", "invoice.paid", first, 10, "refunded", 1, "active")
	entitled(19, true)
	check("failed", "invoice.payment_failed", failed, 20, "refunded", 1, "past_due")
	check("old_replayed", "invoice.paid", first, 21, "refunded", 1, "past_due")
	entitled(21, false)
	check("recovery", "invoice.paid", invoice, 30, "refunded", 1, "active")
	check("late_invoice", "invoice.payment_failed", failed, 20, "refunded", 1, "active")
	check("same_invoice", "invoice.payment_failed", failed, 31, "refunded", 1, "active")
	check("retry_renewal", "invoice.paid", invoice, 32, "refunded", 1, "active")
	entitled(32, true)
	entitled(50, false)
	check("end", "customer.subscription.deleted", `{"id":"sub_42"}`, 40, "refunded", 1, "cancelled")
	check("after_end", "invoice.paid", `{"id":"in_future","subscription":"sub_42","currency":"usd","amount_paid":1200}`, 41, "refunded", 1, "cancelled")
	entitled(49, true)
	entitled(50, false)
	for _, req := range []sdk.WebhookRequest{
		fixtureStripeWebhook("live", "payment_intent.succeeded", paid, 50, true, "acct_fixture"),
		fixtureStripeWebhook("account", "payment_intent.succeeded", paid, 51, false, "acct_other"),
	} {
		receipt, err := ops.AcceptWebhook(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		before := host.callbacks
		_, workerErr := workers.ProcessDueEvents(ctx, 10)
		saved, err := ops.GetEvent(ctx, "tenant-a", receipt.Event.EventID)
		if workerErr == nil || err != nil || saved.Status != "failed" || before+1 != host.callbacks {
			t.Fatal("invalid scope not rejected", workerErr, err, saved.Status)
		}
	}
	var captured int
	if err := host.database.QueryRowContext(ctx, "SELECT COUNT(*) FROM _integration_invocations WHERE response_ref='capture:accepted'").Scan(&captured); err != nil || captured != 2 {
		t.Fatal(captured, err)
	}
}

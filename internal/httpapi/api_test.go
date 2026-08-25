package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"relaycore/internal/delivery"
	"relaycore/internal/dispatcher"
	"relaycore/internal/model"
	"relaycore/internal/registry"
	"relaycore/internal/signing"
)

func testAPI(t *testing.T) http.Handler {
	t.Helper()
	r := registry.New()
	_ = r.Add(model.Endpoint{ID: "sink", Name: "Sink", URL: "https://example.test", Topics: []string{"*"}, Timeout: time.Second, MaxAttempts: 2, MaxConcurrent: 1, Enabled: true})
	d, err := dispatcher.New(dispatcher.Options{Registry: r, Client: &delivery.Simulator{}})
	if err != nil {
		t.Fatal(err)
	}
	api, err := New(d)
	if err != nil {
		t.Fatal(err)
	}
	return api.Handler()
}

func TestHealthAndMessageEndpoints(t *testing.T) {
	h := testAPI(t)
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if recorder.Code != 200 {
		t.Fatalf("health = %d", recorder.Code)
	}
	body, _ := json.Marshal(model.Message{ID: "m1", Topic: "test", Priority: model.PriorityNormal, CreatedAt: time.Now(), Payload: json.RawMessage(`{}`)})
	recorder = httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/messages", bytes.NewReader(body)))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("submit = %d %s", recorder.Code, recorder.Body.String())
	}
	recorder = httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/deliveries", nil))
	if recorder.Code != 200 || !bytes.Contains(recorder.Body.Bytes(), []byte(`"endpoint_id":"sink"`)) {
		t.Fatalf("deliveries = %d %s", recorder.Code, recorder.Body.String())
	}
}

func TestRejectsUnknownFields(t *testing.T) {
	h := testAPI(t)
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/messages", bytes.NewBufferString(`{"id":"m","unknown":true}`)))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", recorder.Code)
	}
}

// signatureRecorder is a real downstream HTTP server that records the
// X-Relaycore-Signature header from each delivered request.
type signatureRecorder struct {
	mu        sync.Mutex
	srv       *httptest.Server
	signature string
	hits      int
}

func newSignatureRecorder(t *testing.T) *signatureRecorder {
	t.Helper()
	rec := &signatureRecorder{}
	rec.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		rec.hits++
		rec.signature = r.Header.Get(signing.Header)
		rec.mu.Unlock()
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(rec.srv.Close)
	return rec
}

func (rec *signatureRecorder) lastSignature() (string, int) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.signature, rec.hits
}

// apiWithRealTransport wires the HTTP API to a real delivery.HTTPClient so
// deliveries actually reach the downstream test server over HTTP.
func apiWithRealTransport(t *testing.T, registry *registry.Registry) http.Handler {
	t.Helper()
	d, err := dispatcher.New(dispatcher.Options{Registry: registry, Client: delivery.NewHTTP(&http.Client{Timeout: 5 * time.Second})})
	if err != nil {
		t.Fatal(err)
	}
	api, err := New(d)
	if err != nil {
		t.Fatal(err)
	}
	return api.Handler()
}

func doJSON(t *testing.T, h http.Handler, method, path string, body string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	h.ServeHTTP(recorder, httptest.NewRequest(method, path, reader))
	return recorder
}

// TestDeliveryCarriesSignatureAfterNameOnlyUpdate reproduces the bug
// end-to-end: an endpoint that already has a webhook secret configured
// keeps signing deliveries after a PUT that only changes an unrelated
// field (the name). Secrets are configured out-of-band (see
// internal/sample), so the endpoint is seeded into the registry directly,
// mirroring how the signing key is provisioned in production.
func TestDeliveryCarriesSignatureAfterNameOnlyUpdate(t *testing.T) {
	downstream := newSignatureRecorder(t)
	r := registry.New()
	if err := r.Add(model.Endpoint{ID: "sink", Name: "Sink", URL: downstream.srv.URL, Topics: []string{"events"}, Secret: "configured-secret", Timeout: time.Second, MaxAttempts: 1, MaxConcurrent: 1, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	h := apiWithRealTransport(t, r)

	deliver := func(messageID string) {
		body := fmt.Sprintf(`{"id":%q,"topic":"events","priority":2,"created_at":%q,"payload":{}}`, messageID, time.Now().UTC().Format(time.RFC3339Nano))
		if rec := doJSON(t, h, http.MethodPost, "/api/messages", body); rec.Code != http.StatusAccepted {
			t.Fatalf("submit %s = %d %s", messageID, rec.Code, rec.Body.String())
		}
		if rec := doJSON(t, h, http.MethodPost, "/api/drain", ""); rec.Code != http.StatusOK {
			t.Fatalf("drain = %d %s", rec.Code, rec.Body.String())
		}
	}

	// Before any update: signature must be present.
	deliver("msg-1")
	if sig, hits := downstream.lastSignature(); hits == 0 || sig == "" {
		t.Fatalf("initial delivery missing signature: sig=%q hits=%d", sig, hits)
	}

	// Update only the name — no secret field, so the stored secret must be
	// retained and deliveries must keep being signed. Before the fix the PUT
	// wiped the stored secret and signing stopped.
	update := fmt.Sprintf(`{"id":"sink","name":"Renamed Sink","url":%q,"topics":["events"],"timeout":1000000000,"max_attempts":1,"max_concurrent":1,"enabled":true}`, downstream.srv.URL)
	if rec := doJSON(t, h, http.MethodPut, "/api/endpoints/sink", update); rec.Code != http.StatusOK {
		t.Fatalf("update = %d %s", rec.Code, rec.Body.String())
	}

	deliver("msg-2")
	if sig, hits := downstream.lastSignature(); hits == 0 || sig == "" {
		t.Fatalf("signature dropped after name-only update: sig=%q hits=%d", sig, hits)
	}
}

// endpointJSON builds a valid endpoint request body, optionally including
// an explicit secret field. The timeout is expressed in nanoseconds
// (time.Duration's JSON encoding). A nil secret omits the field entirely.
func endpointJSON(id, name string, secret *string) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"id":%q,"name":%q,"url":"https://example.test","topics":["events"],"timeout":1000000000,"max_attempts":1,"max_concurrent":1,"enabled":true`, id, name)
	if secret != nil {
		fmt.Fprintf(&b, `,"secret":%q`, *secret)
	}
	b.WriteString("}")
	return b.String()
}

// endpointJSONWithNullSecret is like endpointJSON but sends an explicit
// "secret":null, exercising the null-retain branch.
func endpointJSONWithNullSecret(id, name string) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"id":%q,"name":%q,"url":"https://example.test","topics":["events"],"timeout":1000000000,"max_attempts":1,"max_concurrent":1,"enabled":true,"secret":null}`, id, name)
	return b.String()
}

// secretOf reads the stored secret for an endpoint straight from the
// registry, since the API never exposes it.
func secretOf(t *testing.T, r *registry.Registry, id string) string {
	t.Helper()
	got, ok := r.Get(id)
	if !ok {
		t.Fatalf("endpoint %s not found", id)
	}
	return got.Secret
}

// TestUpdatePreservesWebhookSecret exercises the PUT update semantics for
// the signing secret: absent -> retain, explicit value -> rotate, empty
// string -> clear, explicit null -> retain.
func TestUpdatePreservesWebhookSecret(t *testing.T) {
	r := registry.New()
	h := apiWithRealTransport(t, r)
	if err := r.Add(model.Endpoint{ID: "ep", Name: "Old", URL: "https://example.test", Topics: []string{"events"}, Secret: "original", Timeout: time.Second, MaxAttempts: 1, MaxConcurrent: 1, Enabled: true}); err != nil {
		t.Fatal(err)
	}

	// Name-only update, no secret field: secret must be retained.
	if rec := doJSON(t, h, http.MethodPut, "/api/endpoints/ep", endpointJSON("ep", "First rename", nil)); rec.Code != http.StatusOK {
		t.Fatalf("retain update = %d %s", rec.Code, rec.Body.String())
	}
	if got := secretOf(t, r, "ep"); got != "original" {
		t.Fatalf("secret not retained: got %q want %q", got, "original")
	}

	// Explicit secret value: rotate.
	rotated := "rotated"
	if rec := doJSON(t, h, http.MethodPut, "/api/endpoints/ep", endpointJSON("ep", "Second rename", &rotated)); rec.Code != http.StatusOK {
		t.Fatalf("rotate update = %d %s", rec.Code, rec.Body.String())
	}
	if got := secretOf(t, r, "ep"); got != "rotated" {
		t.Fatalf("secret not rotated: got %q want %q", got, "rotated")
	}

	// Explicit empty string: clear (disable signing).
	empty := ""
	if rec := doJSON(t, h, http.MethodPut, "/api/endpoints/ep", endpointJSON("ep", "Cleared", &empty)); rec.Code != http.StatusOK {
		t.Fatalf("clear update = %d %s", rec.Code, rec.Body.String())
	}
	if got := secretOf(t, r, "ep"); got != "" {
		t.Fatalf("secret not cleared: got %q", got)
	}

	// Explicit null: retain the (now empty) stored secret.
	rotated2 := "rotated"
	if rec := doJSON(t, h, http.MethodPut, "/api/endpoints/ep", endpointJSON("ep", "Re-seed", &rotated2)); rec.Code != http.StatusOK {
		t.Fatalf("re-seed update = %d %s", rec.Code, rec.Body.String())
	}
	if got := secretOf(t, r, "ep"); got != "rotated" {
		t.Fatalf("re-seed precondition wrong: got %q want %q", got, "rotated")
	}
	if rec := doJSON(t, h, http.MethodPut, "/api/endpoints/ep", endpointJSONWithNullSecret("ep", "Null retains")); rec.Code != http.StatusOK {
		t.Fatalf("null update = %d %s", rec.Code, rec.Body.String())
	}
	if got := secretOf(t, r, "ep"); got != "rotated" {
		t.Fatalf("explicit null should retain secret: got %q want %q", got, "rotated")
	}
}

// TestSecretNeverExposedInResponse asserts the signing secret never
// appears in any API response (create, update, get one, list) — the
// explicit configuration boundary is write-only.
func TestSecretNeverExposedInResponse(t *testing.T) {
	r := registry.New()
	h := apiWithRealTransport(t, r)

	secret := "do-not-leak"
	rec := doJSON(t, h, http.MethodPost, "/api/endpoints", endpointJSON("ep", "Endpoint", &secret))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "do-not-leak") {
		t.Fatalf("secret leaked in create response: %s", rec.Body.String())
	}

	rotated := "do-not-leak-2"
	rec = doJSON(t, h, http.MethodPut, "/api/endpoints/ep", endpointJSON("ep", "Updated", &rotated))
	if rec.Code != http.StatusOK {
		t.Fatalf("update = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "do-not-leak") {
		t.Fatalf("secret leaked in update response: %s", rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodGet, "/api/endpoints/ep", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get one = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "do-not-leak") {
		t.Fatalf("secret leaked in get response: %s", rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodGet, "/api/endpoints", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "do-not-leak") {
		t.Fatalf("secret leaked in list response: %s", rec.Body.String())
	}
}

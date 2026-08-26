package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"relaycore/internal/delivery"
	"relaycore/internal/dispatcher"
	"relaycore/internal/model"
	"relaycore/internal/registry"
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

// TestOverviewLimiterReflectsEndpointQuota guards against the regression where
// per-endpoint max_concurrent was never propagated to the limiter: the overview
// must expose an independent per-key quota for each endpoint, must update it when
// the endpoint is replaced, and must drop it when the endpoint is deleted.
func TestOverviewLimiterReflectsEndpointQuota(t *testing.T) {
	h := testAPI(t)

	// Initial endpoint "sink" was added with MaxConcurrent=1.
	perKey := overviewPerKey(t, h)
	if perKey["sink"] != 1 {
		t.Fatalf("expected sink per-key quota 1, got %v", perKey)
	}

	// Add a second endpoint with a different concurrency quota.
	body := []byte(`{"id":"webhook","name":"Webhook","url":"https://example.test/hook","topics":["*"],"timeout":1000000000,"max_attempts":1,"max_concurrent":3,"enabled":true}`)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/endpoints", bytes.NewReader(body)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("add endpoint = %d %s", rec.Code, rec.Body.String())
	}
	perKey = overviewPerKey(t, h)
	if perKey["sink"] != 1 || perKey["webhook"] != 3 {
		t.Fatalf("expected sink=1 webhook=3 after add, got %v", perKey)
	}

	// Replace "sink" with a new concurrency quota.
	body = []byte(`{"id":"sink","name":"Sink","url":"https://example.test","topics":["*"],"timeout":1000000000,"max_attempts":2,"max_concurrent":5,"enabled":true}`)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/endpoints/sink", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("replace endpoint = %d %s", rec.Code, rec.Body.String())
	}
	perKey = overviewPerKey(t, h)
	if perKey["sink"] != 5 {
		t.Fatalf("expected sink per-key quota updated to 5, got %v", perKey)
	}

	// Delete "webhook"; its quota must be removed from the limiter.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/api/endpoints/webhook", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("delete endpoint = %d %s", rec.Code, rec.Body.String())
	}
	perKey = overviewPerKey(t, h)
	if _, ok := perKey["webhook"]; ok {
		t.Fatalf("webhook quota should be removed after delete, got %v", perKey)
	}
	if perKey["sink"] != 5 {
		t.Fatalf("sink quota should survive, got %v", perKey)
	}
}

func overviewPerKey(t *testing.T, h http.Handler) map[string]int {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview", nil))
	if rec.Code != 200 {
		t.Fatalf("overview = %d %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Limiter struct {
			PerKey map[string]int `json:"per_key"`
		} `json:"limiter"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal overview: %v\n%s", err, rec.Body.String())
	}
	return out.Limiter.PerKey
}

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

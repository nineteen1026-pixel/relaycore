package httpapi

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"relaycore/internal/dispatcher"
	"relaycore/internal/model"
	"relaycore/internal/registry"
)

func TestVerifyEndpointUpdatePreservesSigningSecret(t *testing.T) {
	r := registry.New()
	_ = r.Add(model.Endpoint{ID:"sink", Name:"old", URL:"https://sink", Topics:[]string{"*"}, Secret:"top-secret", Timeout:time.Second, MaxAttempts:1, MaxConcurrent:1, Enabled:true})
	d, _ := dispatcher.New(dispatcher.Options{Registry:r})
	a, _ := New(d)
	body := []byte(`{"id":"sink","name":"new","url":"https://sink","topics":["*"],"timeout":1000000000,"max_attempts":1,"max_concurrent":1,"enabled":true}`)
	rec := httptest.NewRecorder(); a.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/endpoints/sink", bytes.NewReader(body)))
	if rec.Code != http.StatusOK { t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String()) }
	got, _ := r.Get("sink")
	if got.Secret != "top-secret" { t.Fatalf("secret was cleared: %q", got.Secret) }
	if bytes.Contains(rec.Body.Bytes(), []byte("top-secret")) { t.Fatal("secret leaked in API response") }
}

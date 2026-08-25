package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"relaycore/internal/delivery"
	"relaycore/internal/sample"
)

func TestWiresAPIAndUI(t *testing.T) {
	app, err := New(Options{Registry: sample.Registry(), Client: &delivery.Simulator{}})
	if err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{"/": "Relaycore", "/api/health": `"status":"ok"`} {
		r := httptest.NewRecorder()
		app.Handler().ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		if r.Code != 200 || !contains(r.Body.String(), content) {
			t.Fatalf("%s = %d %s", path, r.Code, r.Body.String())
		}
	}
}

func contains(value, fragment string) bool {
	for i := 0; i+len(fragment) <= len(value); i++ {
		if value[i:i+len(fragment)] == fragment {
			return true
		}
	}
	return false
}

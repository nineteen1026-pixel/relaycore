package webui

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"
)

func TestServesKnownFilesOnly(t *testing.T) {
	files := fstest.MapFS{"web/index.html": {Data: []byte("home")}, "web/app.js": {Data: []byte("script")}}
	h, err := New(files, "web")
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{"/": 200, "/app.js": 200, "/missing": 404} {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		if r.Code != want {
			t.Fatalf("%s = %d", path, r.Code)
		}
	}
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/", nil))
	if r.Code != 405 {
		t.Fatalf("post = %d", r.Code)
	}
	if _, err := New(fstest.MapFS{}, "."); err == nil {
		t.Fatalf("missing index error = %v", err)
	}
}

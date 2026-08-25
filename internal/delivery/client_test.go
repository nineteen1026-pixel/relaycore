package delivery

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"relaycore/internal/model"
	"relaycore/internal/signing"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (fn roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestHTTPClientBuildsSignedRequest(t *testing.T) {
	transport := roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Relaycore-Message") != "m1" || r.Header.Get(signing.Header) == "" {
			t.Fatalf("headers = %v", r.Header)
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) != `{"x":1}` {
			t.Fatalf("body = %s", body)
		}
		return &http.Response{StatusCode: 202, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})
	client := NewHTTP(&http.Client{Transport: transport})
	result, err := client.Deliver(context.Background(), model.Endpoint{URL: "https://example.test", Secret: "secret", Timeout: time.Second}, model.Message{ID: "m1", Payload: []byte(`{"x":1}`)}, 1)
	if err != nil || result.StatusCode != 202 {
		t.Fatalf("result=%#v err=%v", result, err)
	}
}

func TestSimulatorFailsThenSucceeds(t *testing.T) {
	s := &Simulator{FailuresBeforeSuccess: map[string]int{"e": 1}}
	e := model.Endpoint{ID: "e"}
	first, _ := s.Deliver(context.Background(), e, model.Message{}, 1)
	second, _ := s.Deliver(context.Background(), e, model.Message{}, 2)
	if first.StatusCode != 503 || !second.Successful() {
		t.Fatalf("first=%d second=%d", first.StatusCode, second.StatusCode)
	}
}

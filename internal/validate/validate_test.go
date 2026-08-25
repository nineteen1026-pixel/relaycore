package validate

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"relaycore/internal/model"
)

func TestMessageValidation(t *testing.T) {
	now := time.Now()
	valid := model.Message{ID: "m-1", Topic: "deploy.done", Priority: model.PriorityNormal, CreatedAt: now, Payload: json.RawMessage(`{}`)}
	if err := Message(valid, now); err != nil {
		t.Fatal(err)
	}
	valid.ID = ""
	valid.Priority = 99
	valid.Payload = nil
	err := Message(valid, now)
	var issues Issues
	if !errors.As(err, &issues) || len(issues) != 3 {
		t.Fatalf("issues = %#v", err)
	}
}

func TestEndpointValidation(t *testing.T) {
	valid := model.Endpoint{ID: "sink", Name: "Sink", URL: "https://example.test/hook", Topics: []string{"deploy.*"}, Timeout: time.Second, MaxAttempts: 3, MaxConcurrent: 2}
	if err := Endpoint(valid); err != nil {
		t.Fatal(err)
	}
	valid.URL = "file:///tmp/x"
	if err := Endpoint(valid); err == nil {
		t.Fatal("invalid URL accepted")
	}
}

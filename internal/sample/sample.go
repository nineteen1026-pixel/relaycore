package sample

import (
	"encoding/json"
	"fmt"
	"time"

	"relaycore/internal/model"
	"relaycore/internal/registry"
)

func Registry() *registry.Registry {
	r := registry.New()
	for _, endpoint := range Endpoints() {
		_ = r.Add(endpoint)
	}
	return r
}

func Endpoints() []model.Endpoint {
	return []model.Endpoint{
		{ID: "audit-sink", Name: "Audit sink", URL: "https://sink.invalid/audit", Topics: []string{"system.*"}, Timeout: 2 * time.Second, MaxAttempts: 3, MaxConcurrent: 2, Enabled: true, Secret: "audit-secret"},
		{ID: "deploy-observer", Name: "Deploy observer", URL: "https://sink.invalid/deploy", Topics: []string{"deploy.*"}, HeaderMatch: map[string]string{"X-Environment": "production"}, Timeout: 3 * time.Second, MaxAttempts: 4, MaxConcurrent: 3, Enabled: true, Secret: "deploy-secret"},
		{ID: "catch-all", Name: "Operations archive", URL: "https://sink.invalid/archive", Topics: []string{"*"}, Timeout: time.Second, MaxAttempts: 2, MaxConcurrent: 4, Enabled: true},
	}
}

func Messages(now time.Time) []model.Message {
	return []model.Message{
		message("msg-health", "system.health", model.PriorityNormal, now, map[string]any{"service": "edge", "status": "healthy"}, nil),
		message("msg-deploy", "deploy.finished", model.PriorityHigh, now.Add(time.Millisecond), map[string]any{"service": "api", "version": "2026.08.24"}, map[string]string{"X-Environment": "production"}),
		message("msg-config", "system.config", model.PriorityCritical, now.Add(2*time.Millisecond), map[string]any{"component": "router", "revision": 42}, nil),
	}
}

func message(id, topic string, priority model.Priority, created time.Time, payload map[string]any, headers map[string]string) model.Message {
	body, _ := json.Marshal(payload)
	return model.Message{ID: id, Topic: topic, Priority: priority, CreatedAt: created, Payload: body, Headers: headers, IdempotencyKey: fmt.Sprintf("sample:%s", id)}
}

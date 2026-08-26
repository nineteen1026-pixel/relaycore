package matcher

import (
	"testing"

	"relaycore/internal/model"
)

func TestMatchTopicAndHeaders(t *testing.T) {
	e := model.Endpoint{Enabled: true, Topics: []string{"deploy.*"}, HeaderMatch: map[string]string{"X-Env": "prod"}}
	m := model.Message{Topic: "deploy.finished", Headers: map[string]string{"x-env": "prod"}}
	if !Match(e, m) {
		t.Fatal("expected match")
	}
	m.Headers["x-env"] = "stage"
	if Match(e, m) {
		t.Fatal("unexpected match")
	}
	reasons := Explain(e, m)
	if len(reasons) != 1 {
		t.Fatalf("reasons = %v", reasons)
	}
}

func TestSelectSortsAndCopies(t *testing.T) {
	endpoints := []model.Endpoint{{ID: "z", Enabled: true, Topics: []string{"*"}}, {ID: "a", Enabled: true, Topics: []string{"*"}}}
	selected := Select(endpoints, model.Message{Topic: "x"})
	if selected[0].ID != "a" || selected[1].ID != "z" {
		t.Fatalf("order = %v", selected)
	}
}

package model

import (
	"encoding/json"
	"testing"
)

func TestDeepCopiesAndStates(t *testing.T) {
	m := Message{Headers: map[string]string{"X": "one"}, Payload: json.RawMessage(`{"x":1}`)}
	copy := m.Clone()
	copy.Headers["X"] = "two"
	copy.Payload[0] = '['
	if m.Headers["X"] != "one" || m.Payload[0] != '{' {
		t.Fatal("message clone was shallow")
	}
	d := Delivery{Attempts: []Attempt{{Number: 1}}}
	dc := d.Clone()
	dc.Attempts[0].Number = 2
	if d.Attempts[0].Number != 1 {
		t.Fatal("delivery clone was shallow")
	}
	if !DeliverySucceeded.Terminal() || DeliveryRunning.Terminal() {
		t.Fatal("terminal state classification incorrect")
	}
}

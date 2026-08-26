package codec

import (
	"testing"
	"time"

	"relaycore/internal/model"
)

func TestRoundTripAndMerge(t *testing.T) {
	now := time.Now().UTC()
	original := Snapshot{Version: Version, CreatedAt: now, Messages: []model.Message{{ID: "m", Headers: map[string]string{"X": "one"}}}}
	payload, err := EncodeIndent(original)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	decoded.Messages[0].Headers["X"] = "changed"
	if original.Messages[0].Headers["X"] != "one" {
		t.Fatal("decode shared map")
	}
	merged := Merge(original, Snapshot{Version: Version, CreatedAt: now.Add(time.Second), Deliveries: []model.Delivery{{ID: "d"}}})
	if len(merged.Messages) != 1 || len(merged.Deliveries) != 1 {
		t.Fatalf("merged = %#v", merged)
	}
}

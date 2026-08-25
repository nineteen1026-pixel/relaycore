package signing

import (
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	now := time.Unix(1700000000, 0)
	body := []byte(`{"ok":true}`)
	signature := Sign("secret", now, body)
	if err := Verify("secret", signature, body, now.Add(time.Minute), 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := Verify("wrong", signature, body, now, time.Minute); err == nil {
		t.Fatal("wrong secret verified")
	}
	if err := Verify("secret", signature, body, now.Add(time.Hour), time.Minute); err == nil {
		t.Fatal("stale signature verified")
	}
}

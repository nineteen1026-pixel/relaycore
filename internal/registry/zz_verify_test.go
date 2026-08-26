package registry

import (
	"context"
	"testing"
	"time"

	"relaycore/internal/model"
)

func TestVerifyWatchEventuallyDeliversLatestRegistryState(t *testing.T) {
	r := New(); _ = r.Add(model.Endpoint{ID:"sink", Name:"old"})
	events := make(chan struct{}, 2)
	ctx, cancel := context.WithCancel(context.Background()); defer cancel()
	out := r.Watch(ctx, events)
	events <- struct{}{}
	time.Sleep(10 * time.Millisecond)
	_ = r.Replace(model.Endpoint{ID:"sink", Name:"latest"})
	events <- struct{}{}
	time.Sleep(10 * time.Millisecond)
	select {
	case snapshot := <-out:
		if len(snapshot) != 1 || snapshot[0].Name != "latest" { t.Fatalf("stale snapshot=%+v", snapshot) }
	case <-time.After(time.Second): t.Fatal("watch produced no snapshot")
	}
}

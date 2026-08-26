package metrics

import "testing"

func TestSnapshotSortedAndIndependent(t *testing.T) {
	r := New()
	_ = r.Add("z", 2)
	_ = r.Set("a", 4)
	_ = r.Observe("latency", 5)
	_ = r.Observe("latency", 15)
	snapshot := r.Snapshot()
	if snapshot.Counters[0].Name != "a" || snapshot.Histograms[0].Mean != 10 {
		t.Fatalf("snapshot = %#v", snapshot)
	}
	snapshot.Counters[0].Value = 99
	if r.Snapshot().Counters[0].Value != 4 {
		t.Fatal("snapshot mutation leaked")
	}
}

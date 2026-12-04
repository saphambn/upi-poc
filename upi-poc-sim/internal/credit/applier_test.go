package credit

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func recs(offsets ...int64) []*kgo.Record {
	out := make([]*kgo.Record, 0, len(offsets))
	for _, o := range offsets {
		out = append(out, &kgo.Record{Topic: "credit.events", Partition: 0, Offset: o})
	}
	return out
}

// A record that fails (KeyDB error, FENCED, ZooKeeper suspended) must stop the partition: only the
// prefix before it is committed, and the consumer is rewound to it.
func TestProcessPartitionStopsAtFirstFailure(t *testing.T) {
	var seen []int64
	done, failed := processPartition(recs(10, 11, 12), func(r *kgo.Record) bool {
		seen = append(seen, r.Offset)
		return r.Offset != 11
	})
	if len(done) != 1 || done[0].Offset != 10 {
		t.Fatalf("want only offset 10 committable, got %v", offsetsOf(done))
	}
	if failed == nil || failed.Offset != 11 {
		t.Fatalf("want failed offset 11, got %v", failed)
	}
	if len(seen) != 2 {
		t.Fatalf("records after the failure must not be handled in this pass, handled %v", seen)
	}

	done, failed = processPartition(recs(20, 21), func(*kgo.Record) bool { return true })
	if failed != nil || len(done) != 2 {
		t.Fatalf("all handled: want 2 done and no failure, got %v / %v", offsetsOf(done), failed)
	}

	done, failed = processPartition(recs(30, 31), func(*kgo.Record) bool { return false })
	if len(done) != 0 || failed == nil || failed.Offset != 30 {
		t.Fatalf("first fails: want nothing committable and failed=30, got %v / %v", offsetsOf(done), failed)
	}
}

// Holding back a credit during a ZooKeeper suspension must not depend on metrics being configured.
func TestSuspendedCreditIsHeldWithoutMetrics(t *testing.T) {
	a := &Applier{} // metrics nil
	if a.skipNotOwned("BANK10", "zk_suspended") {
		t.Fatal("zk_suspended credit must be held (not committed) even with nil metrics")
	}
	if !a.skipNotOwned("BANK10", "not_owner") {
		t.Fatal("credit for a bank owned elsewhere may be skipped")
	}
}

func offsetsOf(rs []*kgo.Record) []int64 {
	out := make([]int64, 0, len(rs))
	for _, r := range rs {
		out = append(out, r.Offset)
	}
	return out
}

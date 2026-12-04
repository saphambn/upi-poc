package verifier

import "testing"

// I5 must see writes from every site: the local topic and the MM2 mirrors of the other DCs.
func TestIsCompletedTopic(t *testing.T) {
	for name, want := range map[string]bool{
		"txn.completed":            true,
		"han.txn.completed":        true,
		"hl.txn.completed":         true,
		"dc-han.txn.completed":     true,
		"credit.events":            false,
		"han.credit.events":        false,
		"txn.completed.internal":   false,
		"mm2-offsets.han.internal": false,
	} {
		if got := isCompletedTopic(name); got != want {
			t.Errorf("isCompletedTopic(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestPlanReadSkipsEmptyPartitions(t *testing.T) {
	starts := map[string]map[int32]int64{"txn.completed": {0: 0, 1: 5}, "han.txn.completed": {0: 7}}
	ends := map[string]map[int32]int64{"txn.completed": {0: 10, 1: 5}, "han.txn.completed": {0: 9}}
	plan := planRead(starts, ends)
	if got := plan["txn.completed"][0]; got != [2]int64{0, 10} {
		t.Errorf("txn.completed/0: want [0 10], got %v", got)
	}
	if _, ok := plan["txn.completed"][1]; ok {
		t.Error("txn.completed/1 is empty (start == end) and must be skipped")
	}
	if got := plan["han.txn.completed"][0]; got != [2]int64{7, 9} {
		t.Errorf("han.txn.completed/0: want [7 9], got %v", got)
	}
}

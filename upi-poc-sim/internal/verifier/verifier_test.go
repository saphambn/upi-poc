package verifier

import (
	"testing"
	"time"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/loadgen"
	"github.com/mdp/upi-poc-sim/internal/txn"
)

func TestEvalInvariantsI1ThroughI6(t *testing.T) {
	homeMap := &config.HomeDCMap{
		DCs: []string{"dc-han", "dc-hl"},
		Banks: map[string]config.BankHomeConfig{
			"BANK05": {HomeDC: "dc-han", CapMinor: 500},
			"BANK10": {HomeDC: "dc-hl", CapMinor: 500},
		},
	}
	t0 := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)

	ledgers := map[string][]LedgerEntry{
		"BANK05": {
			{TxnID: "T1", Bank: "BANK05", Op: "debit", AmountMinor: 300, AppliedAt: t0},
			{TxnID: "T2", Bank: "BANK05", Op: "debit", AmountMinor: 200, AppliedAt: t0.Add(time.Second)},
			{TxnID: "T2", Bank: "BANK05", Op: "reverse", AmountMinor: 200, AppliedAt: t0.Add(2 * time.Second)},
		},
		"BANK10": {
			{TxnID: "T1", Bank: "BANK10", Op: "credit", AmountMinor: 300, AppliedAt: t0.Add(500 * time.Millisecond)},
		},
	}
	all := append(append([]LedgerEntry{}, ledgers["BANK05"]...), ledgers["BANK10"]...)

	// I1 pass & lost-update fail
	ndOK := map[string]map[string]int64{
		"BANK05": {"dc-han": 300, "dc-hl": 300},
		"BANK10": {"dc-han": -300, "dc-hl": -300},
	}
	i1Pass, _ := EvalI1(homeMap, map[string]string{"BANK05": "dc-han", "BANK10": "dc-hl"}, ledgers, ndOK)
	if !i1Pass.Pass {
		t.Fatalf("expected I1 pass, got %+v", i1Pass)
	}
	ndLostUpdate := map[string]map[string]int64{
		"BANK05": {"dc-han": 100, "dc-hl": 100},
		"BANK10": {"dc-han": -300, "dc-hl": -300},
	}
	i1Fail, _ := EvalI1(homeMap, map[string]string{"BANK05": "dc-han", "BANK10": "dc-hl"}, ledgers, ndLostUpdate)
	if i1Fail.Pass || i1Fail.Violations != 1 {
		t.Fatalf("expected I1 failure on BANK05 lost update, got %+v", i1Fail)
	}

	// I2 pass & unreversed/double-debit fail
	if r := EvalI2(all); !r.Pass {
		t.Fatalf("expected I2 pass, got %+v", r)
	}
	badEntries := append(all, LedgerEntry{TxnID: "T3", Bank: "BANK05", Op: "debit", AmountMinor: 100, AppliedAt: t0})
	if r := EvalI2(badEntries); r.Pass || r.Violations != 1 {
		t.Fatalf("expected I2 failure on dangling debit T3, got %+v", r)
	}

	// I3 cap check including takeover temp margin window
	if r := EvalI3(homeMap, ledgers, nil); !r.Pass {
		t.Fatalf("expected I3 pass, got %+v", r)
	}
	tightWindow := []CapWindow{{Bank: "BANK05", Start: t0, End: t0.Add(5 * time.Second), CapMinor: 400}}
	if r := EvalI3(homeMap, ledgers, tightWindow); r.Pass || r.Violations != 1 {
		t.Fatalf("expected I3 failure when running nd=500 > tempCap=400, got %+v", r)
	}

	// I4 downstream exactly-once
	succ := map[string]struct{}{"T1": {}}
	if r := EvalI4(succ, map[string]struct{}{"T1": {}}, map[string]struct{}{"T1": {}}); !r.Pass {
		t.Fatalf("expected I4 pass, got %+v", r)
	}
	if r := EvalI4(succ, map[string]struct{}{"T1": {}, "T2": {}}, map[string]struct{}{}); r.Pass || r.Violations != 2 {
		t.Fatalf("expected I4 failure for extra urcs and missing cass, got %+v", r)
	}

	// I5 fencing check
	takeovers := []TakeoverEvent{{Bank: "BANK05", NewEpoch: 8, TakeoverAtMs: 10000, LeaseGraceMs: 5000}}
	recs := []RecordEpochTimestamp{
		{Source: "kafka", ID: "T-BEFORE", Bank: "BANK05", Epoch: 7, WrittenMs: 14000},
		{Source: "keydb", ID: "T-STALE", Bank: "BANK05", Epoch: 7, WrittenMs: 16000},
	}
	if r := EvalI5(takeovers, recs); r.Pass || r.Violations != 1 {
		t.Fatalf("expected I5 violation for T-STALE after grace, got %+v", r)
	}

	// I6 client-server match
	clLogs := []loadgen.TxnLogEntry{
		{TxnID: "T1", Status: txn.APIStatusSuccess},
		{TxnID: "T2", Status: txn.APIStatusPending},
	}
	if r := EvalI6(clLogs, map[string]string{"T1": txn.StateSuccess, "T2": txn.StateReversed}); !r.Pass {
		t.Fatalf("expected I6 pass, got %+v", r)
	}
	if r := EvalI6(clLogs, map[string]string{"T1": txn.StateSuccess, "T2": txn.StateDebitUncertain}); r.Pass {
		t.Fatalf("expected I6 failure for unresolved PENDING T2, got %+v", r)
	}
}

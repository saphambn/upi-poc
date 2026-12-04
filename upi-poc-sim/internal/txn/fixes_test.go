package txn

import (
	"context"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/mdp/upi-poc-sim/internal/bankclient"
	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/ownership"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

// Once the bank has approved the money movement, a KeyDB step that is fenced (takeover bumped the
// epoch) must answer PENDING, not FAILED: recovery completes the transaction, and a FAILED answer
// invites a client retry that pays twice (I6 mismatch).
func TestMoneyMovedThenFencedAnswersPending(t *testing.T) {
	ctx := context.Background()
	approved := func(string, string) (bankclient.OpResult, error) {
		return bankclient.OpResult{Result: "APPROVED"}, nil
	}

	t.Run("finalize fenced after credit approved", func(t *testing.T) {
		var kdb *memKeyDB
		bank := &fakeBankClient{
			debitFn: approved,
			creditFn: func(b, id string) (bankclient.OpResult, error) {
				_ = kdb.SetEpoch(ctx, "BANK05", 8) // takeover elsewhere between credit and finalize
				return approved(b, id)
			},
		}
		proc, _, k := setupTestProcessor(t, config.ModeSingleWriter, bank)
		kdb = k
		resp := proc.HandlePay(ctx, sampleReq("TXN-FIN-FENCED", 300), "dc-sg", 0)
		if resp.Status != APIStatusPending || resp.Code != CodeInProgress {
			t.Fatalf("expected PENDING/IN_PROGRESS, got %s/%s", resp.Status, resp.Code)
		}
		rec, _ := kdb.GetTxn(ctx, "TXN-FIN-FENCED")
		if rec == nil || rec.State != StateCreditSent {
			t.Fatalf("expected txn left in CREDIT_SENT for recovery, got %+v", rec)
		}
	})

	t.Run("DEBITED transition fenced after debit approved", func(t *testing.T) {
		var kdb *memKeyDB
		bank := &fakeBankClient{
			debitFn: func(b, id string) (bankclient.OpResult, error) {
				_ = kdb.SetEpoch(ctx, "BANK05", 8)
				return approved(b, id)
			},
			creditFn: approved,
		}
		proc, _, k := setupTestProcessor(t, config.ModeSingleWriter, bank)
		kdb = k
		resp := proc.HandlePay(ctx, sampleReq("TXN-DEB-FENCED", 300), "dc-sg", 0)
		if resp.Status != APIStatusPending || resp.Code != CodeInProgress {
			t.Fatalf("expected PENDING/IN_PROGRESS, got %s/%s", resp.Status, resp.Code)
		}
	})

	t.Run("fenced before any bank call still fails", func(t *testing.T) {
		proc, _, kdb := setupTestProcessor(t, config.ModeSingleWriter, &fakeBankClient{debitFn: approved, creditFn: approved})
		_ = kdb.SetEpoch(ctx, "BANK05", 8) // cached epoch 7 is stale from the start
		resp := proc.HandlePay(ctx, sampleReq("TXN-EARLY-FENCED", 300), "dc-sg", 0)
		if resp.Status != APIStatusFailed || resp.Code != CodeFenced {
			t.Fatalf("expected FAILED/FENCED when nothing moved, got %s/%s", resp.Status, resp.Code)
		}
	})
}

// inflight:{bank} entries whose txn hash expired or is already terminal must be dropped by recovery;
// otherwise they crowd out real stuck transactions and block mode switches forever.
func TestRecoveryPrunesStaleInflight(t *testing.T) {
	ctx := context.Background()
	_, rec, kdb := setupTestProcessor(t, config.ModeSingleWriter, &fakeBankClient{})
	kdb.mu.Lock()
	kdb.inflight["BANK05"] = map[string]int64{"TXN-EXPIRED": 1, "TXN-DONE": 1}
	kdb.txns["TXN-DONE"] = &keydb.TxnRecord{TxnID: "TXN-DONE", State: StateSuccess, Remitter: "BANK05", Epoch: 7}
	kdb.mu.Unlock()

	if err := rec.SweepBank(ctx, "BANK05", true); err != nil {
		t.Fatal(err)
	}
	ids, _ := kdb.InflightIDs(ctx, "BANK05")
	if len(ids) != 0 {
		t.Fatalf("expected stale inflight entries removed, still have %v", ids)
	}
}

// A takeover must recover the in-flight transactions it inherits (Spec step 5) even though the new
// owner does not yet serve new transactions (step 6).
func TestTakeoverRecoversInheritedTransactions(t *testing.T) {
	ctx := context.Background()
	kdb := newMemKeyDB()
	_ = kdb.SetEpoch(ctx, "BANK05", 7)
	_ = kdb.SetCap(ctx, "BANK05", 1000)
	// Left behind by the old owner dc-hl: both bank legs applied, KeyDB still CREDIT_SENT.
	kdb.txns["TXN-INHERITED"] = &keydb.TxnRecord{
		TxnID: "TXN-INHERITED", State: StateCreditSent, Remitter: "BANK05", Beneficiary: "BANK10",
		BeneficiaryAccount: "ACC-10-1", AmountMinor: 300, OwnerDC: "dc-hl", Epoch: 7,
	}
	kdb.nd["BANK05"] = 300
	kdb.inflight["BANK05"] = map[string]int64{"TXN-INHERITED": time.Now().UnixMilli()}

	homeMap := &config.HomeDCMap{
		DCs: []string{"dc-han", "dc-hl"},
		Banks: map[string]config.BankHomeConfig{
			"BANK05": {HomeDC: "dc-hl", CapMinor: 1000},
			"BANK10": {HomeDC: "dc-hl", CapMinor: 1000},
		},
	}
	zkStub := &stubZK{nodes: map[string][]byte{"/upi/owners/BANK05": []byte(`{"dc":"dc-hl","epoch":7}`)}}
	bank := &fakeBankClient{
		statusFn: func(string, string, string) (bankclient.StatusResult, error) {
			return bankclient.StatusResult{Status: "APPLIED"}, nil
		},
	}

	var (
		mgr                 *ownership.Manager
		recovery            *RecoveryWorker
		servedDuringRecover = true
	)
	mgr = ownership.NewManager(ownership.ManagerConfig{
		DCID:           "dc-han",
		InstanceID:     "pu-han",
		ZKServers:      []string{"zk:2181"},
		SessionTimeout: 200 * time.Millisecond,
		LeaseGrace:     20 * time.Millisecond,
		SafetyMargin:   100,
		HomeMap:        homeMap,
		KeyDB:          kdb,
		Dial: func([]string, time.Duration) (ownership.ZKConn, <-chan zk.Event, error) {
			ch := make(chan zk.Event, 1)
			ch <- zk.Event{Type: zk.EventSession, State: zk.StateHasSession}
			return zkStub, ch, nil
		},
		Hooks: ownership.TakeoverHooks{
			RecoverBank: func(c context.Context, b string) error {
				_, _, _, servedDuringRecover = mgr.CheckOwner(b)
				return recovery.SweepBank(c, b, true)
			},
		},
	})
	if err := mgr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mgr.Close)
	proc := NewProcessor(ProcessorConfig{
		DCID: "dc-han", Mode: config.ModeSingleWriter, KeyDB: kdb, Ownership: mgr, BankClient: bank,
		TxnTTL: time.Hour, BackoffMin: time.Millisecond, BackoffMax: 5 * time.Millisecond,
	})
	recovery = NewRecoveryWorker(proc, homeMap)

	next, err := mgr.Takeover(ctx, "BANK05")
	if err != nil {
		t.Fatalf("takeover: %v", err)
	}
	if next.Epoch != 8 {
		t.Fatalf("expected epoch 8, got %d", next.Epoch)
	}
	if servedDuringRecover {
		t.Fatal("new transactions must not be accepted before recovery and lease (Spec step 6)")
	}
	rec, _ := kdb.GetTxn(ctx, "TXN-INHERITED")
	if rec == nil || rec.State != StateSuccess {
		t.Fatalf("expected inherited txn recovered to SUCCESS during takeover, got %+v", rec)
	}
	if _, _, _, ok := mgr.CheckOwner("BANK05"); !ok {
		t.Fatal("expected dc-han to serve BANK05 after takeover completed")
	}
}

// When PAY_SYNC_TIMEOUT_MS answers PENDING, the final outcome is still counted exactly once.
func TestSyncTimeoutCountsFinalOutcomeOnce(t *testing.T) {
	ctx := context.Background()
	approved := func(string, string) (bankclient.OpResult, error) {
		return bankclient.OpResult{Result: "APPROVED"}, nil
	}
	bank := &fakeBankClient{
		debitFn: func(b, id string) (bankclient.OpResult, error) {
			time.Sleep(150 * time.Millisecond) // slower than the sync timeout below
			return approved(b, id)
		},
		creditFn: approved,
	}
	proc, _, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)
	reg := prometheus.NewRegistry()
	proc.metrics = telemetry.NewPUMetrics(reg)
	proc.paySyncTimeout = 30 * time.Millisecond

	resp := proc.HandlePay(ctx, sampleReq("TXN-SLOW", 200), "dc-sg", 0)
	if resp.Status != APIStatusPending {
		t.Fatalf("expected PENDING on sync timeout, got %s", resp.Status)
	}
	deadline := time.Now().Add(3 * time.Second)
	for sumMetric(t, reg, "upi_txn_total") < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // a second (wrong) increment would land by now
	if got := sumMetric(t, reg, "upi_txn_total"); got != 1 {
		t.Fatalf("expected upi_txn_total == 1, got %v", got)
	}
	if got := sumMetric(t, reg, "upi_pay_sync_timeout_total"); got != 1 {
		t.Fatalf("expected upi_pay_sync_timeout_total == 1, got %v", got)
	}
	if rec, _ := kdb.GetTxn(ctx, "TXN-SLOW"); rec == nil || rec.State != StateSuccess {
		t.Fatalf("expected pipeline to finish SUCCESS, got %+v", rec)
	}
}

func sumMetric(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if c := m.GetCounter(); c != nil {
				sum += c.GetValue()
			}
		}
	}
	return sum
}

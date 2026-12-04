package txn

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdp/upi-poc-sim/internal/bankclient"
	"github.com/mdp/upi-poc-sim/internal/config"
)

// inlineProcessor enables the in-flow status check (production default) with short test timings.
func inlineProcessor(t *testing.T, bank bankclient.Client, settle, stuckAfter time.Duration) (*Processor, *memKeyDB) {
	t.Helper()
	proc, _, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)
	proc.inlineConfirm = true
	proc.notFoundSettle = settle
	proc.stuckAfter = stuckAfter
	proc.paySyncTimeout = 5 * time.Second
	return proc, kdb
}

var (
	approved = func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil }
	timedOut = func(string, string) (bankclient.OpResult, error) {
		return bankclient.OpResult{}, context.DeadlineExceeded
	}
	statusOnly = func(want string, st func() string) func(string, string, string) (bankclient.StatusResult, error) {
		return func(_, _, op string) (bankclient.StatusResult, error) {
			if op != want {
				return bankclient.StatusResult{}, errors.New("unexpected op " + op)
			}
			return bankclient.StatusResult{Status: st()}, nil
		}
	}
)

// A debit that timed out but was applied by the bank (bank-sim timeoutRate) finishes as SUCCESS in the
// same request instead of PENDING/DEBIT_UNCERTAIN for STUCK_AFTER_MS.
func TestDebitTimeoutAppliedCompletesInline(t *testing.T) {
	ctx := context.Background()
	bank := &fakeBankClient{debitFn: timedOut, creditFn: approved, statusFn: statusOnly("debit", func() string { return "APPLIED" })}
	proc, kdb := inlineProcessor(t, bank, time.Second, 2*time.Second)

	resp := proc.HandlePay(ctx, sampleReq("TXN-IN-1", 300), "dc-sg", 0)
	if resp.Status != APIStatusSuccess {
		t.Fatalf("want SUCCESS, got %s/%s", resp.Status, resp.Code)
	}
	if rec, _ := kdb.GetTxn(ctx, "TXN-IN-1"); rec == nil || rec.State != StateSuccess {
		t.Fatalf("want state SUCCESS, got %+v", rec)
	}
	if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 300 {
		t.Fatalf("want nd 300, got %d", nd)
	}
}

// A failed debit the bank never applied (bank-sim errorRate) is declined and the limit released,
// but only after the settle window.
func TestDebitErrorNotFoundDeclinesAfterSettle(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	bank := &fakeBankClient{
		debitFn: func(string, string) (bankclient.OpResult, error) {
			return bankclient.OpResult{}, errors.New("HTTP 500")
		},
		creditFn: approved,
		statusFn: statusOnly("debit", func() string { calls.Add(1); return "NOT_FOUND" }),
	}
	const settle = 80 * time.Millisecond
	proc, kdb := inlineProcessor(t, bank, settle, 2*time.Second)

	start := time.Now()
	resp := proc.HandlePay(ctx, sampleReq("TXN-IN-2", 300), "dc-sg", 0)
	if resp.Status != APIStatusDeclined || resp.Code != CodeDebitDeclined {
		t.Fatalf("want DECLINED/DEBIT_DECLINED, got %s/%s", resp.Status, resp.Code)
	}
	if el := time.Since(start); el < settle {
		t.Fatalf("declined after %v, before the %v settle window", el, settle)
	}
	if calls.Load() < 2 {
		t.Fatalf("an early NOT_FOUND must be re-checked after the settle point; status calls = %d", calls.Load())
	}
	if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 0 {
		t.Fatalf("want limit released (nd 0), got %d", nd)
	}
}

// The race the settle window exists for: status says NOT_FOUND while the debit is still in flight,
// then the bank applies it. The transaction must complete, not be declined with the money gone.
func TestDebitLateApplyIsNotDeclined(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	bank := &fakeBankClient{
		debitFn:  timedOut,
		creditFn: approved,
		statusFn: statusOnly("debit", func() string {
			if calls.Add(1) == 1 {
				return "NOT_FOUND"
			}
			return "APPLIED"
		}),
	}
	proc, kdb := inlineProcessor(t, bank, 100*time.Millisecond, 2*time.Second)

	resp := proc.HandlePay(ctx, sampleReq("TXN-IN-3", 300), "dc-sg", 0)
	if resp.Status != APIStatusSuccess {
		t.Fatalf("want SUCCESS after late apply, got %s/%s", resp.Status, resp.Code)
	}
	if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 300 {
		t.Fatalf("want nd 300, got %d", nd)
	}
}

func TestCreditUncertainResolvedInline(t *testing.T) {
	ctx := context.Background()

	t.Run("applied -> SUCCESS", func(t *testing.T) {
		bank := &fakeBankClient{debitFn: approved, creditFn: timedOut, statusFn: statusOnly("credit", func() string { return "APPLIED" })}
		proc, kdb := inlineProcessor(t, bank, time.Second, 2*time.Second)
		resp := proc.HandlePay(ctx, sampleReq("TXN-IN-4", 200), "dc-sg", 0)
		if resp.Status != APIStatusSuccess {
			t.Fatalf("want SUCCESS, got %s/%s", resp.Status, resp.Code)
		}
		if rec, _ := kdb.GetTxn(ctx, "TXN-IN-4"); rec == nil || rec.State != StateSuccess {
			t.Fatalf("want state SUCCESS, got %+v", rec)
		}
	})

	t.Run("not found -> reverse -> CREDIT_FAILED_REVERSED", func(t *testing.T) {
		bank := &fakeBankClient{
			debitFn: approved,
			creditFn: func(string, string) (bankclient.OpResult, error) {
				return bankclient.OpResult{}, errors.New("HTTP 500")
			},
			reverseFn: approved,
			statusFn:  statusOnly("credit", func() string { return "NOT_FOUND" }),
		}
		proc, kdb := inlineProcessor(t, bank, 20*time.Millisecond, 2*time.Second)
		resp := proc.HandlePay(ctx, sampleReq("TXN-IN-5", 200), "dc-sg", 0)
		if resp.Status != APIStatusFailed || resp.Code != CodeCreditFailedReversed {
			t.Fatalf("want FAILED/CREDIT_FAILED_REVERSED, got %s/%s", resp.Status, resp.Code)
		}
		if rec, _ := kdb.GetTxn(ctx, "TXN-IN-5"); rec == nil || rec.State != StateReversed {
			t.Fatalf("want state REVERSED, got %+v", rec)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 0 {
			t.Fatalf("want nd 0 after reversal, got %d", nd)
		}
	})
}

// If status cannot be confirmed inside the window, the transaction stays UNCERTAIN with the limit held
// and is left to the recovery sweep (never released on a timeout).
func TestUnconfirmedStaysUncertainForRecovery(t *testing.T) {
	ctx := context.Background()
	bank := &fakeBankClient{
		debitFn:  timedOut,
		creditFn: approved,
		statusFn: func(string, string, string) (bankclient.StatusResult, error) {
			return bankclient.StatusResult{}, context.DeadlineExceeded
		},
	}
	proc, kdb := inlineProcessor(t, bank, 10*time.Millisecond, 60*time.Millisecond)

	resp := proc.HandlePay(ctx, sampleReq("TXN-IN-6", 300), "dc-sg", 0)
	if resp.Status != APIStatusPending || resp.Code != CodeDebitUncertain {
		t.Fatalf("want PENDING/DEBIT_UNCERTAIN, got %s/%s", resp.Status, resp.Code)
	}
	if rec, _ := kdb.GetTxn(ctx, "TXN-IN-6"); rec == nil || rec.State != StateDebitUncertain {
		t.Fatalf("want state DEBIT_UNCERTAIN, got %+v", rec)
	}
	if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 300 {
		t.Fatalf("limit must stay held, nd = %d", nd)
	}
}

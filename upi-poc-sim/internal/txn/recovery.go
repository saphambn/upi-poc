package txn

import (
	"context"
	"sync"
	"time"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
)

// RecoveryWorker scans stuck in-flight transactions in KeyDB and drives them forward safely.
type RecoveryWorker struct {
	proc       *Processor
	homeMap    *config.HomeDCMap
	mu         sync.Mutex
	nextTry    map[string]time.Time
	backoffFor map[string]time.Duration
}

// NewRecoveryWorker creates a RecoveryWorker.
func NewRecoveryWorker(proc *Processor, homeMap *config.HomeDCMap) *RecoveryWorker {
	return &RecoveryWorker{
		proc:       proc,
		homeMap:    homeMap,
		nextTry:    make(map[string]time.Time),
		backoffFor: make(map[string]time.Duration),
	}
}

// Run starts the background recovery scan loop and periodic gauge updates until ctx is canceled.
func (w *RecoveryWorker) Run(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = w.SweepOwned(ctx, false)
			w.RefreshGauges(ctx)
		}
	}
}

// SweepOwned scans stuck transactions for all banks currently owned by this PU (or all banks in multi-writer).
func (w *RecoveryWorker) SweepOwned(ctx context.Context, forceImmediate bool) error {
	banks := w.targetBanks()
	for _, bank := range banks {
		if err := w.SweepBank(ctx, bank, forceImmediate); err != nil {
			return err
		}
	}
	return nil
}

// SweepBank recovers stuck transactions for a single bank.
// When forceImmediate is true (e.g. during takeover), all inflight entries are checked regardless of age.
func (w *RecoveryWorker) SweepBank(ctx context.Context, bank string, forceImmediate bool) error {
	maxScore := time.Now().Add(-w.proc.stuckAfter).UnixMilli()
	if forceImmediate {
		maxScore = time.Now().Add(time.Minute).UnixMilli()
	}
	ids, err := w.proc.kdb.InflightStuck(ctx, bank, maxScore, 500)
	if err != nil {
		return err
	}
	for _, txnID := range ids {
		if !forceImmediate && !w.readyForRetry(txnID) {
			continue
		}
		progressed, recErr := w.RecoverTxn(ctx, txnID, bank)
		if recErr != nil || !progressed {
			w.scheduleBackoff(txnID)
		} else {
			w.clearBackoff(txnID)
		}
	}
	return nil
}

// RecoverTxn executes one recovery advancement step for txnID according to the state machine table.
// Returns (progressed, err). Never releases Net Debit without explicit bank-sim confirmation.
func (w *RecoveryWorker) RecoverTxn(ctx context.Context, txnID, bank string) (bool, error) {
	rec, err := w.proc.kdb.GetTxn(ctx, txnID)
	if err != nil {
		return false, err
	}
	if rec == nil || IsTerminal(rec.State) {
		// Hash expired (TXN_TTL) or already final: the inflight entry is stale. Drop it so it does not
		// crowd real stuck transactions out of InflightStuck or block mode switches forever.
		if rmErr := w.proc.kdb.RemoveInflight(ctx, bank, txnID); rmErr != nil {
			return false, rmErr
		}
		return true, nil
	}

	mode := w.proc.Mode()
	enforceEpoch := mode != config.ModeMultiWriter
	epoch := rec.Epoch
	if enforceEpoch {
		// RecoveryEpoch also allows the takeover path (owner CAS done, lease not yet created), where
		// CheckOwner still refuses new transactions.
		ep, ok := w.proc.own.RecoveryEpoch(rec.Remitter)
		if !ok {
			return false, nil
		}
		// Keep original epoch for multi-writer; after takeover the new owner uses its current epoch.
		epoch = ep
	}

	switch rec.State {
	case StateReserved, StateDebitSent, StateDebitUncertain:
		st, err := w.proc.bank.Status(ctx, rec.Remitter, rec.TxnID, "debit")
		if err != nil {
			if rec.State == StateDebitSent {
				_, _ = w.proc.kdb.Transition(ctx, keydb.TransitionParams{
					TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
					OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
					AllowedFrom: []string{StateDebitSent}, NewState: StateDebitUncertain,
					NowMs: time.Now().UnixMilli(),
				})
				w.recordAction(StateDebitSent, StateDebitUncertain)
			}
			return false, err
		}
		if st.Status == "NOT_FOUND" {
			out, relErr := w.proc.kdb.Release(ctx, keydb.ReleaseParams{
				TxnID: rec.TxnID, Remitter: rec.Remitter, Epoch: epoch, EnforceEpoch: enforceEpoch,
				AllowedFrom: []string{StateReserved, StateDebitSent, StateDebitUncertain},
				NewState:    StateDebitDeclined, NowMs: time.Now().UnixMilli(),
			})
			if relErr != nil || (out.Code != "OK" && out.Code != "ALREADY_RELEASED") {
				return false, relErr
			}
			w.recordAction(rec.State, StateDebitDeclined)
			return true, nil
		}
		// APPLIED -> move to DEBITED, then continue immediately to credit
		out, trErr := w.proc.kdb.Transition(ctx, keydb.TransitionParams{
			TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
			OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom: []string{StateReserved, StateDebitSent, StateDebitUncertain},
			NewState:    StateDebited, NowMs: time.Now().UnixMilli(),
		})
		if trErr != nil || out.Code != "OK" {
			return false, trErr
		}
		w.recordAction(rec.State, StateDebited)
		return w.driveFromDebited(ctx, rec, epoch, enforceEpoch, mode)

	case StateDebited:
		return w.driveFromDebited(ctx, rec, epoch, enforceEpoch, mode)

	case StateCreditSent, StateCreditUncertain:
		st, err := w.proc.bank.Status(ctx, rec.Beneficiary, rec.TxnID, "credit")
		if err != nil {
			if rec.State == StateCreditSent {
				_, _ = w.proc.kdb.Transition(ctx, keydb.TransitionParams{
					TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
					OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
					AllowedFrom: []string{StateCreditSent}, NewState: StateCreditUncertain,
					NowMs: time.Now().UnixMilli(),
				})
				w.recordAction(StateCreditSent, StateCreditUncertain)
			}
			return false, err
		}
		if st.Status == "APPLIED" {
			out, trErr := w.proc.kdb.Transition(ctx, keydb.TransitionParams{
				TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
				OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
				AllowedFrom:    []string{StateCreditSent, StateCreditUncertain},
				NewState:       StateSuccess,
				NowMs:          time.Now().UnixMilli(),
				EmitOutbox:     true,
				CompletedAtISO: time.Now().UTC().Format(time.RFC3339Nano),
				DirectCredit:   mode == config.ModeMultiWriter,
			})
			if trErr != nil || out.Code != "OK" {
				return false, trErr
			}
			w.recordAction(rec.State, StateSuccess)
			return true, nil
		}
		// NOT_FOUND -> REVERSE_SENT then execute reverse
		out, trErr := w.proc.kdb.Transition(ctx, keydb.TransitionParams{
			TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
			OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom: []string{StateCreditSent, StateCreditUncertain},
			NewState:    StateReverseSent, NowMs: time.Now().UnixMilli(),
		})
		if trErr != nil || out.Code != "OK" {
			return false, trErr
		}
		w.recordAction(rec.State, StateReverseSent)
		return w.driveReverse(ctx, rec, epoch, enforceEpoch)

	case StateReverseSent:
		return w.driveReverse(ctx, rec, epoch, enforceEpoch)
	}
	return false, nil
}

func (w *RecoveryWorker) driveFromDebited(ctx context.Context, rec *keydb.TxnRecord, epoch int64, enforceEpoch bool, mode config.WriteMode) (bool, error) {
	out, err := w.proc.kdb.Transition(ctx, keydb.TransitionParams{
		TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
		OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
		AllowedFrom: []string{StateDebited}, NewState: StateCreditSent, NowMs: time.Now().UnixMilli(),
	})
	if err != nil || out.Code != "OK" {
		return false, err
	}
	w.recordAction(StateDebited, StateCreditSent)

	acc := rec.BeneficiaryAccount
	if acc == "" {
		acc = "ACC-RECOVERY"
	}
	credRes, credErr := w.proc.bank.Credit(ctx, rec.Beneficiary, rec.TxnID, acc, rec.AmountMinor)
	if credErr != nil {
		_, _ = w.proc.kdb.Transition(ctx, keydb.TransitionParams{
			TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
			OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom: []string{StateCreditSent}, NewState: StateCreditUncertain, NowMs: time.Now().UnixMilli(),
		})
		w.recordAction(StateCreditSent, StateCreditUncertain)
		return false, credErr
	}
	if credRes.Result == "APPROVED" {
		out, trErr := w.proc.kdb.Transition(ctx, keydb.TransitionParams{
			TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
			OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom:    []string{StateCreditSent},
			NewState:       StateSuccess,
			NowMs:          time.Now().UnixMilli(),
			EmitOutbox:     true,
			CompletedAtISO: time.Now().UTC().Format(time.RFC3339Nano),
			DirectCredit:   mode == config.ModeMultiWriter,
		})
		if trErr != nil || out.Code != "OK" {
			return false, trErr
		}
		w.recordAction(StateCreditSent, StateSuccess)
		return true, nil
	}
	out, trErr := w.proc.kdb.Transition(ctx, keydb.TransitionParams{
		TxnID: rec.TxnID, Remitter: rec.Remitter, Beneficiary: rec.Beneficiary,
		OwnerDC: w.proc.dcID, Epoch: epoch, EnforceEpoch: enforceEpoch,
		AllowedFrom: []string{StateCreditSent}, NewState: StateReverseSent, NowMs: time.Now().UnixMilli(),
	})
	if trErr != nil || out.Code != "OK" {
		return false, trErr
	}
	w.recordAction(StateCreditSent, StateReverseSent)
	return w.driveReverse(ctx, rec, epoch, enforceEpoch)
}

func (w *RecoveryWorker) driveReverse(ctx context.Context, rec *keydb.TxnRecord, epoch int64, enforceEpoch bool) (bool, error) {
	revRes, revErr := w.proc.bank.Reverse(ctx, rec.Remitter, rec.TxnID)
	if revErr != nil || revRes.Result != "APPROVED" {
		return false, revErr
	}
	out, relErr := w.proc.kdb.Release(ctx, keydb.ReleaseParams{
		TxnID: rec.TxnID, Remitter: rec.Remitter, Epoch: epoch, EnforceEpoch: enforceEpoch,
		AllowedFrom: []string{StateReverseSent}, NewState: StateReversed, NowMs: time.Now().UnixMilli(),
	})
	if relErr != nil || (out.Code != "OK" && out.Code != "ALREADY_RELEASED") {
		return false, relErr
	}
	w.recordAction(StateReverseSent, StateReversed)
	return true, nil
}

// RefreshGauges updates upi_net_debit_minor and upi_inflight metrics from local KeyDB.
func (w *RecoveryWorker) RefreshGauges(ctx context.Context) {
	if w.proc.metrics == nil {
		return
	}
	for bank := range w.homeMap.Banks {
		if nd, err := w.proc.kdb.GetNetDebit(ctx, bank); err == nil {
			w.proc.metrics.NetDebitMinor.WithLabelValues(bank, w.proc.dcID).Set(float64(nd))
		}
		counts := make(map[string]float64, len(AllStates))
		for _, st := range AllStates {
			counts[st] = 0
		}
		if ids, err := w.proc.kdb.InflightIDs(ctx, bank); err == nil {
			for _, id := range ids {
				if rec, gErr := w.proc.kdb.GetTxn(ctx, id); gErr == nil && rec != nil {
					counts[rec.State]++
				}
			}
		}
		for st, cnt := range counts {
			w.proc.metrics.Inflight.WithLabelValues(bank, st).Set(cnt)
		}
	}
}

func (w *RecoveryWorker) targetBanks() []string {
	if w.proc.Mode() == config.ModeMultiWriter {
		out := make([]string, 0, len(w.homeMap.Banks))
		for b := range w.homeMap.Banks {
			out = append(out, b)
		}
		return out
	}
	return w.proc.own.OwnedBanks()
}

func (w *RecoveryWorker) readyForRetry(txnID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	t, ok := w.nextTry[txnID]
	if !ok {
		return true
	}
	return !time.Now().Before(t)
}

func (w *RecoveryWorker) scheduleBackoff(txnID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	d := w.backoffFor[txnID]
	if d <= 0 {
		d = w.proc.backoffMin
	} else {
		d *= 2
		if d > w.proc.backoffMax {
			d = w.proc.backoffMax
		}
	}
	w.backoffFor[txnID] = d
	w.nextTry[txnID] = time.Now().Add(d)
}

func (w *RecoveryWorker) clearBackoff(txnID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.backoffFor, txnID)
	delete(w.nextTry, txnID)
}

func (w *RecoveryWorker) recordAction(from, to string) {
	if w.proc.metrics != nil {
		w.proc.metrics.RecoveryActions.WithLabelValues(from, to).Inc()
	}
}

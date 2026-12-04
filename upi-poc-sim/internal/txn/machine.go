package txn

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/mdp/upi-poc-sim/internal/bankclient"
	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/ownership"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

// PayRequest matches POST /v1/pay and POST /internal/v1/pay request JSON.
type PayRequest struct {
	TxnID              string `json:"txnId"`
	PSPID              string `json:"pspId"`
	RemitterBank       string `json:"remitterBank"`
	RemitterAccount    string `json:"remitterAccount"`
	BeneficiaryBank    string `json:"beneficiaryBank"`
	BeneficiaryAccount string `json:"beneficiaryAccount"`
	AmountMinor        int64  `json:"amountMinor"`
	Currency           string `json:"currency"`
	DeviceID           string `json:"deviceId"`
	CreatedAt          string `json:"createdAt"`
	RunID              string `json:"runId"`
}

// Timings captures per-stage durations in milliseconds.
type Timings struct {
	ForwardMs  float64 `json:"forwardMs"`
	ReserveMs  float64 `json:"reserveMs"`
	DebitMs    float64 `json:"debitMs"`
	CreditMs   float64 `json:"creditMs"`
	FinalizeMs float64 `json:"finalizeMs"`
	TotalMs    float64 `json:"totalMs"`
}

// PayResponse matches POST /v1/pay response JSON.
type PayResponse struct {
	TxnID     string  `json:"txnId"`
	Status    string  `json:"status"`
	Code      string  `json:"code"`
	IngressDC string  `json:"ingressDc"`
	OwnerDC   string  `json:"ownerDc"`
	Epoch     int64   `json:"epoch"`
	Timings   Timings `json:"timings"`
}

// FingerprintWriter asynchronously records device fingerprints in Cassandra.
type FingerprintWriter interface {
	UpsertAsync(deviceID, dc, txnID string, seenAt time.Time)
}

// Processor implements the UPI transaction state machine and recovery driver.
type Processor struct {
	dcID           string
	kdb            keydb.Store
	own            *ownership.Manager
	bank           bankclient.Client
	fingerprints   FingerprintWriter
	metrics        *telemetry.PUMetrics
	faults         *FaultController
	tracer         trace.Tracer
	paySyncTimeout time.Duration
	waitTimeout    time.Duration
	txnTTL         time.Duration
	stuckAfter     time.Duration
	backoffMin     time.Duration
	backoffMax     time.Duration
	notFoundSettle time.Duration
	inlineConfirm  bool

	modeMu sync.RWMutex
	mode   config.WriteMode
}

// ProcessorConfig supplies dependencies for Processor.
type ProcessorConfig struct {
	DCID           string
	Mode           config.WriteMode
	KeyDB          keydb.Store
	Ownership      *ownership.Manager
	BankClient     bankclient.Client
	Fingerprints   FingerprintWriter
	Metrics        *telemetry.PUMetrics
	Faults         *FaultController
	PaySyncTimeout time.Duration
	WaitTimeout    time.Duration
	TxnTTL         time.Duration
	StuckAfter     time.Duration
	BackoffMin     time.Duration
	BackoffMax     time.Duration
	// NotFoundSettle: after a debit/credit timed out or failed, a status NOT_FOUND is trusted only once
	// this long has passed since the call was sent, so a request still on its way to the bank is not
	// declined and then applied. Default 2 x BankTimeout (6 s).
	NotFoundSettle time.Duration
	// BankTimeout is the bank-sim call timeout, used for the NotFoundSettle default.
	BankTimeout time.Duration
	// DisableInlineConfirm leaves UNCERTAIN transactions to the recovery sweep only (tests of that path).
	DisableInlineConfirm bool
}

// NewProcessor constructs a transaction Processor.
func NewProcessor(cfg ProcessorConfig) *Processor {
	if cfg.Faults == nil {
		cfg.Faults = NewFaultController()
	}
	if cfg.TxnTTL <= 0 {
		cfg.TxnTTL = 48 * time.Hour
	}
	if cfg.PaySyncTimeout <= 0 {
		cfg.PaySyncTimeout = 5 * time.Second
	}
	if cfg.WaitTimeout <= 0 {
		cfg.WaitTimeout = 50 * time.Millisecond
	}
	if cfg.StuckAfter <= 0 {
		cfg.StuckAfter = 10 * time.Second
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = 500 * time.Millisecond
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 10 * time.Second
	}
	if cfg.BankTimeout <= 0 {
		cfg.BankTimeout = 3 * time.Second
	}
	if cfg.NotFoundSettle <= 0 {
		cfg.NotFoundSettle = 2 * cfg.BankTimeout
	}
	return &Processor{
		dcID:           cfg.DCID,
		mode:           cfg.Mode,
		kdb:            cfg.KeyDB,
		own:            cfg.Ownership,
		bank:           cfg.BankClient,
		fingerprints:   cfg.Fingerprints,
		metrics:        cfg.Metrics,
		faults:         cfg.Faults,
		tracer:         telemetry.Tracer("upi-poc-sim/txn"),
		paySyncTimeout: cfg.PaySyncTimeout,
		waitTimeout:    cfg.WaitTimeout,
		txnTTL:         cfg.TxnTTL,
		stuckAfter:     cfg.StuckAfter,
		backoffMin:     cfg.BackoffMin,
		backoffMax:     cfg.BackoffMax,
		notFoundSettle: cfg.NotFoundSettle,
		inlineConfirm:  !cfg.DisableInlineConfirm,
	}
}

// Mode returns the active write mode.
func (p *Processor) Mode() config.WriteMode {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	return p.mode
}

// SetMode changes the active write mode when no in-flight load is running.
func (p *Processor) SetMode(ctx context.Context, next config.WriteMode, banks []string) error {
	if !next.Valid() {
		return fmt.Errorf("invalid mode %q", next)
	}
	for _, b := range banks {
		ids, err := p.kdb.InflightIDs(ctx, b)
		if err != nil {
			return fmt.Errorf("check inflight for %s: %w", b, err)
		}
		if len(ids) > 0 {
			return fmt.Errorf("cannot switch mode while bank %s has %d in-flight transactions", b, len(ids))
		}
	}
	p.modeMu.Lock()
	p.mode = next
	p.modeMu.Unlock()
	return nil
}

// HandlePay validates, reserves, executes bank debit/credit (with async timeout boundary), and returns PayResponse.
func (p *Processor) HandlePay(ctx context.Context, req PayRequest, ingressDC string, forwardMs float64) PayResponse {
	start := time.Now()
	p.faults.WaitIfPaused()

	if ingressDC == "" {
		ingressDC = p.dcID
	}
	mode := p.Mode()

	if !validatePayReq(req) {
		resp := PayResponse{
			TxnID:     req.TxnID,
			Status:    APIStatusDeclined,
			Code:      CodeInvalidRequest,
			IngressDC: ingressDC,
			OwnerDC:   p.dcID,
		}
		p.recordTxnMetric(resp, mode, start)
		return resp
	}

	enforceEpoch := mode != config.ModeMultiWriter
	var epoch int64
	ownerDC := p.dcID

	if enforceEpoch {
		ep, owner, reason, ok := p.own.CheckOwner(req.RemitterBank)
		epoch = ep
		if owner != "" {
			ownerDC = owner
		}
		if !ok {
			if p.metrics != nil {
				p.metrics.FencedTotal.WithLabelValues(req.RemitterBank, reason).Inc()
			}
			code := CodeNotOwner
			if reason == "zk_suspended" {
				code = CodeFenced
			}
			resp := PayResponse{
				TxnID:     req.TxnID,
				Status:    APIStatusFailed,
				Code:      code,
				IngressDC: ingressDC,
				OwnerDC:   ownerDC,
				Epoch:     epoch,
				Timings:   Timings{ForwardMs: forwardMs, TotalMs: msSince(start)},
			}
			p.recordTxnMetric(resp, mode, start)
			return resp
		}
	} else {
		epoch, _ = p.own.EpochFor(req.RemitterBank)
	}

	// Run transaction pipeline in a detached context (preserving trace span) so PAY_SYNC_TIMEOUT_MS
	// returns PENDING to the client without aborting in-flight debit/credit/finalize work.
	spanCtx := trace.SpanContextFromContext(ctx)
	execCtx := trace.ContextWithSpanContext(context.Background(), spanCtx)

	doneCh := make(chan PayResponse, 1)
	go func() {
		doneCh <- p.executePipeline(execCtx, req, ingressDC, ownerDC, epoch, mode, enforceEpoch, forwardMs, start)
	}()

	timer := time.NewTimer(p.paySyncTimeout)
	defer timer.Stop()

	select {
	case resp := <-doneCh:
		return resp
	case <-timer.C:
		status, code := APIStatusPending, CodeInProgress
		if rec, err := p.kdb.GetTxn(context.Background(), req.TxnID); err == nil && rec != nil {
			status, code = MapStateToAPI(rec.State)
		}
		resp := PayResponse{
			TxnID:     req.TxnID,
			Status:    status,
			Code:      code,
			IngressDC: ingressDC,
			OwnerDC:   ownerDC,
			Epoch:     epoch,
			Timings:   Timings{ForwardMs: forwardMs, TotalMs: msSince(start)},
		}
		// Not counted in upi_txn_total / latency: the detached pipeline records the final outcome
		// exactly once. Only the sync-timeout itself is counted here.
		if p.metrics != nil && p.metrics.PaySyncTimeouts != nil {
			p.metrics.PaySyncTimeouts.WithLabelValues(ingressDC, ownerDC).Inc()
		}
		return resp
	}
}

func (p *Processor) executePipeline(
	ctx context.Context,
	req PayRequest,
	ingressDC, ownerDC string,
	epoch int64,
	mode config.WriteMode,
	enforceEpoch bool,
	forwardMs float64,
	start time.Time,
) PayResponse {
	attrs := telemetry.TxnAttributes(req.TxnID, req.RemitterBank, req.BeneficiaryBank, ownerDC, epoch, req.RunID)
	timings := Timings{ForwardMs: forwardMs}

	// 1. Reserve Net Debit atomically in KeyDB
	resStart := time.Now()
	ctxRes, spanRes := p.tracer.Start(ctx, "keydb.reserve", trace.WithAttributes(attrs...))
	resOut, err := p.kdb.Reserve(ctxRes, keydb.ReserveParams{
		TxnID:              req.TxnID,
		Remitter:           req.RemitterBank,
		Beneficiary:        req.BeneficiaryBank,
		BeneficiaryAccount: req.BeneficiaryAccount,
		AmountMinor:        req.AmountMinor,
		OwnerDC:            ownerDC,
		IngressDC:          ingressDC,
		Epoch:              epoch,
		EnforceEpoch:       enforceEpoch,
		TTLSec:             int64(p.txnTTL.Seconds()),
		NowMs:              time.Now().UnixMilli(),
	})
	spanRes.End()
	timings.ReserveMs = msSince(resStart)
	p.observeStage("reserve", timings.ReserveMs)
	p.recordScriptMetric("reserve", resOut.Code, err)

	if err != nil {
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeInternalError, timings, mode, start)
	}

	switch resOut.Code {
	case "FENCED":
		if p.metrics != nil {
			p.metrics.FencedTotal.WithLabelValues(req.RemitterBank, "epoch").Inc()
		}
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeFenced, timings, mode, start)
	case "LIMIT_EXCEEDED":
		resp := PayResponse{
			TxnID: req.TxnID, Status: APIStatusDeclined, Code: CodeLimitExceeded,
			IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
		}
		p.recordTxnMetric(resp, mode, start)
		return resp
	case "DUPLICATE":
		return p.handleDuplicate(ctx, req.TxnID, resOut.Detail, ingressDC, ownerDC, epoch, timings, mode, start)
	case "OK":
		if mode == config.ModeSingleWriterWait {
			p.waitReplica(ctx)
		}
		if p.fingerprints != nil && req.DeviceID != "" {
			p.fingerprints.UpsertAsync(req.DeviceID, p.dcID, req.TxnID, time.Now().UTC())
		}
	default:
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeInternalError, timings, mode, start)
	}

	p.faults.CheckCrash("keydb.reserve")

	// 2. Transition RESERVED -> DEBIT_SENT
	if resp, ok := p.mustTransition(ctx, req, ownerDC, ingressDC, epoch, mode, enforceEpoch,
		[]string{StateReserved}, StateDebitSent, false, false, timings, start); !ok {
		return resp
	}

	// 3. Call bank-sim debit
	debStart := time.Now()
	ctxDeb, spanDeb := p.tracer.Start(ctx, "bank.debit", trace.WithAttributes(attrs...))
	debRes, debErr := p.bank.Debit(ctxDeb, req.RemitterBank, req.TxnID, req.RemitterAccount, req.AmountMinor)
	spanDeb.End()
	timings.DebitMs = msSince(debStart)
	p.observeStage("debit", timings.DebitMs)

	p.faults.CheckCrash("bank.debit")

	if debErr != nil {
		// Uncertain: transition DEBIT_SENT -> DEBIT_UNCERTAIN and NEVER release limit without confirmation.
		uOut, uErr := p.kdb.Transition(ctx, keydb.TransitionParams{
			TxnID: req.TxnID, Remitter: req.RemitterBank, Beneficiary: req.BeneficiaryBank,
			OwnerDC: ownerDC, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom: []string{StateDebitSent}, NewState: StateDebitUncertain,
			NowMs: time.Now().UnixMilli(),
		})
		// Spec: the flow keeps going (status check with STATUS_CHECK_BACKOFF_MS) instead of idling until
		// the recovery sweep picks the transaction up after STUCK_AFTER_MS.
		applied, known := false, false
		if uErr == nil && uOut.Code == "OK" {
			applied, known = p.confirmBankOp(ctx, req.RemitterBank, req.TxnID, "debit", debStart)
		}
		if !known {
			resp := PayResponse{
				TxnID: req.TxnID, Status: APIStatusPending, Code: CodeDebitUncertain,
				IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
			}
			p.recordTxnMetric(resp, mode, start)
			return resp
		}
		debRes = bankclient.OpResult{Result: "DECLINED"}
		if applied {
			debRes = bankclient.OpResult{Result: "APPROVED"}
		}
	}

	if debRes.Result != "APPROVED" {
		// Explicit bank decline: release reserved Net Debit.
		relOut, relErr := p.kdb.Release(ctx, keydb.ReleaseParams{
			TxnID: req.TxnID, Remitter: req.RemitterBank, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom: []string{StateDebitSent, StateDebitUncertain}, NewState: StateDebitDeclined,
			NowMs: time.Now().UnixMilli(),
		})
		p.recordScriptMetric("release", relOut.Code, relErr)
		if relErr == nil && relOut.Code == "FENCED" {
			if p.metrics != nil {
				p.metrics.FencedTotal.WithLabelValues(req.RemitterBank, "epoch").Inc()
			}
			return p.failResponse(req, ingressDC, ownerDC, epoch, CodeFenced, timings, mode, start)
		}
		resp := PayResponse{
			TxnID: req.TxnID, Status: APIStatusDeclined, Code: CodeDebitDeclined,
			IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
		}
		p.recordTxnMetric(resp, mode, start)
		return resp
	}

	// 4. Transition DEBIT_SENT -> DEBITED -> CREDIT_SENT
	if resp, ok := p.mustTransition(ctx, req, ownerDC, ingressDC, epoch, mode, enforceEpoch,
		[]string{StateDebitSent, StateDebitUncertain}, StateDebited, false, true, timings, start); !ok {
		return resp
	}
	if resp, ok := p.mustTransition(ctx, req, ownerDC, ingressDC, epoch, mode, enforceEpoch,
		[]string{StateDebited}, StateCreditSent, false, true, timings, start); !ok {
		return resp
	}

	// 5. Call bank-sim credit
	credStart := time.Now()
	ctxCred, spanCred := p.tracer.Start(ctx, "bank.credit", trace.WithAttributes(attrs...))
	credRes, credErr := p.bank.Credit(ctxCred, req.BeneficiaryBank, req.TxnID, req.BeneficiaryAccount, req.AmountMinor)
	spanCred.End()
	timings.CreditMs = msSince(credStart)
	p.observeStage("credit", timings.CreditMs)

	p.faults.CheckCrash("bank.credit")

	if credErr != nil {
		// Uncertain: transition CREDIT_SENT -> CREDIT_UNCERTAIN and keep limit held.
		uOut, uErr := p.kdb.Transition(ctx, keydb.TransitionParams{
			TxnID: req.TxnID, Remitter: req.RemitterBank, Beneficiary: req.BeneficiaryBank,
			OwnerDC: ownerDC, Epoch: epoch, EnforceEpoch: enforceEpoch,
			AllowedFrom: []string{StateCreditSent}, NewState: StateCreditUncertain,
			NowMs: time.Now().UnixMilli(),
		})
		applied, known := false, false
		if uErr == nil && uOut.Code == "OK" {
			applied, known = p.confirmBankOp(ctx, req.BeneficiaryBank, req.TxnID, "credit", credStart)
		}
		if !known {
			resp := PayResponse{
				TxnID: req.TxnID, Status: APIStatusPending, Code: CodeCreditUncertain,
				IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
			}
			p.recordTxnMetric(resp, mode, start)
			return resp
		}
		// NOT_FOUND (credit never applied) continues as a declined credit: REVERSE_SENT, reverse debit.
		credRes = bankclient.OpResult{Result: "DECLINED"}
		if applied {
			credRes = bankclient.OpResult{Result: "APPROVED"}
		}
	}

	if credRes.Result == "APPROVED" {
		// 6. Finalize CREDIT_SENT -> SUCCESS (seq++, XADD outbox)
		finStart := time.Now()
		ctxFin, spanFin := p.tracer.Start(ctx, "keydb.finalize", trace.WithAttributes(attrs...))
		out, err := p.kdb.Transition(ctxFin, keydb.TransitionParams{
			TxnID:          req.TxnID,
			Remitter:       req.RemitterBank,
			Beneficiary:    req.BeneficiaryBank,
			OwnerDC:        ownerDC,
			Epoch:          epoch,
			EnforceEpoch:   enforceEpoch,
			AllowedFrom:    []string{StateCreditSent, StateCreditUncertain},
			NewState:       StateSuccess,
			NowMs:          time.Now().UnixMilli(),
			EmitOutbox:     true,
			CompletedAtISO: time.Now().UTC().Format(time.RFC3339Nano),
			RunID:          req.RunID,
			DirectCredit:   mode == config.ModeMultiWriter,
		})
		spanFin.End()
		timings.FinalizeMs = msSince(finStart)
		p.observeStage("finalize", timings.FinalizeMs)
		p.recordScriptMetric("transition", out.Code, err)

		if err != nil || out.Code != "OK" {
			if err == nil && out.Code == "FENCED" && p.metrics != nil {
				p.metrics.FencedTotal.WithLabelValues(req.RemitterBank, "epoch").Inc()
			}
			// Debit and credit are both confirmed at the banks; recovery (here or at the new owner)
			// moves CREDIT_SENT to SUCCESS. Never report FAILED for money that has moved.
			return p.pendingResponse(req, ingressDC, ownerDC, epoch, timings, mode, start)
		}
		if mode == config.ModeSingleWriterWait {
			p.waitReplica(ctx)
		}
		p.faults.CheckCrash("keydb.finalize")

		resp := PayResponse{
			TxnID: req.TxnID, Status: APIStatusSuccess, Code: CodeOK,
			IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
		}
		p.recordTxnMetric(resp, mode, start)
		return resp
	}

	// Credit declined: transition to REVERSE_SENT and reverse debit
	if resp, ok := p.mustTransition(ctx, req, ownerDC, ingressDC, epoch, mode, enforceEpoch,
		[]string{StateCreditSent, StateCreditUncertain}, StateReverseSent, false, true, timings, start); !ok {
		return resp
	}

	ctxRev, spanRev := p.tracer.Start(ctx, "bank.reverse", trace.WithAttributes(attrs...))
	revRes, revErr := p.bank.Reverse(ctxRev, req.RemitterBank, req.TxnID)
	spanRev.End()
	if revErr != nil || revRes.Result != "APPROVED" {
		// Recovery worker retries REVERSE_SENT with backoff; limit stays held until confirmed.
		resp := PayResponse{
			TxnID: req.TxnID, Status: APIStatusPending, Code: CodeInProgress,
			IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
		}
		p.recordTxnMetric(resp, mode, start)
		return resp
	}

	relOut, relErr := p.kdb.Release(ctx, keydb.ReleaseParams{
		TxnID: req.TxnID, Remitter: req.RemitterBank, Epoch: epoch, EnforceEpoch: enforceEpoch,
		AllowedFrom: []string{StateReverseSent}, NewState: StateReversed, NowMs: time.Now().UnixMilli(),
	})
	p.recordScriptMetric("release", relOut.Code, relErr)
	if relErr != nil {
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeInternalError, timings, mode, start)
	}
	if relOut.Code == "FENCED" {
		if p.metrics != nil {
			p.metrics.FencedTotal.WithLabelValues(req.RemitterBank, "epoch").Inc()
		}
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeFenced, timings, mode, start)
	}
	return p.failResponse(req, ingressDC, ownerDC, epoch, CodeCreditFailedReversed, timings, mode, start)
}

// confirmBankOp polls bank-sim status after a debit/credit call timed out or failed (Spec:
// STATUS_CHECK_BACKOFF_MS, 500 ms doubling up to 10 s). APPLIED is final at once. NOT_FOUND is final only
// once notFoundSettle has passed since the call was sent (callStart): before that the request may still
// be on its way to the bank. It stops at 3/4 of STUCK_AFTER_MS after the UNCERTAIN transition, before the
// recovery sweep may pick the transaction up, and returns known=false; recovery then finishes the job.
// Both paths move the state only through compare-and-set transitions, so an overlap is harmless.
func (p *Processor) confirmBankOp(ctx context.Context, bank, txnID, op string, callStart time.Time) (applied, known bool) {
	if !p.inlineConfirm {
		return false, false
	}
	deadline := time.Now().Add(p.stuckAfter * 3 / 4)
	settleAt := callStart.Add(p.notFoundSettle)
	wait := p.backoffMin
	for {
		if time.Now().Add(wait).After(deadline) {
			return false, false
		}
		select {
		case <-ctx.Done():
			return false, false
		case <-time.After(wait):
		}
		st, err := p.bank.Status(ctx, bank, txnID, op)
		if err == nil {
			switch st.Status {
			case "APPLIED":
				return true, true
			case "NOT_FOUND":
				if !time.Now().Before(settleAt) {
					return false, true
				}
			}
		}
		wait = min(wait*2, p.backoffMax)
		if err == nil && st.Status == "NOT_FOUND" {
			// Next look no earlier than the settle point: NOT_FOUND cannot be trusted before it.
			wait = max(wait, time.Until(settleAt))
		}
	}
}

func (p *Processor) mustTransition(
	ctx context.Context,
	req PayRequest,
	ownerDC, ingressDC string,
	epoch int64,
	mode config.WriteMode,
	enforceEpoch bool,
	from []string,
	to string,
	emitOutbox bool,
	moneyMoved bool,
	timings Timings,
	start time.Time,
) (PayResponse, bool) {
	out, err := p.kdb.Transition(ctx, keydb.TransitionParams{
		TxnID: req.TxnID, Remitter: req.RemitterBank, Beneficiary: req.BeneficiaryBank,
		OwnerDC: ownerDC, Epoch: epoch, EnforceEpoch: enforceEpoch,
		AllowedFrom: from, NewState: to, NowMs: time.Now().UnixMilli(), EmitOutbox: emitOutbox,
	})
	p.recordScriptMetric("transition", out.Code, err)
	if err == nil && out.Code == "OK" {
		return PayResponse{}, true
	}
	if err == nil && out.Code == "FENCED" && p.metrics != nil {
		p.metrics.FencedTotal.WithLabelValues(req.RemitterBank, "epoch").Inc()
	}
	if moneyMoved {
		// The bank already approved a debit (and maybe a credit): the transaction is not failed, it is
		// unfinished. Recovery (here or at the new owner after takeover) completes it, so tell the
		// client PENDING instead of FAILED to avoid a retry that pays twice.
		return p.pendingResponse(req, ingressDC, ownerDC, epoch, timings, mode, start), false
	}
	if err != nil {
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeInternalError, timings, mode, start), false
	}
	if out.Code == "FENCED" {
		return p.failResponse(req, ingressDC, ownerDC, epoch, CodeFenced, timings, mode, start), false
	}
	return p.failResponse(req, ingressDC, ownerDC, epoch, CodeInternalError, timings, mode, start), false
}

// pendingResponse answers PENDING/IN_PROGRESS for a transaction whose money movement is confirmed at
// the bank but whose KeyDB state could not be advanced; recovery finishes it.
func (p *Processor) pendingResponse(
	req PayRequest,
	ingressDC, ownerDC string,
	epoch int64,
	timings Timings,
	mode config.WriteMode,
	start time.Time,
) PayResponse {
	resp := PayResponse{
		TxnID: req.TxnID, Status: APIStatusPending, Code: CodeInProgress,
		IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
	}
	p.recordTxnMetric(resp, mode, start)
	return resp
}

func (p *Processor) handleDuplicate(
	ctx context.Context,
	txnID, detailState, ingressDC, ownerDC string,
	epoch int64,
	timings Timings,
	mode config.WriteMode,
	start time.Time,
) PayResponse {
	state := detailState
	if rec, err := p.kdb.GetTxn(ctx, txnID); err == nil && rec != nil {
		state = rec.State
		if rec.OwnerDC != "" {
			ownerDC = rec.OwnerDC
		}
		if rec.Epoch > 0 {
			epoch = rec.Epoch
		}
	}
	status, code := MapStateToAPI(state)
	resp := PayResponse{
		TxnID: txnID, Status: status, Code: code,
		IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
	}
	p.recordTxnMetric(resp, mode, start)
	return resp
}

// GetTxn reads the current transaction status from KeyDB for GET /v1/txn/{txnId}.
func (p *Processor) GetTxn(ctx context.Context, txnID string) (*PayResponse, error) {
	rec, err := p.kdb.GetTxn(ctx, txnID)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, nil
	}
	status, code := MapStateToAPI(rec.State)
	return &PayResponse{
		TxnID:     rec.TxnID,
		Status:    status,
		Code:      code,
		IngressDC: rec.IngressDC,
		OwnerDC:   rec.OwnerDC,
		Epoch:     rec.Epoch,
	}, nil
}

func (p *Processor) waitReplica(ctx context.Context) {
	wStart := time.Now()
	acks, err := p.kdb.Wait(ctx, 1, p.waitTimeout)
	p.observeStage("wait", msSince(wStart))
	if err == nil && p.metrics != nil {
		p.metrics.WaitAcks.Observe(float64(acks))
	}
}

func (p *Processor) failResponse(
	req PayRequest,
	ingressDC, ownerDC string,
	epoch int64,
	code string,
	timings Timings,
	mode config.WriteMode,
	start time.Time,
) PayResponse {
	resp := PayResponse{
		TxnID: req.TxnID, Status: APIStatusFailed, Code: code,
		IngressDC: ingressDC, OwnerDC: ownerDC, Epoch: epoch, Timings: finalizeTimings(timings, start),
	}
	p.recordTxnMetric(resp, mode, start)
	return resp
}

func (p *Processor) recordTxnMetric(resp PayResponse, mode config.WriteMode, start time.Time) {
	if p.metrics == nil {
		return
	}
	p.metrics.TxnTotal.WithLabelValues(resp.IngressDC, resp.OwnerDC, resp.Status, resp.Code, string(mode)).Inc()
	p.metrics.TxnLatency.WithLabelValues(resp.IngressDC, resp.OwnerDC, resp.Status).Observe(time.Since(start).Seconds())
}

func (p *Processor) observeStage(stage string, ms float64) {
	if p.metrics == nil {
		return
	}
	p.metrics.StageLatency.WithLabelValues(stage).Observe(ms / 1000.0)
}

func (p *Processor) recordScriptMetric(script, result string, err error) {
	if p.metrics == nil {
		return
	}
	if err != nil {
		result = "ERROR"
	}
	p.metrics.KeyDBScriptTotal.WithLabelValues(script, result).Inc()
}

func validatePayReq(req PayRequest) bool {
	return req.TxnID != "" &&
		req.RemitterBank != "" &&
		req.RemitterAccount != "" &&
		req.BeneficiaryBank != "" &&
		req.BeneficiaryAccount != "" &&
		req.AmountMinor > 0
}

func finalizeTimings(t Timings, start time.Time) Timings {
	t.TotalMs = msSince(start)
	return t
}

func msSince(t time.Time) float64 {
	return float64(time.Since(t).Microseconds()) / 1000.0
}

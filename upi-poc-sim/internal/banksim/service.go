package banksim

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

var validBankRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

// BehaviorConfig defines per-bank simulated latency and fault rates.
type BehaviorConfig struct {
	LatencyP50Ms   float64 `json:"latencyP50Ms"`
	LatencyP99Ms   float64 `json:"latencyP99Ms"`
	DeclineRate    float64 `json:"declineRate"`
	TimeoutRate    float64 `json:"timeoutRate"`
	ErrorRate      float64 `json:"errorRate"`
	TimeoutSleepMs int     `json:"timeoutSleepMs,omitempty"`
}

// DefaultBehavior matches the spec defaults (30/120 ms, 2% decline, 0.5% timeout, 0.2% error).
func DefaultBehavior() BehaviorConfig {
	return BehaviorConfig{
		LatencyP50Ms:   30,
		LatencyP99Ms:   120,
		DeclineRate:    0.02,
		TimeoutRate:    0.005,
		ErrorRate:      0.002,
		TimeoutSleepMs: 4500,
	}
}

// LedgerSummary reports totals persisted in PostgreSQL for verifier reconciliation.
type LedgerSummary struct {
	Bank              string `json:"bank"`
	DebitTotalMinor   int64  `json:"debitTotalMinor"`
	CreditTotalMinor  int64  `json:"creditTotalMinor"`
	ReverseTotalMinor int64  `json:"reverseTotalMinor"`
	DebitCount        int64  `json:"debitCount"`
	CreditCount       int64  `json:"creditCount"`
	ReverseCount      int64  `json:"reverseCount"`
}

// Service implements bank-sim HTTP endpoints and PostgreSQL ledger persistence.
type Service struct {
	pool      *pgxpool.Pool
	mu        sync.RWMutex
	behaviors map[string]BehaviorConfig
	tables    map[string]string
}

// NewService connects to PostgreSQL, ensures per-bank ledger tables, and returns Service.
func NewService(ctx context.Context, pgDSN string, banks []string) (*Service, error) {
	pool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s := &Service{
		pool:      pool,
		behaviors: make(map[string]BehaviorConfig, len(banks)),
		tables:    make(map[string]string, len(banks)),
	}
	for _, b := range banks {
		if err := s.ensureBankTable(ctx, b); err != nil {
			pool.Close()
			return nil, err
		}
		s.behaviors[b] = DefaultBehavior()
	}
	return s, nil
}

// Close closes the PostgreSQL pool.
func (s *Service) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// TableName returns the validated per-bank ledger table name.
func TableName(bank string) (string, error) {
	if !validBankRe.MatchString(bank) {
		return "", fmt.Errorf("invalid bank identifier %q", bank)
	}
	return "ledger_" + strings.ToLower(strings.ReplaceAll(bank, "-", "_")), nil
}

func (s *Service) ensureBankTable(ctx context.Context, bank string) error {
	tbl, err := TableName(bank)
	if err != nil {
		return err
	}
	ddl := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		txn_id TEXT NOT NULL,
		op TEXT NOT NULL,
		account TEXT NOT NULL DEFAULT '',
		amount_minor BIGINT NOT NULL,
		result TEXT NOT NULL,
		bank_ref TEXT NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		PRIMARY KEY (txn_id, op)
	)`, tbl)
	if _, err := s.pool.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("create table %s: %w", tbl, err)
	}
	s.mu.Lock()
	s.tables[bank] = tbl
	if _, exists := s.behaviors[bank]; !exists {
		s.behaviors[bank] = DefaultBehavior()
	}
	s.mu.Unlock()
	return nil
}

func (s *Service) getBehavior(bank string) BehaviorConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.behaviors[bank]
	if !ok {
		return DefaultBehavior()
	}
	return b
}

// Router returns the configured HTTP handler with OpenTelemetry instrumentation.
func (s *Service) Router() http.Handler {
	r := chi.NewRouter()
	r.Post("/bank/{bank}/debit", s.handleDebitOrCredit("debit"))
	r.Post("/bank/{bank}/credit", s.handleDebitOrCredit("credit"))
	r.Post("/bank/{bank}/reverse", s.handleReverse)
	r.Get("/bank/{bank}/status/{txnId}", s.handleStatus)
	r.Put("/admin/behavior/{bank}", s.handlePutBehavior)
	r.Get("/admin/ledger/{bank}/summary", s.handleLedgerSummary)
	r.Get("/actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	r.Handle("/actuator/prometheus", promhttp.Handler())
	return otelhttp.NewHandler(r, "bank-sim")
}

type opReq struct {
	TxnID       string `json:"txnId"`
	Account     string `json:"account"`
	AmountMinor int64  `json:"amountMinor"`
}

func (s *Service) handleDebitOrCredit(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		bank := chi.URLParam(r, "bank")
		tbl, err := s.resolveTable(r.Context(), bank)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}

		var req opReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TxnID == "" || req.AmountMinor <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
			return
		}

		// Idempotency lookup first
		if existing, ref, found, err := s.lookupOp(r.Context(), tbl, req.TxnID, op); err == nil && found {
			writeJSON(w, http.StatusOK, map[string]string{"result": existing, "bankRef": ref})
			return
		}

		beh := s.getBehavior(bank)
		outcome := sampleOutcome(beh)
		if outcome == "ERROR" {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "simulated bank internal error"})
			return
		}

		result := "APPROVED"
		if outcome == "DECLINED" {
			result = "DECLINED"
		}
		bankRef := newBankRef(bank, op)

		storedResult, storedRef, err := s.applyIdempotent(r.Context(), tbl, req.TxnID, op, req.Account, req.AmountMinor, result, bankRef)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}

		if outcome == "TIMEOUT" {
			sleepMs := beh.TimeoutSleepMs
			if sleepMs <= 0 {
				sleepMs = 4500
			}
			time.Sleep(time.Duration(sleepMs) * time.Millisecond)
		} else {
			time.Sleep(SampleLogNormal(beh.LatencyP50Ms, beh.LatencyP99Ms))
		}

		writeJSON(w, http.StatusOK, map[string]string{"result": storedResult, "bankRef": storedRef})
	}
}

func (s *Service) handleReverse(w http.ResponseWriter, r *http.Request) {
	bank := chi.URLParam(r, "bank")
	tbl, err := s.resolveTable(r.Context(), bank)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	var req struct {
		TxnID string `json:"txnId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TxnID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}

	if existing, ref, found, err := s.lookupOp(r.Context(), tbl, req.TxnID, "reverse"); err == nil && found {
		writeJSON(w, http.StatusOK, map[string]string{"result": existing, "bankRef": ref})
		return
	}

	tx, err := s.pool.Begin(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	defer tx.Rollback(r.Context())

	var account string
	var amt int64
	var debitRes string
	err = tx.QueryRow(r.Context(),
		fmt.Sprintf(`SELECT account, amount_minor, result FROM %s WHERE txn_id=$1 AND op='debit'`, tbl),
		req.TxnID,
	).Scan(&account, &amt, &debitRes)
	if errors.Is(err, pgx.ErrNoRows) || debitRes != "APPROVED" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no approved debit found to reverse"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	ref := newBankRef(bank, "reverse")
	_, err = tx.Exec(r.Context(),
		fmt.Sprintf(`INSERT INTO %s (txn_id, op, account, amount_minor, result, bank_ref) VALUES ($1,'reverse',$2,$3,'APPROVED',$4) ON CONFLICT (txn_id, op) DO NOTHING`, tbl),
		req.TxnID, account, amt, ref,
	)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	var finalRes, finalRef string
	if err := tx.QueryRow(r.Context(),
		fmt.Sprintf(`SELECT result, bank_ref FROM %s WHERE txn_id=$1 AND op='reverse'`, tbl),
		req.TxnID,
	).Scan(&finalRes, &finalRef); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	beh := s.getBehavior(bank)
	time.Sleep(SampleLogNormal(beh.LatencyP50Ms, beh.LatencyP99Ms))
	writeJSON(w, http.StatusOK, map[string]string{"result": finalRes, "bankRef": finalRef})
}

func (s *Service) handleStatus(w http.ResponseWriter, r *http.Request) {
	bank := chi.URLParam(r, "bank")
	txnID := chi.URLParam(r, "txnId")
	op := r.URL.Query().Get("op")
	if op != "debit" && op != "credit" && op != "reverse" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "op must be debit, credit, or reverse"})
		return
	}
	tbl, err := s.resolveTable(r.Context(), bank)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	res, _, found, err := s.lookupOp(r.Context(), tbl, txnID, op)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if found && res == "APPROVED" {
		writeJSON(w, http.StatusOK, map[string]string{"status": "APPLIED"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "NOT_FOUND"})
}

func (s *Service) handlePutBehavior(w http.ResponseWriter, r *http.Request) {
	bank := chi.URLParam(r, "bank")
	if _, err := TableName(bank); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var cfg BehaviorConfig
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if cfg.LatencyP50Ms <= 0 {
		cfg.LatencyP50Ms = 30
	}
	if cfg.LatencyP99Ms < cfg.LatencyP50Ms {
		cfg.LatencyP99Ms = cfg.LatencyP50Ms
	}
	if cfg.TimeoutSleepMs <= 0 {
		cfg.TimeoutSleepMs = 4500
	}
	s.mu.Lock()
	s.behaviors[bank] = cfg
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, cfg)
}

func (s *Service) handleLedgerSummary(w http.ResponseWriter, r *http.Request) {
	bank := chi.URLParam(r, "bank")
	tbl, err := s.resolveTable(r.Context(), bank)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	query := fmt.Sprintf(`SELECT
		COALESCE(SUM(CASE WHEN op='debit'   AND result='APPROVED' THEN amount_minor ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN op='credit'  AND result='APPROVED' THEN amount_minor ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN op='reverse' AND result='APPROVED' THEN amount_minor ELSE 0 END), 0),
		COUNT(*) FILTER (WHERE op='debit'   AND result='APPROVED'),
		COUNT(*) FILTER (WHERE op='credit'  AND result='APPROVED'),
		COUNT(*) FILTER (WHERE op='reverse' AND result='APPROVED')
		FROM %s`, tbl)
	var sum LedgerSummary
	sum.Bank = bank
	if err := s.pool.QueryRow(r.Context(), query).Scan(
		&sum.DebitTotalMinor,
		&sum.CreditTotalMinor,
		&sum.ReverseTotalMinor,
		&sum.DebitCount,
		&sum.CreditCount,
		&sum.ReverseCount,
	); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

func (s *Service) resolveTable(ctx context.Context, bank string) (string, error) {
	s.mu.RLock()
	tbl, ok := s.tables[bank]
	s.mu.RUnlock()
	if ok {
		return tbl, nil
	}
	if err := s.ensureBankTable(ctx, bank); err != nil {
		return "", err
	}
	s.mu.RLock()
	tbl = s.tables[bank]
	s.mu.RUnlock()
	return tbl, nil
}

func (s *Service) lookupOp(ctx context.Context, tbl, txnID, op string) (string, string, bool, error) {
	var res, ref string
	err := s.pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT result, bank_ref FROM %s WHERE txn_id=$1 AND op=$2`, tbl),
		txnID, op,
	).Scan(&res, &ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return res, ref, true, nil
}

func (s *Service) applyIdempotent(ctx context.Context, tbl, txnID, op, account string, amt int64, result, bankRef string) (string, string, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", "", err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx,
		fmt.Sprintf(`INSERT INTO %s (txn_id, op, account, amount_minor, result, bank_ref) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (txn_id, op) DO NOTHING`, tbl),
		txnID, op, account, amt, result, bankRef,
	)
	if err != nil {
		return "", "", err
	}
	var finalRes, finalRef string
	if err := tx.QueryRow(ctx,
		fmt.Sprintf(`SELECT result, bank_ref FROM %s WHERE txn_id=$1 AND op=$2`, tbl),
		txnID, op,
	).Scan(&finalRes, &finalRef); err != nil {
		return "", "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", "", err
	}
	return finalRes, finalRef, nil
}

func sampleOutcome(b BehaviorConfig) string {
	u := rand.Float64()
	if u < b.ErrorRate {
		return "ERROR"
	}
	if u < b.ErrorRate+b.DeclineRate {
		return "DECLINED"
	}
	if u < b.ErrorRate+b.DeclineRate+b.TimeoutRate {
		return "TIMEOUT"
	}
	return "APPROVED"
}

// SampleLogNormal draws a duration matching the requested p50 and p99 latencies in milliseconds.
func SampleLogNormal(p50Ms, p99Ms float64) time.Duration {
	if p50Ms <= 0 {
		return 0
	}
	mu := math.Log(p50Ms)
	sigma := 0.0
	if p99Ms > p50Ms {
		// z_0.99 ≈ 2.326347874
		sigma = (math.Log(p99Ms) - mu) / 2.326347874
	}
	ms := math.Exp(mu + sigma*rand.NormFloat64())
	if ms < 0 {
		ms = 0
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func newBankRef(bank, op string) string {
	var b [6]byte
	_, _ = cryptorand.Read(b[:])
	return fmt.Sprintf("%s-%s-%s", bank, strings.ToUpper(op[:1]), hex.EncodeToString(b[:]))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

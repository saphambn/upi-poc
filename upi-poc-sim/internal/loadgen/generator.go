package loadgen

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/txn"
)

// Metrics holds Prometheus metrics exported by loadgen-agent.
type Metrics struct {
	RequestsTotal *prometheus.CounterVec
	LatencySec    *prometheus.HistogramVec
	DroppedTotal  *prometheus.CounterVec
}

// NewMetrics registers loadgen metrics against reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loadgen_requests_total",
			Help: "Total HTTP requests completed by loadgen-agent.",
		}, []string{"ingress_dc", "owner_dc", "status", "code"}),
		LatencySec: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "loadgen_latency_seconds",
			Help:    "Client-observed end-to-end latency.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0},
		}, []string{"ingress_dc", "owner_dc", "status"}),
		DroppedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loadgen_dropped_total",
			Help: "Requests skipped by open-loop pacer due to limits.",
		}, []string{"reason"}),
	}
	reg.MustRegister(m.RequestsTotal, m.LatencySec, m.DroppedTotal)
	return m
}

// TxnLogEntry represents one compressed per-transaction record for I6 verification.
type TxnLogEntry struct {
	TxnID       string  `json:"txnId"`
	SentAtMs    int64   `json:"sentAtMs"`
	Status      string  `json:"status"`
	Code        string  `json:"code"`
	LatencyMs   float64 `json:"latencyMs"`
	IngressDC   string  `json:"ingressDc"`
	OwnerDC     string  `json:"ownerDc"`
	IsDuplicate bool    `json:"isDuplicate"`
}

// BucketSummary captures HdrHistogram quantiles for a (ingressDc, ownerDc, status, code) tuple.
type BucketSummary struct {
	IngressDC string  `json:"ingressDc"`
	OwnerDC   string  `json:"ownerDc"`
	Status    string  `json:"status"`
	Code      string  `json:"code"`
	Count     int64   `json:"count"`
	P50Ms     float64 `json:"p50Ms"`
	P95Ms     float64 `json:"p95Ms"`
	P99Ms     float64 `json:"p99Ms"`
	P999Ms    float64 `json:"p999Ms"`
	MaxMs     float64 `json:"maxMs"`
}

// RunSummary is emitted as JSON at the end of a load test run.
type RunSummary struct {
	RunID         string          `json:"runId"`
	Scenario      string          `json:"scenario"`
	AgentID       string          `json:"agentId"`
	StartedAt     string          `json:"startedAt"`
	EndedAt       string          `json:"endedAt"`
	TotalSent     int64           `json:"totalSent"`
	TotalDropped  int64           `json:"totalDropped"`
	DuplicateSent int64           `json:"duplicateSent"`
	LogFile       string          `json:"logFile"`
	SummaryFile   string          `json:"summaryFile"`
	Buckets       []BucketSummary `json:"buckets"`
}

// Runner executes open-loop load scenarios against target HAProxy/Envoy endpoints.
type Runner struct {
	dcID      string
	agentID   string
	targetURL string
	outputDir string
	homeMap   *config.HomeDCMap
	metrics   *Metrics
	http      *http.Client
}

// NewRunner constructs a loadgen Runner.
func NewRunner(dcID, agentID, targetURL, outputDir string, homeMap *config.HomeDCMap, metrics *Metrics) *Runner {
	return &Runner{
		dcID:      dcID,
		agentID:   agentID,
		targetURL: targetURL,
		outputDir: outputDir,
		homeMap:   homeMap,
		metrics:   metrics,
		http: &http.Client{
			Transport: otelhttp.NewTransport(&http.Transport{
				MaxIdleConns:        4096,
				MaxIdleConnsPerHost: 4096,
				IdleConnTimeout:     90 * time.Second,
			}),
		},
	}
}

type bucketKey struct {
	ingressDC string
	ownerDC   string
	status    string
	code      string
}

type recorder struct {
	mu      sync.Mutex
	histos  map[bucketKey]*hdrhistogram.Histogram
	bw      *bufio.Writer
	gz      *gzip.Writer
	file    *os.File
	logPath string
}

func newRecorder(outputDir, runID, agentID string) (*recorder, error) {
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return nil, err
	}
	logPath := filepath.Join(outputDir, fmt.Sprintf("%s-%s.ndjson.gz", runID, agentID))
	f, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	gz := gzip.NewWriter(f)
	bw := bufio.NewWriterSize(gz, 64*1024)
	return &recorder{
		histos:  make(map[bucketKey]*hdrhistogram.Histogram),
		bw:      bw,
		gz:      gz,
		file:    f,
		logPath: logPath,
	}, nil
}

func (rec *recorder) record(entry TxnLogEntry) {
	rec.mu.Lock()
	defer rec.mu.Unlock()

	k := bucketKey{
		ingressDC: entry.IngressDC,
		ownerDC:   entry.OwnerDC,
		status:    entry.Status,
		code:      entry.Code,
	}
	h, ok := rec.histos[k]
	if !ok {
		h = hdrhistogram.New(1, 60_000_000, 3) // 1us .. 60s
		rec.histos[k] = h
	}
	us := int64(entry.LatencyMs * 1000.0)
	if us < 1 {
		us = 1
	}
	_ = h.RecordValue(us)

	if b, err := json.Marshal(entry); err == nil {
		_, _ = rec.bw.Write(b)
		_ = rec.bw.WriteByte('\n')
	}
}

func (rec *recorder) closeAndSummarize() ([]BucketSummary, error) {
	rec.mu.Lock()
	defer rec.mu.Unlock()

	_ = rec.bw.Flush()
	_ = rec.gz.Close()
	err := rec.file.Close()

	summaries := make([]BucketSummary, 0, len(rec.histos))
	for k, h := range rec.histos {
		summaries = append(summaries, BucketSummary{
			IngressDC: k.ingressDC,
			OwnerDC:   k.ownerDC,
			Status:    k.status,
			Code:      k.code,
			Count:     h.TotalCount(),
			P50Ms:     float64(h.ValueAtQuantile(50)) / 1000.0,
			P95Ms:     float64(h.ValueAtQuantile(95)) / 1000.0,
			P99Ms:     float64(h.ValueAtQuantile(99)) / 1000.0,
			P999Ms:    float64(h.ValueAtQuantile(99.9)) / 1000.0,
			MaxMs:     float64(h.Max()) / 1000.0,
		})
	}
	sort.Slice(summaries, func(i, j int) bool {
		if summaries[i].Status != summaries[j].Status {
			return summaries[i].Status < summaries[j].Status
		}
		return summaries[i].Code < summaries[j].Code
	})
	return summaries, err
}

// Run executes an open-loop load test according to sc until durationSeconds elapses or ctx is canceled.
func (r *Runner) Run(ctx context.Context, sc *config.ScenarioConfig) (*RunSummary, error) {
	if sc.TPSPerAgent <= 0 {
		return nil, fmt.Errorf("tpsPerAgent must be > 0")
	}
	if sc.DurationSeconds <= 0 {
		return nil, fmt.Errorf("durationSeconds must be > 0")
	}

	picker, err := newBankPicker(r.homeMap, sc.Banks, sc.CrossHomeRatio)
	if err != nil {
		return nil, fmt.Errorf("bank selection: %w", err)
	}

	rec, err := newRecorder(r.outputDir, sc.RunID, r.agentID)
	if err != nil {
		return nil, fmt.Errorf("create recorder: %w", err)
	}

	sem := make(chan struct{}, sc.MaxInFlight)
	var wg sync.WaitGroup

	var seq atomic.Int64
	var totalSent atomic.Int64
	var totalDropped atomic.Int64
	var dupSent atomic.Int64

	startedAt := time.Now().UTC()
	runEnd := startedAt.Add(time.Duration(sc.DurationSeconds) * time.Second)
	runTag := fmt.Sprintf("%d", startedAt.Unix())

	// Open-loop token pacing: 1ms tick accumulates fractional tokens for current ramp TPS.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()

	lastTick := time.Now()
	acc := 0.0

	for time.Now().Before(runEnd) {
		select {
		case <-ctx.Done():
			goto WAIT_INFLIGHT
		case now := <-tick.C:
			dt := now.Sub(lastTick).Seconds()
			lastTick = now
			elapsed := now.Sub(startedAt).Seconds()
			tps := targetTPSAt(elapsed, sc.TPSPerAgent, sc.RampSeconds)
			acc += tps * dt
			for acc >= 1.0 {
				acc -= 1.0
				n := seq.Add(1)
				req := r.buildRequest(sc, picker, runTag, n)

				select {
				case sem <- struct{}{}:
					totalSent.Add(1)
					wg.Add(1)
					go func(pay txn.PayRequest, isDup bool) {
						defer wg.Done()
						defer func() { <-sem }()
						r.sendOne(ctx, sc, pay, isDup, rec)
					}(req, false)

					if sc.DuplicateRetryRatio > 0 && rand.Float64() < sc.DuplicateRetryRatio {
						delay := time.Duration(sc.DuplicateDelayMs) * time.Millisecond
						wg.Add(1)
						go func(pay txn.PayRequest) {
							defer wg.Done()
							t := time.NewTimer(delay)
							defer t.Stop()
							select {
							case <-ctx.Done():
								return
							case <-t.C:
							}
							select {
							case sem <- struct{}{}:
								dupSent.Add(1)
								defer func() { <-sem }()
								r.sendOne(ctx, sc, pay, true, rec)
							default:
								totalDropped.Add(1)
								if r.metrics != nil {
									r.metrics.DroppedTotal.WithLabelValues("max_in_flight").Inc()
								}
							}
						}(req)
					}
				default:
					totalDropped.Add(1)
					if r.metrics != nil {
						r.metrics.DroppedTotal.WithLabelValues("max_in_flight").Inc()
					}
				}
			}
		}
	}

WAIT_INFLIGHT:
	wg.Wait()
	endedAt := time.Now().UTC()

	buckets, closeErr := rec.closeAndSummarize()
	if closeErr != nil {
		return nil, closeErr
	}

	summaryPath := filepath.Join(r.outputDir, fmt.Sprintf("%s-%s-summary.json", sc.RunID, r.agentID))
	summary := &RunSummary{
		RunID:         sc.RunID,
		Scenario:      sc.Scenario,
		AgentID:       r.agentID,
		StartedAt:     startedAt.Format(time.RFC3339),
		EndedAt:       endedAt.Format(time.RFC3339),
		TotalSent:     totalSent.Load(),
		TotalDropped:  totalDropped.Load(),
		DuplicateSent: dupSent.Load(),
		LogFile:       rec.logPath,
		SummaryFile:   summaryPath,
		Buckets:       buckets,
	}
	raw, _ := json.MarshalIndent(summary, "", "  ")
	if err := os.WriteFile(summaryPath, raw, 0o644); err != nil {
		return nil, err
	}
	return summary, nil
}

func (r *Runner) sendOne(ctx context.Context, sc *config.ScenarioConfig, req txn.PayRequest, isDup bool, rec *recorder) {
	body, _ := json.Marshal(req)
	reqCtx, cancel := context.WithTimeout(ctx, time.Duration(sc.RequestTimeoutMs)*time.Millisecond)
	defer cancel()

	sentAt := time.Now()
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, r.targetURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-remitter-bank", req.RemitterBank)
	httpReq.Header.Set("x-ingress-dc", r.dcID)
	if sc.Mode == config.ModeMultiWriter {
		httpReq.Header.Set("x-routing-mode", string(config.ModeMultiWriter))
	} else if sc.RoutingHeader != "" {
		httpReq.Header.Set("x-routing-mode", sc.RoutingHeader)
	}
	for k, v := range sc.ExtraHeaders {
		httpReq.Header.Set(k, v)
	}

	resp, err := r.http.Do(httpReq)
	latMs := float64(time.Since(sentAt).Microseconds()) / 1000.0

	status := "TRANSPORT_ERROR"
	code := "NETWORK_ERROR"
	ingressDC := r.dcID
	ownerDC := ""

	if err == nil {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		var payResp txn.PayResponse
		if uErr := json.Unmarshal(raw, &payResp); uErr == nil && payResp.Status != "" {
			status = payResp.Status
			code = payResp.Code
			if payResp.IngressDC != "" {
				ingressDC = payResp.IngressDC
			}
			ownerDC = payResp.OwnerDC
		} else {
			status = fmt.Sprintf("HTTP_%d", resp.StatusCode)
			code = status
		}
	}

	if r.metrics != nil {
		r.metrics.RequestsTotal.WithLabelValues(ingressDC, ownerDC, status, code).Inc()
		r.metrics.LatencySec.WithLabelValues(ingressDC, ownerDC, status).Observe(latMs / 1000.0)
	}

	rec.record(TxnLogEntry{
		TxnID:       req.TxnID,
		SentAtMs:    sentAt.UnixMilli(),
		Status:      status,
		Code:        code,
		LatencyMs:   latMs,
		IngressDC:   ingressDC,
		OwnerDC:     ownerDC,
		IsDuplicate: isDup,
	})
}

func (r *Runner) buildRequest(sc *config.ScenarioConfig, picker *bankPicker, runTag string, seq int64) txn.PayRequest {
	rem, ben := picker.PickPair()
	amt := sc.AmountMinor.Min
	if sc.AmountMinor.Max > sc.AmountMinor.Min {
		amt += rand.Int64N(sc.AmountMinor.Max - sc.AmountMinor.Min + 1)
	}
	txnID := fmt.Sprintf("%s-%s-%s-%09d", sc.PSPID, r.agentID, runTag, seq)
	return txn.PayRequest{
		TxnID:              txnID,
		PSPID:              sc.PSPID,
		RemitterBank:       rem,
		RemitterAccount:    fmt.Sprintf("ACC-%s-%06d", rem, rand.IntN(10000)+1),
		BeneficiaryBank:    ben,
		BeneficiaryAccount: fmt.Sprintf("ACC-%s-%06d", ben, rand.IntN(10000)+1),
		AmountMinor:        amt,
		Currency:           "VND",
		DeviceID:           fmt.Sprintf("DEV-%06d", rand.IntN(5000)+1),
		CreatedAt:          time.Now().UTC().Format(time.RFC3339Nano),
		RunID:              sc.RunID,
	}
}

func targetTPSAt(elapsedSec, maxTPS float64, rampSec int) float64 {
	if rampSec <= 0 || elapsedSec >= float64(rampSec) {
		return maxTPS
	}
	if elapsedSec < 0 {
		elapsedSec = 0
	}
	frac := elapsedSec / float64(rampSec)
	if frac < 0.05 {
		frac = 0.05
	}
	return maxTPS * frac
}

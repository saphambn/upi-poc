package bankclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// OpResult is returned by debit, credit, and reverse bank-sim calls.
type OpResult struct {
	Result  string `json:"result"` // APPROVED | DECLINED
	BankRef string `json:"bankRef"`
}

// StatusResult is returned by GET /bank/{bank}/status/{txnId}?op=...
type StatusResult struct {
	Status string `json:"status"` // APPLIED | NOT_FOUND
}

// Client defines bank simulator operations required by PU and recovery.
type Client interface {
	Debit(ctx context.Context, bank, txnID, account string, amountMinor int64) (OpResult, error)
	Credit(ctx context.Context, bank, txnID, account string, amountMinor int64) (OpResult, error)
	Reverse(ctx context.Context, bank, txnID string) (OpResult, error)
	Status(ctx context.Context, bank, txnID, op string) (StatusResult, error)
}

type dropRule struct {
	bank  string
	op    string
	until time.Time
}

// HTTPClient calls bank-sim over HTTP/1.1+2 with OTel trace propagation and drop_bank_calls fault injection.
type HTTPClient struct {
	baseURLs map[string]string
	http     *http.Client
	timeout  time.Duration

	mu   sync.RWMutex
	drop *dropRule
}

// NewHTTPClient creates a bank-sim HTTP client.
func NewHTTPClient(bankURLs map[string]string, timeout time.Duration) *HTTPClient {
	urls := make(map[string]string, len(bankURLs))
	for b, u := range bankURLs {
		urls[b] = strings.TrimRight(u, "/")
	}
	transport := otelhttp.NewTransport(&http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	})
	return &HTTPClient{
		baseURLs: urls,
		http: &http.Client{
			Transport: transport,
		},
		timeout: timeout,
	}
}

// InjectDropFault drops or times out calls matching bank and op until duration elapses.
// Empty bank or op acts as a wildcard.
func (c *HTTPClient) InjectDropFault(bank, op string, duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drop = &dropRule{
		bank:  bank,
		op:    op,
		until: time.Now().Add(duration),
	}
}

func (c *HTTPClient) isDropped(bank, op string) bool {
	c.mu.RLock()
	r := c.drop
	c.mu.RUnlock()
	if r == nil || time.Now().After(r.until) {
		return false
	}
	if r.bank != "" && r.bank != bank {
		return false
	}
	if r.op != "" && r.op != op {
		return false
	}
	return true
}

func (c *HTTPClient) urlFor(bank string) (string, error) {
	u, ok := c.baseURLs[bank]
	if !ok || u == "" {
		return "", fmt.Errorf("no bank-sim URL configured for %s", bank)
	}
	return u, nil
}

func (c *HTTPClient) Debit(ctx context.Context, bank, txnID, account string, amountMinor int64) (OpResult, error) {
	return c.postOp(ctx, bank, "debit", map[string]any{
		"txnId":       txnID,
		"account":     account,
		"amountMinor": amountMinor,
	})
}

func (c *HTTPClient) Credit(ctx context.Context, bank, txnID, account string, amountMinor int64) (OpResult, error) {
	return c.postOp(ctx, bank, "credit", map[string]any{
		"txnId":       txnID,
		"account":     account,
		"amountMinor": amountMinor,
	})
}

func (c *HTTPClient) Reverse(ctx context.Context, bank, txnID string) (OpResult, error) {
	return c.postOp(ctx, bank, "reverse", map[string]any{
		"txnId": txnID,
	})
}

func (c *HTTPClient) Status(ctx context.Context, bank, txnID, op string) (StatusResult, error) {
	if c.isDropped(bank, "status") {
		return StatusResult{}, context.DeadlineExceeded
	}
	base, err := c.urlFor(bank)
	if err != nil {
		return StatusResult{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	reqURL := fmt.Sprintf("%s/bank/%s/status/%s?op=%s", base, bank, txnID, op)
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return StatusResult{}, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return StatusResult{}, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return StatusResult{}, fmt.Errorf("bank status %s HTTP %d: %s", bank, resp.StatusCode, string(body))
	}
	var out StatusResult
	if err := json.Unmarshal(body, &out); err != nil {
		return StatusResult{}, fmt.Errorf("decode status resp: %w", err)
	}
	return out, nil
}

func (c *HTTPClient) postOp(ctx context.Context, bank, op string, payload any) (OpResult, error) {
	if c.isDropped(bank, op) {
		return OpResult{}, fmt.Errorf("fault drop_bank_calls active for %s %s: %w", bank, op, context.DeadlineExceeded)
	}
	base, err := c.urlFor(bank)
	if err != nil {
		return OpResult{}, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return OpResult{}, err
	}

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	reqURL := fmt.Sprintf("%s/bank/%s/%s", base, bank, op)
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, reqURL, bytes.NewReader(raw))
	if err != nil {
		return OpResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return OpResult{}, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return OpResult{}, fmt.Errorf("bank %s %s HTTP %d: %s", bank, op, resp.StatusCode, string(body))
	}
	var out OpResult
	if err := json.Unmarshal(body, &out); err != nil {
		return OpResult{}, fmt.Errorf("decode bank %s %s resp: %w", bank, op, err)
	}
	return out, nil
}

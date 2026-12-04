package keydb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// ReserveParams carries arguments for reserve.lua.
type ReserveParams struct {
	TxnID              string
	Remitter           string
	Beneficiary        string
	BeneficiaryAccount string
	AmountMinor        int64
	OwnerDC            string
	IngressDC          string
	Epoch              int64
	EnforceEpoch       bool
	TTLSec             int64
	NowMs              int64
}

// TransitionParams carries arguments for transition.lua.
type TransitionParams struct {
	TxnID          string
	Remitter       string
	Beneficiary    string
	OwnerDC        string
	Epoch          int64
	EnforceEpoch   bool
	AllowedFrom    []string
	NewState       string
	NowMs          int64
	EmitOutbox     bool
	CompletedAtISO string
	RunID          string
	DirectCredit   bool
}

// ReleaseParams carries arguments for release.lua.
type ReleaseParams struct {
	TxnID        string
	Remitter     string
	Epoch        int64
	EnforceEpoch bool
	AllowedFrom  []string
	NewState     string
	NowMs        int64
}

// ApplyCreditParams carries arguments for apply_credit.lua.
type ApplyCreditParams struct {
	TxnID        string
	Beneficiary  string
	AmountMinor  int64
	Epoch        int64
	EnforceEpoch bool
	TTLSec       int64
}

// TxnRecord mirrors fields stored in KeyDB hash txn:{txnId}.
type TxnRecord struct {
	TxnID              string
	State              string
	Remitter           string
	Beneficiary        string
	BeneficiaryAccount string
	AmountMinor        int64
	OwnerDC            string
	Epoch              int64
	IngressDC          string
	CreatedAtMs        int64
	UpdatedAtMs        int64
	Released           bool
}

// Store abstracts KeyDB operations for state machine & recovery testing.
type Store interface {
	Reserve(ctx context.Context, p ReserveParams) (ScriptOutcome, error)
	Transition(ctx context.Context, p TransitionParams) (ScriptOutcome, error)
	Release(ctx context.Context, p ReleaseParams) (ScriptOutcome, error)
	ApplyCredit(ctx context.Context, p ApplyCreditParams) (ScriptOutcome, error)
	Wait(ctx context.Context, replicas int, timeout time.Duration) (int64, error)
	GetTxn(ctx context.Context, txnID string) (*TxnRecord, error)
	InflightStuck(ctx context.Context, bank string, maxScoreMs int64, limit int64) ([]string, error)
	InflightIDs(ctx context.Context, bank string) ([]string, error)
	// RemoveInflight drops txnID from inflight:{bank} (used for entries whose txn hash expired or is terminal).
	RemoveInflight(ctx context.Context, bank, txnID string) error
	SetEpoch(ctx context.Context, bank string, epoch int64) error
	SetCap(ctx context.Context, bank string, capMinor int64) error
	GetNetDebit(ctx context.Context, bank string) (int64, error)
	GetEpoch(ctx context.Context, bank string) (int64, error)
}

// Client wraps go-redis with preloaded Lua scripts and optional fault-delay hooks.
type Client struct {
	rdb     *redis.Client
	scripts *Scripts

	mu            sync.RWMutex
	delayUntil    time.Time
	injectedDelay time.Duration
}

// NewClient connects to KeyDB via URL + optional separate password and preloads Lua scripts.
func NewClient(ctx context.Context, keydbURL, password string) (*Client, error) {
	opts, err := ParseRedisOptions(keydbURL, password)
	if err != nil {
		return nil, err
	}
	rdb := redis.NewClient(opts)
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping keydb %s: %w", opts.Addr, err)
	}
	scripts, err := LoadScripts()
	if err != nil {
		_ = rdb.Close()
		return nil, err
	}
	c := &Client{rdb: rdb, scripts: scripts}
	if err := c.PreloadScripts(ctx); err != nil {
		_ = rdb.Close()
		return nil, err
	}
	return c, nil
}

// ParseRedisOptions parses KEYDB_URL and merges KEYDB_PASSWORD without putting secrets in URLs.
func ParseRedisOptions(rawURL, password string) (*redis.Options, error) {
	u := strings.TrimSpace(rawURL)
	if u == "" {
		return nil, fmt.Errorf("empty KEYDB_URL")
	}
	var opts *redis.Options
	if strings.HasPrefix(u, "redis://") || strings.HasPrefix(u, "rediss://") {
		parsed, err := redis.ParseURL(u)
		if err != nil {
			return nil, fmt.Errorf("parse KEYDB_URL: %w", err)
		}
		opts = parsed
	} else {
		opts = &redis.Options{Addr: u}
	}
	if password != "" {
		opts.Password = password
	}
	return opts, nil
}

// PreloadScripts loads all Lua scripts into KeyDB via SCRIPT LOAD.
func (c *Client) PreloadScripts(ctx context.Context) error {
	for _, s := range []*redis.Script{
		c.scripts.Reserve,
		c.scripts.Transition,
		c.scripts.Release,
		c.scripts.ApplyCredit,
	} {
		if err := s.Load(ctx, c.rdb).Err(); err != nil {
			return fmt.Errorf("load lua script: %w", err)
		}
	}
	return nil
}

// Close closes the underlying KeyDB client.
func (c *Client) Close() error {
	return c.rdb.Close()
}

// Raw exposes the underlying *redis.Client for streams, probes, and verifier scans.
func (c *Client) Raw() *redis.Client {
	return c.rdb
}

// SetSlowFault injects artificial delay before every KeyDB command until deadline.
func (c *Client) SetSlowFault(delay, duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.injectedDelay = delay
	c.delayUntil = time.Now().Add(duration)
}

func (c *Client) maybeDelay(ctx context.Context) error {
	c.mu.RLock()
	d := c.injectedDelay
	until := c.delayUntil
	c.mu.RUnlock()
	if d <= 0 || time.Now().After(until) {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) Reserve(ctx context.Context, p ReserveParams) (ScriptOutcome, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return ScriptOutcome{}, err
	}
	keys := []string{
		KeyEpoch(p.Remitter),
		KeyTxn(p.TxnID),
		KeyNetDebit(p.Remitter),
		KeyCap(p.Remitter),
		KeyInflight(p.Remitter),
	}
	args := []any{
		strconv.FormatInt(p.Epoch, 10),
		strconv.FormatInt(p.AmountMinor, 10),
		strconv.FormatInt(p.TTLSec, 10),
		strconv.FormatInt(p.NowMs, 10),
		p.OwnerDC,
		p.Beneficiary,
		p.IngressDC,
		p.Remitter,
		p.TxnID,
		boolArg(p.EnforceEpoch),
		p.BeneficiaryAccount,
	}
	res, err := c.scripts.Reserve.Run(ctx, c.rdb, keys, args...).Result()
	if err != nil {
		return ScriptOutcome{}, err
	}
	return parseScriptOutcome(res)
}

func (c *Client) Transition(ctx context.Context, p TransitionParams) (ScriptOutcome, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return ScriptOutcome{}, err
	}
	keys := []string{
		KeyEpoch(p.Remitter),
		KeyTxn(p.TxnID),
		KeyInflight(p.Remitter),
		KeySeq(p.Remitter),
		KeyOutbox(p.OwnerDC),
		KeyNetDebit(p.Beneficiary),
	}
	args := []any{
		strconv.FormatInt(p.Epoch, 10),
		boolArg(p.EnforceEpoch),
		joinStates(p.AllowedFrom),
		p.NewState,
		strconv.FormatInt(p.NowMs, 10),
		p.TxnID,
		boolArg(p.EmitOutbox),
		p.CompletedAtISO,
		p.RunID,
		boolArg(p.DirectCredit),
	}
	res, err := c.scripts.Transition.Run(ctx, c.rdb, keys, args...).Result()
	if err != nil {
		return ScriptOutcome{}, err
	}
	return parseScriptOutcome(res)
}

func (c *Client) Release(ctx context.Context, p ReleaseParams) (ScriptOutcome, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return ScriptOutcome{}, err
	}
	keys := []string{
		KeyEpoch(p.Remitter),
		KeyTxn(p.TxnID),
		KeyNetDebit(p.Remitter),
		KeyInflight(p.Remitter),
	}
	args := []any{
		strconv.FormatInt(p.Epoch, 10),
		boolArg(p.EnforceEpoch),
		joinStates(p.AllowedFrom),
		p.NewState,
		strconv.FormatInt(p.NowMs, 10),
		p.TxnID,
	}
	res, err := c.scripts.Release.Run(ctx, c.rdb, keys, args...).Result()
	if err != nil {
		return ScriptOutcome{}, err
	}
	return parseScriptOutcome(res)
}

func (c *Client) ApplyCredit(ctx context.Context, p ApplyCreditParams) (ScriptOutcome, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return ScriptOutcome{}, err
	}
	keys := []string{
		KeyEpoch(p.Beneficiary),
		KeyApplied(p.TxnID),
		KeyNetDebit(p.Beneficiary),
	}
	args := []any{
		strconv.FormatInt(p.Epoch, 10),
		boolArg(p.EnforceEpoch),
		strconv.FormatInt(p.AmountMinor, 10),
		strconv.FormatInt(p.TTLSec, 10),
	}
	res, err := c.scripts.ApplyCredit.Run(ctx, c.rdb, keys, args...).Result()
	if err != nil {
		return ScriptOutcome{}, err
	}
	return parseScriptOutcome(res)
}

func (c *Client) Wait(ctx context.Context, replicas int, timeout time.Duration) (int64, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return 0, err
	}
	return c.rdb.Wait(ctx, replicas, timeout).Result()
}

func (c *Client) GetTxn(ctx context.Context, txnID string) (*TxnRecord, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return nil, err
	}
	m, err := c.rdb.HGetAll(ctx, KeyTxn(txnID)).Result()
	if err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, nil
	}
	amt, _ := strconv.ParseInt(m["amt"], 10, 64)
	ep, _ := strconv.ParseInt(m["epoch"], 10, 64)
	created, _ := strconv.ParseInt(m["createdAt"], 10, 64)
	updated, _ := strconv.ParseInt(m["updatedAt"], 10, 64)
	return &TxnRecord{
		TxnID:              txnID,
		State:              m["state"],
		Remitter:           m["remitter"],
		Beneficiary:        m["beneficiary"],
		BeneficiaryAccount: m["beneficiaryAcc"],
		AmountMinor:        amt,
		OwnerDC:            m["ownerDc"],
		Epoch:              ep,
		IngressDC:          m["ingressDc"],
		CreatedAtMs:        created,
		UpdatedAtMs:        updated,
		Released:           m["released"] == "1",
	}, nil
}

func (c *Client) InflightStuck(ctx context.Context, bank string, maxScoreMs int64, limit int64) ([]string, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return nil, err
	}
	return c.rdb.ZRangeByScore(ctx, KeyInflight(bank), &redis.ZRangeBy{
		Min:   "-inf",
		Max:   strconv.FormatInt(maxScoreMs, 10),
		Count: limit,
	}).Result()
}

func (c *Client) InflightIDs(ctx context.Context, bank string) ([]string, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return nil, err
	}
	return c.rdb.ZRange(ctx, KeyInflight(bank), 0, -1).Result()
}

func (c *Client) RemoveInflight(ctx context.Context, bank, txnID string) error {
	if err := c.maybeDelay(ctx); err != nil {
		return err
	}
	return c.rdb.ZRem(ctx, KeyInflight(bank), txnID).Err()
}

func (c *Client) SetEpoch(ctx context.Context, bank string, epoch int64) error {
	if err := c.maybeDelay(ctx); err != nil {
		return err
	}
	return c.rdb.Set(ctx, KeyEpoch(bank), epoch, 0).Err()
}

func (c *Client) SetCap(ctx context.Context, bank string, capMinor int64) error {
	if err := c.maybeDelay(ctx); err != nil {
		return err
	}
	return c.rdb.Set(ctx, KeyCap(bank), capMinor, 0).Err()
}

func (c *Client) GetNetDebit(ctx context.Context, bank string) (int64, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return 0, err
	}
	val, err := c.rdb.Get(ctx, KeyNetDebit(bank)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return val, err
}

func (c *Client) GetEpoch(ctx context.Context, bank string) (int64, error) {
	if err := c.maybeDelay(ctx); err != nil {
		return 0, err
	}
	val, err := c.rdb.Get(ctx, KeyEpoch(bank)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return val, err
}

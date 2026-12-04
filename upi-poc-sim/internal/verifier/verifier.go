package verifier

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mdp/upi-poc-sim/internal/banksim"
	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/loadgen"
	"github.com/mdp/upi-poc-sim/internal/outbox"
	"github.com/mdp/upi-poc-sim/internal/ownership"
	"github.com/mdp/upi-poc-sim/internal/txn"
)

const maxSamples = 20

// Mode selects periodic (I3, I5) vs full end-of-run (I1-I6) verification.
type Mode string

const (
	ModePeriodic Mode = "periodic"
	ModeFull     Mode = "full"
)

// InvariantResult summarizes pass/fail status for a single invariant.
type InvariantResult struct {
	ID         string   `json:"id"`
	Pass       bool     `json:"pass"`
	Violations int      `json:"violations"`
	Samples    []string `json:"samples"`
}

// BankBalanceReport captures expected vs observed Net Debit per bank across sites.
type BankBalanceReport struct {
	Bank       string           `json:"bank"`
	OwnerDC    string           `json:"ownerDc"`
	NDOwner    int64            `json:"ndOwner"`
	NDExpected int64            `json:"ndExpected"`
	NDBySite   map[string]int64 `json:"ndBySite"`
}

// Report is the JSON output emitted by verifier and `ctl verify`.
type Report struct {
	RunID      string              `json:"runId"`
	CheckedAt  string              `json:"checkedAt"`
	Drained    bool                `json:"drained"`
	Invariants []InvariantResult   `json:"invariants"`
	PerBank    []BankBalanceReport `json:"perBank,omitempty"`
}

// LedgerEntry represents one approved bank-sim PostgreSQL ledger row.
type LedgerEntry struct {
	TxnID       string
	Bank        string
	Op          string // debit | credit | reverse
	AmountMinor int64
	AppliedAt   time.Time
}

// CapWindow records temporary/base cap transitions for accurate I3 replay.
type CapWindow struct {
	Bank     string    `json:"bank"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	CapMinor int64     `json:"capMinor"`
}

// TakeoverEvent records an ownership epoch transition for I5 fencing verification.
type TakeoverEvent struct {
	Bank         string `json:"bank"`
	NewEpoch     int64  `json:"newEpoch"`
	TakeoverAtMs int64  `json:"takeoverAtMs"`
	LeaseGraceMs int64  `json:"leaseGraceMs"`
}

// RecordEpochTimestamp models a persisted KeyDB/Kafka/Cassandra record for I5 checks.
type RecordEpochTimestamp struct {
	Source    string
	ID        string
	Bank      string
	Epoch     int64
	WrittenMs int64
}

// Metrics holds Prometheus violation counters exported by verifier.
type Metrics struct {
	ViolationsTotal *prometheus.CounterVec
}

// NewMetrics registers verifier Prometheus metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		ViolationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "verifier_violations_total",
			Help: "Total invariant violations detected by verifier.",
		}, []string{"invariant"}),
	}
	reg.MustRegister(m.ViolationsTotal)
	return m
}

// TargetSet defines all endpoints/datastores queried during live verification.
type TargetSet struct {
	RunID            string
	HomeMap          *config.HomeDCMap
	KeyDBByDC        map[string]*redis.Client
	BankPGByBank     map[string]*pgxpool.Pool
	URCSPG           *pgxpool.Pool
	CassandraSession *gocql.Session
	CassandraKS      string
	KafkaBrokers     []string
	LoadgenLogFiles  []string
	CapWindows       []CapWindow
	Takeovers        []TakeoverEvent
	OwnerDCByBank    map[string]string
	Metrics          *Metrics
}

// WaitDrain blocks until inflight:*, outbox:*, and consumer lag drain to 0 or timeout expires.
func WaitDrain(ctx context.Context, ts TargetSet, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		drained, err := CheckDrained(ctx, ts)
		if err == nil && drained {
			return true, nil
		}
		if time.Now().After(deadline) {
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// CheckDrained reports whether inflight sets, outbox streams, and Kafka group lags are all zero.
func CheckDrained(ctx context.Context, ts TargetSet) (bool, error) {
	for _, rdb := range ts.KeyDBByDC {
		for bank := range ts.HomeMap.Banks {
			n, err := rdb.ZCard(ctx, keydb.KeyInflight(bank)).Result()
			if err != nil {
				return false, err
			}
			if n > 0 {
				return false, nil
			}
		}
	}
	for dc, rdb := range ts.KeyDBByDC {
		n, err := rdb.XLen(ctx, keydb.KeyOutbox(dc)).Result()
		if err != nil {
			return false, err
		}
		if n > 0 {
			return false, nil
		}
	}
	if len(ts.KafkaBrokers) > 0 {
		cl, err := kgo.NewClient(kgo.SeedBrokers(ts.KafkaBrokers...))
		if err == nil {
			defer cl.Close()
			adm := kadm.NewClient(cl)
			groups := []string{"urcs-sim"}
			for dc := range ts.KeyDBByDC {
				groups = append(groups, "credit-applier-"+dc)
			}
			lags, err := adm.Lag(ctx, groups...)
			if err == nil {
				for _, gl := range lags {
					if gl.Error() != nil {
						continue
					}
					if gl.Lag.Total() > 0 {
						return false, nil
					}
				}
			}
		}
	}
	return true, nil
}

// Run executes invariants for mode (periodic = I3,I5; full = I1..I6).
func Run(ctx context.Context, ts TargetSet, mode Mode, drained bool) (*Report, error) {
	rep := &Report{
		RunID:     ts.RunID,
		CheckedAt: time.Now().UTC().Format(time.RFC3339),
		Drained:   drained,
	}

	ledgersByBank, allEntries, err := fetchAllLedgers(ctx, ts)
	if err != nil {
		return nil, fmt.Errorf("fetch bank ledgers: %w", err)
	}

	if mode == ModePeriodic {
		i3 := EvalI3(ts.HomeMap, ledgersByBank, ts.CapWindows)
		recs, err := fetchFencingRecords(ctx, ts)
		if err != nil {
			return nil, fmt.Errorf("fetch fencing records: %w", err)
		}
		i5 := EvalI5(ts.Takeovers, recs)
		rep.Invariants = []InvariantResult{i3, i5}
		recordMetricViolations(ts.Metrics, rep.Invariants)
		return rep, nil
	}

	ndByBankBySite, err := fetchNetDebits(ctx, ts)
	if err != nil {
		return nil, fmt.Errorf("fetch keydb net debits: %w", err)
	}
	ownerMap := resolveOwnerDCs(ts)
	i1, perBank := EvalI1(ts.HomeMap, ownerMap, ledgersByBank, ndByBankBySite)
	i2 := EvalI2(allEntries)
	i3 := EvalI3(ts.HomeMap, ledgersByBank, ts.CapWindows)

	successSet := computeSuccessTxnSet(allEntries)
	urcsSet, err := fetchURCSSet(ctx, ts.URCSPG)
	if err != nil {
		return nil, fmt.Errorf("fetch urcs records: %w", err)
	}
	cassSet, err := fetchCassandraCompletedSet(ctx, ts.CassandraSession, ts.CassandraKS)
	if err != nil {
		return nil, fmt.Errorf("fetch cassandra completed_txn: %w", err)
	}
	i4 := EvalI4(successSet, urcsSet, cassSet)

	recs, err := fetchFencingRecords(ctx, ts)
	if err != nil {
		return nil, fmt.Errorf("fetch fencing records: %w", err)
	}
	i5 := EvalI5(ts.Takeovers, recs)

	clientLogs, err := loadLoadgenLogs(ts.LoadgenLogFiles)
	if err != nil {
		return nil, fmt.Errorf("read loadgen logs: %w", err)
	}
	serverStates, err := fetchServerTxnStates(ctx, ts, clientLogs)
	if err != nil {
		return nil, fmt.Errorf("fetch server txn states: %w", err)
	}
	i6 := EvalI6(clientLogs, serverStates)

	rep.Invariants = []InvariantResult{i1, i2, i3, i4, i5, i6}
	rep.PerBank = perBank
	recordMetricViolations(ts.Metrics, rep.Invariants)
	return rep, nil
}

func recordMetricViolations(m *Metrics, invs []InvariantResult) {
	if m == nil {
		return
	}
	for _, inv := range invs {
		if inv.Violations > 0 {
			m.ViolationsTotal.WithLabelValues(inv.ID).Add(float64(inv.Violations))
		}
	}
}

// EvalI1 checks KeyDB owner nd:{bank} == Σdebit - Σreverse - Σcredit from bank ledgers.
func EvalI1(
	homeMap *config.HomeDCMap,
	ownerByBank map[string]string,
	ledgersByBank map[string][]LedgerEntry,
	ndByBankBySite map[string]map[string]int64,
) (InvariantResult, []BankBalanceReport) {
	banks := sortedBanks(homeMap)
	res := InvariantResult{ID: "I1", Pass: true, Samples: []string{}}
	perBank := make([]BankBalanceReport, 0, len(banks))

	for _, b := range banks {
		var expected int64
		for _, e := range ledgersByBank[b] {
			switch e.Op {
			case "debit":
				expected += e.AmountMinor
			case "reverse", "credit":
				expected -= e.AmountMinor
			}
		}
		ownerDC := ownerByBank[b]
		if ownerDC == "" {
			ownerDC = homeMap.Banks[b].HomeDC
		}
		siteMap := ndByBankBySite[b]
		ndOwner := siteMap[ownerDC]
		perBank = append(perBank, BankBalanceReport{
			Bank:       b,
			OwnerDC:    ownerDC,
			NDOwner:    ndOwner,
			NDExpected: expected,
			NDBySite:   siteMap,
		})
		if ndOwner != expected {
			res.Pass = false
			res.Violations++
			if len(res.Samples) < maxSamples {
				res.Samples = append(res.Samples, fmt.Sprintf("%s:owner=%d,expected=%d", b, ndOwner, expected))
			}
		}
	}
	return res, perBank
}

// EvalI2 verifies no double debit, every debited txn is either credited or reversed, and never both.
func EvalI2(entries []LedgerEntry) InvariantResult {
	type txnOps struct {
		debits   int
		credits  int
		reverses int
	}
	byTxn := make(map[string]*txnOps)
	for _, e := range entries {
		st, ok := byTxn[e.TxnID]
		if !ok {
			st = &txnOps{}
			byTxn[e.TxnID] = st
		}
		switch e.Op {
		case "debit":
			st.debits++
		case "credit":
			st.credits++
		case "reverse":
			st.reverses++
		}
	}

	res := InvariantResult{ID: "I2", Pass: true, Samples: []string{}}
	keys := make([]string, 0, len(byTxn))
	for id := range byTxn {
		keys = append(keys, id)
	}
	sort.Strings(keys)

	for _, id := range keys {
		st := byTxn[id]
		bad := false
		if st.debits > 1 || st.credits > 1 || st.reverses > 1 {
			bad = true
		}
		if st.debits == 1 && (st.credits+st.reverses != 1) {
			bad = true
		}
		if st.debits == 0 && (st.credits > 0 || st.reverses > 0) {
			bad = true
		}
		if bad {
			res.Pass = false
			res.Violations++
			if len(res.Samples) < maxSamples {
				res.Samples = append(res.Samples, fmt.Sprintf("%s(d=%d,c=%d,r=%d)", id, st.debits, st.credits, st.reverses))
			}
		}
	}
	return res
}

// EvalI3 replays time-ordered ledger movements per bank and ensures Net Debit never exceeds cap.
func EvalI3(homeMap *config.HomeDCMap, ledgersByBank map[string][]LedgerEntry, windows []CapWindow) InvariantResult {
	res := InvariantResult{ID: "I3", Pass: true, Samples: []string{}}
	for _, b := range sortedBanks(homeMap) {
		entries := append([]LedgerEntry(nil), ledgersByBank[b]...)
		sort.Slice(entries, func(i, j int) bool {
			return entries[i].AppliedAt.Before(entries[j].AppliedAt)
		})
		baseCap := homeMap.Banks[b].CapMinor
		var running int64
		for _, e := range entries {
			switch e.Op {
			case "debit":
				running += e.AmountMinor
			case "reverse", "credit":
				running -= e.AmountMinor
			}
			activeCap := capAt(b, e.AppliedAt, baseCap, windows)
			if running > activeCap {
				res.Pass = false
				res.Violations++
				if len(res.Samples) < maxSamples {
					res.Samples = append(res.Samples, fmt.Sprintf("%s@%s(%d>%d)", b, e.AppliedAt.UTC().Format(time.RFC3339Nano), running, activeCap))
				}
			}
		}
	}
	return res
}

func capAt(bank string, at time.Time, defaultCap int64, windows []CapWindow) int64 {
	for _, w := range windows {
		if w.Bank != bank {
			continue
		}
		if !at.Before(w.Start) && (w.End.IsZero() || !at.After(w.End)) {
			return w.CapMinor
		}
	}
	return defaultCap
}

// EvalI4 verifies exact 1:1 presence of SUCCESS txns in urcs-sim and Cassandra completed_txn.
func EvalI4(successSet, urcsSet, cassSet map[string]struct{}) InvariantResult {
	res := InvariantResult{ID: "I4", Pass: true, Samples: []string{}}
	addViolation := func(msg string) {
		res.Pass = false
		res.Violations++
		if len(res.Samples) < maxSamples {
			res.Samples = append(res.Samples, msg)
		}
	}

	for id := range successSet {
		if urcsSet != nil {
			if _, ok := urcsSet[id]; !ok {
				addViolation("missing_urcs:" + id)
			}
		}
		if cassSet != nil {
			if _, ok := cassSet[id]; !ok {
				addViolation("missing_cass:" + id)
			}
		}
	}
	for id := range urcsSet {
		if _, ok := successSet[id]; !ok {
			addViolation("extra_urcs:" + id)
		}
	}
	for id := range cassSet {
		if _, ok := successSet[id]; !ok {
			addViolation("extra_cass:" + id)
		}
	}
	return res
}

// EvalI5 verifies no record uses an old epoch after takeoverTime + LEASE_GRACE_MS.
func EvalI5(takeovers []TakeoverEvent, records []RecordEpochTimestamp) InvariantResult {
	res := InvariantResult{ID: "I5", Pass: true, Samples: []string{}}
	if len(takeovers) == 0 {
		return res
	}
	for _, rec := range records {
		for _, tk := range takeovers {
			if rec.Bank != tk.Bank {
				continue
			}
			cutoff := tk.TakeoverAtMs + tk.LeaseGraceMs
			if rec.Epoch < tk.NewEpoch && rec.WrittenMs > cutoff {
				res.Pass = false
				res.Violations++
				if len(res.Samples) < maxSamples {
					res.Samples = append(res.Samples, fmt.Sprintf("%s:%s(ep=%d<new=%d)", rec.Source, rec.ID, rec.Epoch, tk.NewEpoch))
				}
			}
		}
	}
	return res
}

// EvalI6 checks client-observed statuses match server final statuses.
func EvalI6(clientEntries []loadgen.TxnLogEntry, serverStates map[string]string) InvariantResult {
	res := InvariantResult{ID: "I6", Pass: true, Samples: []string{}}
	latestClient := make(map[string]loadgen.TxnLogEntry)
	for _, e := range clientEntries {
		if prev, ok := latestClient[e.TxnID]; !ok || e.SentAtMs >= prev.SentAtMs {
			latestClient[e.TxnID] = e
		}
	}
	for id, cl := range latestClient {
		srv, ok := serverStates[id]
		if cl.Status == txn.APIStatusSuccess {
			if !ok || srv != txn.StateSuccess {
				res.Pass = false
				res.Violations++
				if len(res.Samples) < maxSamples {
					res.Samples = append(res.Samples, fmt.Sprintf("client_success_mismatch:%s(srv=%s)", id, srv))
				}
			}
		} else if cl.Status == txn.APIStatusPending {
			if !ok || !txn.IsTerminal(srv) {
				res.Pass = false
				res.Violations++
				if len(res.Samples) < maxSamples {
					res.Samples = append(res.Samples, fmt.Sprintf("pending_unresolved:%s(srv=%s)", id, srv))
				}
			}
		}
	}
	return res
}

func fetchAllLedgers(ctx context.Context, ts TargetSet) (map[string][]LedgerEntry, []LedgerEntry, error) {
	byBank := make(map[string][]LedgerEntry, len(ts.HomeMap.Banks))
	var all []LedgerEntry
	for bank := range ts.HomeMap.Banks {
		pool := ts.BankPGByBank[bank]
		if pool == nil {
			continue
		}
		tbl, err := banksim.TableName(bank)
		if err != nil {
			return nil, nil, err
		}
		rows, err := pool.Query(ctx, fmt.Sprintf(
			`SELECT txn_id, op, amount_minor, applied_at FROM %s WHERE result='APPROVED' ORDER BY applied_at ASC`, tbl,
		))
		if err != nil {
			return nil, nil, err
		}
		for rows.Next() {
			var e LedgerEntry
			e.Bank = bank
			if err := rows.Scan(&e.TxnID, &e.Op, &e.AmountMinor, &e.AppliedAt); err != nil {
				rows.Close()
				return nil, nil, err
			}
			byBank[bank] = append(byBank[bank], e)
			all = append(all, e)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
	}
	return byBank, all, nil
}

func fetchNetDebits(ctx context.Context, ts TargetSet) (map[string]map[string]int64, error) {
	out := make(map[string]map[string]int64, len(ts.HomeMap.Banks))
	for bank := range ts.HomeMap.Banks {
		out[bank] = make(map[string]int64, len(ts.KeyDBByDC))
		for dc, rdb := range ts.KeyDBByDC {
			val, err := rdb.Get(ctx, keydb.KeyNetDebit(bank)).Int64()
			if err == redis.Nil {
				val = 0
			} else if err != nil {
				return nil, err
			}
			out[bank][dc] = val
		}
	}
	return out, nil
}

func resolveOwnerDCs(ts TargetSet) map[string]string {
	out := make(map[string]string, len(ts.HomeMap.Banks))
	for b, cfg := range ts.HomeMap.Banks {
		if ts.OwnerDCByBank != nil && ts.OwnerDCByBank[b] != "" {
			out[b] = ts.OwnerDCByBank[b]
		} else {
			out[b] = cfg.HomeDC
		}
	}
	return out
}

func computeSuccessTxnSet(entries []LedgerEntry) map[string]struct{} {
	hasDebit := map[string]bool{}
	hasCredit := map[string]bool{}
	for _, e := range entries {
		if e.Op == "debit" {
			hasDebit[e.TxnID] = true
		} else if e.Op == "credit" {
			hasCredit[e.TxnID] = true
		}
	}
	out := make(map[string]struct{})
	for id := range hasDebit {
		if hasCredit[id] {
			out[id] = struct{}{}
		}
	}
	return out
}

func fetchURCSSet(ctx context.Context, pool *pgxpool.Pool) (map[string]struct{}, error) {
	if pool == nil {
		return nil, nil
	}
	rows, err := pool.Query(ctx, `SELECT txn_id FROM urcs_completed WHERE status='SUCCESS'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]struct{})
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = struct{}{}
	}
	return out, rows.Err()
}

func fetchCassandraCompletedSet(ctx context.Context, sess *gocql.Session, ks string) (map[string]struct{}, error) {
	if sess == nil {
		return nil, nil
	}
	if ks == "" {
		ks = "upi_poc"
	}
	iter := sess.Query(fmt.Sprintf(`SELECT txn_id FROM %s.completed_txn`, ks)).WithContext(ctx).Iter()
	out := make(map[string]struct{})
	var id string
	for iter.Scan(&id) {
		out[id] = struct{}{}
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

func fetchFencingRecords(ctx context.Context, ts TargetSet) ([]RecordEpochTimestamp, error) {
	if len(ts.Takeovers) == 0 {
		return nil, nil
	}
	var recs []RecordEpochTimestamp

	// 1. KeyDB txn:* hashes across sites
	for dc, rdb := range ts.KeyDBByDC {
		var cursor uint64
		for {
			keys, next, err := rdb.Scan(ctx, cursor, "txn:*", 500).Result()
			if err != nil {
				return nil, err
			}
			for _, k := range keys {
				m, err := rdb.HGetAll(ctx, k).Result()
				if err != nil || len(m) == 0 {
					continue
				}
				ep, _ := strconv.ParseInt(m["epoch"], 10, 64)
				upd, _ := strconv.ParseInt(m["updatedAt"], 10, 64)
				recs = append(recs, RecordEpochTimestamp{
					Source:    "keydb:" + dc,
					ID:        strings.TrimPrefix(k, "txn:"),
					Bank:      m["remitter"],
					Epoch:     ep,
					WrittenMs: upd,
				})
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
	}

	// 2. Cassandra completed_txn
	if ts.CassandraSession != nil {
		ks := ts.CassandraKS
		if ks == "" {
			ks = "upi_poc"
		}
		iter := ts.CassandraSession.Query(fmt.Sprintf(
			`SELECT txn_id, remitter_bank, epoch, completed_at FROM %s.completed_txn`, ks,
		)).WithContext(ctx).Iter()
		var id, bank string
		var ep int
		var comp time.Time
		for iter.Scan(&id, &bank, &ep, &comp) {
			recs = append(recs, RecordEpochTimestamp{
				Source:    "cassandra",
				ID:        id,
				Bank:      bank,
				Epoch:     int64(ep),
				WrittenMs: comp.UnixMilli(),
			})
		}
		_ = iter.Close()
	}

	// 3. Kafka txn.completed and its MM2 mirrors (when brokers configured). Point KafkaBrokers at the
	// aggregation site (dc-sg): writes made by a fenced DC arrive there as <dc>.txn.completed.
	if len(ts.KafkaBrokers) > 0 {
		kRecs, err := readCompletedEvents(ctx, ts.KafkaBrokers, kafkaReadTimeout)
		if err != nil {
			return nil, err
		}
		recs = append(recs, kRecs...)
	}

	return recs, nil
}

// kafkaReadTimeout bounds reading every txn.completed topic up to its end offsets.
var kafkaReadTimeout = 2 * time.Minute

// completedTopicRe matches the local topic and MM2 mirrors (DefaultReplicationPolicy: "<src>.<topic>").
var completedTopicRe = regexp.MustCompile(`^([a-z0-9-]+\.)?txn\.completed$`)

func isCompletedTopic(name string) bool { return completedTopicRe.MatchString(name) }

// planRead returns, per topic/partition, the offset range [start, end) still to read; partitions
// with nothing to read are omitted.
func planRead(starts, ends map[string]map[int32]int64) map[string]map[int32][2]int64 {
	plan := map[string]map[int32][2]int64{}
	for t, parts := range ends {
		for p, end := range parts {
			start := starts[t][p]
			if end <= start {
				continue
			}
			if plan[t] == nil {
				plan[t] = map[int32][2]int64{}
			}
			plan[t][p] = [2]int64{start, end}
		}
	}
	return plan
}

// readCompletedEvents reads every record of every txn.completed topic (local and mirrored) from the
// start offset to the end offset captured at call time. It fails instead of returning a partial set,
// because a partial read would let I5 pass while missing fenced writes.
func readCompletedEvents(ctx context.Context, brokers []string, timeout time.Duration) ([]RecordEpochTimestamp, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	admCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	defer admCl.Close()
	adm := kadm.NewClient(admCl)
	listed, err := adm.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}
	var topics []string
	for name := range listed {
		if isCompletedTopic(name) {
			topics = append(topics, name)
		}
	}
	if len(topics) == 0 {
		return nil, nil
	}
	toMap := func(lo kadm.ListedOffsets) (map[string]map[int32]int64, error) {
		out := map[string]map[int32]int64{}
		var firstErr error
		lo.Each(func(o kadm.ListedOffset) {
			if o.Err != nil && firstErr == nil {
				firstErr = fmt.Errorf("offsets %s/%d: %w", o.Topic, o.Partition, o.Err)
			}
			if out[o.Topic] == nil {
				out[o.Topic] = map[int32]int64{}
			}
			out[o.Topic][o.Partition] = o.Offset
		})
		return out, firstErr
	}
	startsLO, err := adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("list start offsets: %w", err)
	}
	endsLO, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("list end offsets: %w", err)
	}
	starts, err := toMap(startsLO)
	if err != nil {
		return nil, err
	}
	ends, err := toMap(endsLO)
	if err != nil {
		return nil, err
	}
	plan := planRead(starts, ends)
	if len(plan) == 0 {
		return nil, nil
	}

	consume := map[string]map[int32]kgo.Offset{}
	remaining := 0
	for t, parts := range plan {
		consume[t] = map[int32]kgo.Offset{}
		for p, rng := range parts {
			consume[t][p] = kgo.NewOffset().At(rng[0])
			remaining++
		}
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(consume))
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	defer cl.Close()

	var recs []RecordEpochTimestamp
	for remaining > 0 {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil, fmt.Errorf("read txn.completed: %d partitions not read to end within %s", remaining, timeout)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			rng, ok := plan[r.Topic][r.Partition]
			if !ok || r.Offset >= rng[1] {
				return
			}
			var ev outbox.CompletedTxnEvent
			if json.Unmarshal(r.Value, &ev) == nil {
				compAt, _ := time.Parse(time.RFC3339Nano, ev.CompletedAt)
				recs = append(recs, RecordEpochTimestamp{
					Source:    "kafka:" + r.Topic,
					ID:        ev.TxnID,
					Bank:      ev.RemitterBank,
					Epoch:     ev.Epoch,
					WrittenMs: compAt.UnixMilli(),
				})
			}
			if r.Offset+1 >= rng[1] {
				delete(plan[r.Topic], r.Partition)
				remaining--
			}
		})
	}
	return recs, nil
}

func loadLoadgenLogs(paths []string) ([]loadgen.TxnLogEntry, error) {
	var all []loadgen.TxnLogEntry
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		f, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		var r io.Reader = f
		var gz *gzip.Reader
		if strings.HasSuffix(p, ".gz") {
			var gErr error
			gz, gErr = gzip.NewReader(f)
			if gErr != nil {
				_ = f.Close()
				return nil, gErr
			}
			r = gz
		}
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var e loadgen.TxnLogEntry
			if err := json.Unmarshal(sc.Bytes(), &e); err == nil && e.TxnID != "" {
				all = append(all, e)
			}
		}
		if gz != nil {
			_ = gz.Close()
		}
		_ = f.Close()
	}
	return all, nil
}

func fetchServerTxnStates(ctx context.Context, ts TargetSet, clientLogs []loadgen.TxnLogEntry) (map[string]string, error) {
	states := make(map[string]string, len(clientLogs))
	seen := make(map[string]struct{}, len(clientLogs))
	for _, e := range clientLogs {
		seen[e.TxnID] = struct{}{}
	}
	for id := range seen {
		for _, rdb := range ts.KeyDBByDC {
			st, err := rdb.HGet(ctx, keydb.KeyTxn(id), "state").Result()
			if err == nil && st != "" {
				states[id] = st
				break
			}
		}
	}
	return states, nil
}

func sortedBanks(m *config.HomeDCMap) []string {
	out := make([]string, 0, len(m.Banks))
	for b := range m.Banks {
		out = append(out, b)
	}
	sort.Strings(out)
	return out
}

// FetchOwnersFromZK reads current bank owner DCs directly from ZooKeeper.
func FetchOwnersFromZK(servers []string, homeMap *config.HomeDCMap) (map[string]string, error) {
	conn, _, err := ownership.DefaultDial(servers, 5*time.Second)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	out := make(map[string]string, len(homeMap.Banks))
	for b := range homeMap.Banks {
		raw, _, err := conn.Get("/upi/owners/" + b)
		if err != nil {
			continue
		}
		var rec ownership.OwnerRecord
		if json.Unmarshal(raw, &rec) == nil {
			out[b] = rec.DC
		}
	}
	return out, nil
}

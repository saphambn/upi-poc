package txn

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/mdp/upi-poc-sim/internal/bankclient"
	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/ownership"
)

// memKeyDB faithfully models all 4 Lua scripts in pure Go for unit-testing every state machine branch.
type memKeyDB struct {
	mu       sync.Mutex
	nd       map[string]int64
	caps     map[string]int64
	epochs   map[string]int64
	seq      map[string]int64
	txns     map[string]*keydb.TxnRecord
	inflight map[string]map[string]int64
	applied  map[string]bool
	outbox   map[string][]string
}

func newMemKeyDB() *memKeyDB {
	return &memKeyDB{
		nd:       map[string]int64{},
		caps:     map[string]int64{},
		epochs:   map[string]int64{},
		seq:      map[string]int64{},
		txns:     map[string]*keydb.TxnRecord{},
		inflight: map[string]map[string]int64{},
		applied:  map[string]bool{},
		outbox:   map[string][]string{},
	}
}

func (m *memKeyDB) Reserve(_ context.Context, p keydb.ReserveParams) (keydb.ScriptOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.EnforceEpoch && m.epochs[p.Remitter] != p.Epoch {
		return keydb.ScriptOutcome{Code: "FENCED"}, nil
	}
	if cur, ok := m.txns[p.TxnID]; ok {
		return keydb.ScriptOutcome{Code: "DUPLICATE", Detail: cur.State}, nil
	}
	if m.nd[p.Remitter]+p.AmountMinor > m.caps[p.Remitter] {
		return keydb.ScriptOutcome{Code: "LIMIT_EXCEEDED"}, nil
	}
	m.nd[p.Remitter] += p.AmountMinor
	m.txns[p.TxnID] = &keydb.TxnRecord{
		TxnID: p.TxnID, State: StateReserved, Remitter: p.Remitter, Beneficiary: p.Beneficiary,
		BeneficiaryAccount: p.BeneficiaryAccount, AmountMinor: p.AmountMinor,
		OwnerDC: p.OwnerDC, Epoch: p.Epoch, IngressDC: p.IngressDC,
		CreatedAtMs: p.NowMs, UpdatedAtMs: p.NowMs, Released: false,
	}
	if m.inflight[p.Remitter] == nil {
		m.inflight[p.Remitter] = map[string]int64{}
	}
	m.inflight[p.Remitter][p.TxnID] = p.NowMs
	return keydb.ScriptOutcome{Code: "OK"}, nil
}

func (m *memKeyDB) Transition(_ context.Context, p keydb.TransitionParams) (keydb.ScriptOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.EnforceEpoch && m.epochs[p.Remitter] != p.Epoch {
		return keydb.ScriptOutcome{Code: "FENCED"}, nil
	}
	cur, ok := m.txns[p.TxnID]
	if !ok {
		return keydb.ScriptOutcome{Code: "BAD_STATE", Detail: "MISSING"}, nil
	}
	allowed := false
	for _, s := range p.AllowedFrom {
		if s == cur.State {
			allowed = true
			break
		}
	}
	if !allowed {
		return keydb.ScriptOutcome{Code: "BAD_STATE", Detail: cur.State}, nil
	}
	cur.State = p.NewState
	cur.UpdatedAtMs = p.NowMs
	if p.EmitOutbox && p.NewState == StateSuccess {
		delete(m.inflight[p.Remitter], p.TxnID)
		m.seq[p.Remitter]++
		m.outbox[cur.OwnerDC] = append(m.outbox[cur.OwnerDC], "txn.completed:"+p.TxnID)
		if p.DirectCredit {
			m.nd[cur.Beneficiary] -= cur.AmountMinor
		} else {
			m.outbox[cur.OwnerDC] = append(m.outbox[cur.OwnerDC], "credit.events:"+p.TxnID)
		}
		return keydb.ScriptOutcome{Code: "OK", Detail: fmt.Sprint(m.seq[p.Remitter])}, nil
	}
	if m.inflight[p.Remitter] == nil {
		m.inflight[p.Remitter] = map[string]int64{}
	}
	m.inflight[p.Remitter][p.TxnID] = p.NowMs
	return keydb.ScriptOutcome{Code: "OK"}, nil
}

func (m *memKeyDB) Release(_ context.Context, p keydb.ReleaseParams) (keydb.ScriptOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.EnforceEpoch && m.epochs[p.Remitter] != p.Epoch {
		return keydb.ScriptOutcome{Code: "FENCED"}, nil
	}
	cur, ok := m.txns[p.TxnID]
	if !ok {
		return keydb.ScriptOutcome{Code: "BAD_STATE", Detail: "MISSING"}, nil
	}
	if cur.Released {
		return keydb.ScriptOutcome{Code: "ALREADY_RELEASED"}, nil
	}
	allowed := false
	for _, s := range p.AllowedFrom {
		if s == cur.State {
			allowed = true
			break
		}
	}
	if !allowed {
		return keydb.ScriptOutcome{Code: "BAD_STATE", Detail: cur.State}, nil
	}
	m.nd[p.Remitter] -= cur.AmountMinor
	cur.State = p.NewState
	cur.Released = true
	cur.UpdatedAtMs = p.NowMs
	delete(m.inflight[p.Remitter], p.TxnID)
	return keydb.ScriptOutcome{Code: "OK"}, nil
}

func (m *memKeyDB) ApplyCredit(_ context.Context, p keydb.ApplyCreditParams) (keydb.ScriptOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.EnforceEpoch && m.epochs[p.Beneficiary] != p.Epoch {
		return keydb.ScriptOutcome{Code: "FENCED"}, nil
	}
	if m.applied[p.TxnID] {
		return keydb.ScriptOutcome{Code: "DUPLICATE"}, nil
	}
	m.applied[p.TxnID] = true
	m.nd[p.Beneficiary] -= p.AmountMinor
	return keydb.ScriptOutcome{Code: "APPLIED"}, nil
}

func (m *memKeyDB) Wait(context.Context, int, time.Duration) (int64, error) { return 1, nil }

func (m *memKeyDB) GetTxn(_ context.Context, txnID string) (*keydb.TxnRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.txns[txnID]
	if !ok {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func (m *memKeyDB) InflightStuck(_ context.Context, bank string, maxScoreMs int64, limit int64) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for id, score := range m.inflight[bank] {
		if score <= maxScoreMs {
			out = append(out, id)
			if int64(len(out)) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *memKeyDB) InflightIDs(_ context.Context, bank string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.inflight[bank]))
	for id := range m.inflight[bank] {
		out = append(out, id)
	}
	return out, nil
}

func (m *memKeyDB) RemoveInflight(_ context.Context, bank, txnID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inflight[bank], txnID)
	return nil
}

func (m *memKeyDB) SetEpoch(_ context.Context, bank string, ep int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epochs[bank] = ep
	return nil
}

func (m *memKeyDB) SetCap(_ context.Context, bank string, c int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.caps[bank] = c
	return nil
}

func (m *memKeyDB) GetNetDebit(_ context.Context, bank string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.nd[bank], nil
}

func (m *memKeyDB) GetEpoch(_ context.Context, bank string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.epochs[bank], nil
}

type fakeBankClient struct {
	debitFn   func(bank, txnID string) (bankclient.OpResult, error)
	creditFn  func(bank, txnID string) (bankclient.OpResult, error)
	reverseFn func(bank, txnID string) (bankclient.OpResult, error)
	statusFn  func(bank, txnID, op string) (bankclient.StatusResult, error)
}

func (b *fakeBankClient) Debit(_ context.Context, bank, txnID, _ string, _ int64) (bankclient.OpResult, error) {
	return b.debitFn(bank, txnID)
}
func (b *fakeBankClient) Credit(_ context.Context, bank, txnID, _ string, _ int64) (bankclient.OpResult, error) {
	return b.creditFn(bank, txnID)
}
func (b *fakeBankClient) Reverse(_ context.Context, bank, txnID string) (bankclient.OpResult, error) {
	return b.reverseFn(bank, txnID)
}
func (b *fakeBankClient) Status(_ context.Context, bank, txnID, op string) (bankclient.StatusResult, error) {
	return b.statusFn(bank, txnID, op)
}

// testZK creates a minimal single-DC ownership manager backed by an in-memory ZKConn.
// Safe for concurrent use: the manager reads owner znodes from watch goroutines.
type stubZK struct {
	mu    sync.Mutex
	nodes map[string][]byte
}

func (s *stubZK) Create(p string, d []byte, _ int32, _ []zk.ACL) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[p]; ok {
		return "", zk.ErrNodeExists
	}
	s.nodes[p] = d
	return p + "0000000001", nil
}
func (s *stubZK) Get(p string) ([]byte, *zk.Stat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.nodes[p]
	if !ok {
		return nil, nil, zk.ErrNoNode
	}
	return d, &zk.Stat{Version: 0}, nil
}
func (s *stubZK) GetW(p string) ([]byte, *zk.Stat, <-chan zk.Event, error) {
	d, st, err := s.Get(p)
	return d, st, make(chan zk.Event), err
}
func (s *stubZK) Set(p string, d []byte, _ int32) (*zk.Stat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[p] = d
	return &zk.Stat{Version: 1}, nil
}
func (s *stubZK) Delete(p string, _ int32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.nodes, p)
	return nil
}
func (s *stubZK) Exists(p string) (bool, *zk.Stat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.nodes[p]
	return ok, &zk.Stat{Version: 0}, nil
}
func (s *stubZK) ExistsW(p string) (bool, *zk.Stat, <-chan zk.Event, error) {
	ok, st, err := s.Exists(p)
	return ok, st, make(chan zk.Event), err
}
func (s *stubZK) Children(p string) ([]string, *zk.Stat, error) {
	if p == "/upi/election/dc-han" {
		return []string{"n_0000000001"}, &zk.Stat{}, nil
	}
	if p == "/upi/owners" {
		return []string{"BANK05"}, &zk.Stat{}, nil
	}
	return nil, &zk.Stat{}, nil
}
func (s *stubZK) ChildrenW(p string) ([]string, *zk.Stat, <-chan zk.Event, error) {
	ch := make(chan zk.Event)
	c, st, err := s.Children(p)
	return c, st, ch, err
}
func (s *stubZK) Close() {}

func setupTestProcessor(t *testing.T, mode config.WriteMode, bank bankclient.Client) (*Processor, *RecoveryWorker, *memKeyDB) {
	t.Helper()
	kdb := newMemKeyDB()
	ctx := context.Background()
	_ = kdb.SetEpoch(ctx, "BANK05", 7)
	_ = kdb.SetCap(ctx, "BANK05", 1000)

	zkStub := &stubZK{
		nodes: map[string][]byte{
			"/upi/owners/BANK05": []byte(`{"dc":"dc-han","epoch":7}`),
		},
	}
	homeMap := &config.HomeDCMap{
		DCs: []string{"dc-han", "dc-hl"},
		Banks: map[string]config.BankHomeConfig{
			"BANK05": {HomeDC: "dc-han", CapMinor: 1000},
			"BANK10": {HomeDC: "dc-hl", CapMinor: 1000},
		},
	}
	mgr := ownership.NewManager(ownership.ManagerConfig{
		DCID:           "dc-han",
		InstanceID:     "pu-han",
		ZKServers:      []string{"zk:2181"},
		SessionTimeout: 200 * time.Millisecond,
		LeaseGrace:     20 * time.Millisecond,
		HomeMap:        homeMap,
		KeyDB:          kdb,
		Dial: func([]string, time.Duration) (ownership.ZKConn, <-chan zk.Event, error) {
			ch := make(chan zk.Event, 1)
			ch <- zk.Event{Type: zk.EventSession, State: zk.StateHasSession}
			return zkStub, ch, nil
		},
	})
	if err := mgr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mgr.Close)

	proc := NewProcessor(ProcessorConfig{
		DCID:           "dc-han",
		Mode:           mode,
		KeyDB:          kdb,
		Ownership:      mgr,
		BankClient:     bank,
		PaySyncTimeout: 500 * time.Millisecond,
		WaitTimeout:    10 * time.Millisecond,
		TxnTTL:         time.Hour,
		StuckAfter:     0,
		BackoffMin:     time.Millisecond,
		BackoffMax:     5 * time.Millisecond,
		// These tests drive the UNCERTAIN paths through RecoverTxn; inline status checks have their own tests.
		DisableInlineConfirm: true,
	})
	rec := NewRecoveryWorker(proc, homeMap)
	return proc, rec, kdb
}

func sampleReq(txnID string, amt int64) PayRequest {
	return PayRequest{
		TxnID:              txnID,
		PSPID:              "PSP01",
		RemitterBank:       "BANK05",
		RemitterAccount:    "ACC-5-1",
		BeneficiaryBank:    "BANK10",
		BeneficiaryAccount: "ACC-10-1",
		AmountMinor:        amt,
		Currency:           "VND",
		RunID:              "RUN-1",
	}
}

func TestStateMachineAllBranches(t *testing.T) {
	ctx := context.Background()

	t.Run("happy path SUCCESS and duplicate retry", func(t *testing.T) {
		bank := &fakeBankClient{
			debitFn:  func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
			creditFn: func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
		}
		proc, _, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)
		resp := proc.HandlePay(ctx, sampleReq("TXN-OK", 400), "dc-sg", 10)
		if resp.Status != APIStatusSuccess || resp.Code != CodeOK {
			t.Fatalf("expected SUCCESS/OK, got %+v", resp)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 400 {
			t.Fatalf("expected nd 400, got %d", nd)
		}
		// Retry same txnId must not charge twice
		dup := proc.HandlePay(ctx, sampleReq("TXN-OK", 400), "dc-sg", 1)
		if dup.Status != APIStatusSuccess || dup.Code != CodeOK {
			t.Fatalf("expected duplicate SUCCESS/OK, got %+v", dup)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 400 {
			t.Fatalf("duplicate retry altered nd to %d", nd)
		}
	})

	t.Run("LIMIT_EXCEEDED and INVALID_REQUEST", func(t *testing.T) {
		proc, _, _ := setupTestProcessor(t, config.ModeSingleWriter, &fakeBankClient{})
		inv := proc.HandlePay(ctx, sampleReq("", 100), "dc-sg", 0)
		if inv.Status != APIStatusDeclined || inv.Code != CodeInvalidRequest {
			t.Fatalf("expected INVALID_REQUEST, got %+v", inv)
		}
		lim := proc.HandlePay(ctx, sampleReq("TXN-BIG", 5000), "dc-sg", 0)
		if lim.Status != APIStatusDeclined || lim.Code != CodeLimitExceeded {
			t.Fatalf("expected LIMIT_EXCEEDED, got %+v", lim)
		}
	})

	t.Run("DEBIT_DECLINED releases limit", func(t *testing.T) {
		bank := &fakeBankClient{
			debitFn: func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "DECLINED"}, nil },
		}
		proc, _, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)
		resp := proc.HandlePay(ctx, sampleReq("TXN-DEC", 400), "dc-sg", 0)
		if resp.Status != APIStatusDeclined || resp.Code != CodeDebitDeclined {
			t.Fatalf("expected DEBIT_DECLINED, got %+v", resp)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 0 {
			t.Fatalf("expected released nd=0, got %d", nd)
		}
	})

	t.Run("DEBIT_UNCERTAIN never releases limit on timeout, resolves via status APPLIED or NOT_FOUND", func(t *testing.T) {
		statusMode := "ERROR"
		bank := &fakeBankClient{
			debitFn: func(string, string) (bankclient.OpResult, error) {
				return bankclient.OpResult{}, context.DeadlineExceeded
			},
			creditFn: func(string, string) (bankclient.OpResult, error) {
				return bankclient.OpResult{Result: "APPROVED"}, nil
			},
			statusFn: func(_, _, op string) (bankclient.StatusResult, error) {
				if op != "debit" {
					return bankclient.StatusResult{}, errors.New("unexpected op")
				}
				switch statusMode {
				case "ERROR":
					return bankclient.StatusResult{}, context.DeadlineExceeded
				case "NOT_FOUND":
					return bankclient.StatusResult{Status: "NOT_FOUND"}, nil
				default:
					return bankclient.StatusResult{Status: "APPLIED"}, nil
				}
			},
		}
		proc, rec, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)

		// Txn A: debit timeout -> DEBIT_UNCERTAIN, limit stays held
		respA := proc.HandlePay(ctx, sampleReq("TXN-U1", 300), "dc-sg", 0)
		if respA.Status != APIStatusPending || respA.Code != CodeDebitUncertain {
			t.Fatalf("expected PENDING/DEBIT_UNCERTAIN, got %+v", respA)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 300 {
			t.Fatalf("limit must remain held at 300, got %d", nd)
		}

		// Recovery while status check still errors -> still held
		_, _ = rec.RecoverTxn(ctx, "TXN-U1", "BANK05")
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 300 {
			t.Fatalf("limit must NOT be released when status check fails, got %d", nd)
		}

		// Status = NOT_FOUND -> releases limit to DEBIT_DECLINED
		statusMode = "NOT_FOUND"
		prog, err := rec.RecoverTxn(ctx, "TXN-U1", "BANK05")
		if err != nil || !prog {
			t.Fatalf("expected recovery progress on NOT_FOUND, got prog=%v err=%v", prog, err)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 0 {
			t.Fatalf("expected nd=0 after NOT_FOUND confirmation, got %d", nd)
		}
		txnA, _ := kdb.GetTxn(ctx, "TXN-U1")
		if txnA.State != StateDebitDeclined {
			t.Fatalf("expected DEBIT_DECLINED, got %s", txnA.State)
		}

		// Txn B: debit timeout -> status = APPLIED -> finishes credit -> SUCCESS
		statusMode = "ERROR"
		respB := proc.HandlePay(ctx, sampleReq("TXN-U2", 350), "dc-sg", 0)
		if respB.Status != APIStatusPending || respB.Code != CodeDebitUncertain {
			t.Fatalf("expected PENDING/DEBIT_UNCERTAIN, got %+v", respB)
		}
		statusMode = "APPLIED"
		prog, err = rec.RecoverTxn(ctx, "TXN-U2", "BANK05")
		if err != nil || !prog {
			t.Fatalf("expected recovery progress on APPLIED, got prog=%v err=%v", prog, err)
		}
		txnB, _ := kdb.GetTxn(ctx, "TXN-U2")
		if txnB.State != StateSuccess {
			t.Fatalf("expected SUCCESS after debit APPLIED recovery, got %s", txnB.State)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 350 {
			t.Fatalf("expected nd=350, got %d", nd)
		}
	})

	t.Run("CREDIT_DECLINED -> REVERSE_SENT -> REVERSED (including retry on reverse error)", func(t *testing.T) {
		revErr := errors.New("temp reverse timeout")
		bank := &fakeBankClient{
			debitFn:  func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
			creditFn: func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "DECLINED"}, nil },
			reverseFn: func(string, string) (bankclient.OpResult, error) {
				if revErr != nil {
					return bankclient.OpResult{}, revErr
				}
				return bankclient.OpResult{Result: "APPROVED"}, nil
			},
		}
		proc, rec, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)
		resp := proc.HandlePay(ctx, sampleReq("TXN-REV", 250), "dc-sg", 0)
		if resp.Status != APIStatusPending {
			t.Fatalf("expected PENDING while reverse retries, got %+v", resp)
		}
		// Limit must still be held while in REVERSE_SENT
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 250 {
			t.Fatalf("expected held nd=250 during REVERSE_SENT, got %d", nd)
		}

		// Reverse succeeds on recovery
		revErr = nil
		prog, err := rec.RecoverTxn(ctx, "TXN-REV", "BANK05")
		if err != nil || !prog {
			t.Fatalf("expected reverse recovery success, got prog=%v err=%v", prog, err)
		}
		txnR, _ := kdb.GetTxn(ctx, "TXN-REV")
		if txnR.State != StateReversed {
			t.Fatalf("expected REVERSED, got %s", txnR.State)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 0 {
			t.Fatalf("expected nd=0 after REVERSED, got %d", nd)
		}
	})

	t.Run("CREDIT_UNCERTAIN never releases limit, resolves via status APPLIED or NOT_FOUND->REVERSE", func(t *testing.T) {
		credStatus := "ERROR"
		bank := &fakeBankClient{
			debitFn: func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
			creditFn: func(string, string) (bankclient.OpResult, error) {
				return bankclient.OpResult{}, context.DeadlineExceeded
			},
			reverseFn: func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
			statusFn: func(_, _, op string) (bankclient.StatusResult, error) {
				if op != "credit" {
					return bankclient.StatusResult{}, errors.New("unexpected op")
				}
				switch credStatus {
				case "ERROR":
					return bankclient.StatusResult{}, context.DeadlineExceeded
				case "APPLIED":
					return bankclient.StatusResult{Status: "APPLIED"}, nil
				default:
					return bankclient.StatusResult{Status: "NOT_FOUND"}, nil
				}
			},
		}
		proc, rec, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)

		// Txn C1: credit timeout -> CREDIT_UNCERTAIN -> status APPLIED -> SUCCESS
		r1 := proc.HandlePay(ctx, sampleReq("TXN-CU1", 200), "dc-sg", 0)
		if r1.Status != APIStatusPending || r1.Code != CodeCreditUncertain {
			t.Fatalf("expected PENDING/CREDIT_UNCERTAIN, got %+v", r1)
		}
		_, _ = rec.RecoverTxn(ctx, "TXN-CU1", "BANK05")
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 200 {
			t.Fatalf("limit must remain held on status check error, got %d", nd)
		}
		credStatus = "APPLIED"
		_, _ = rec.RecoverTxn(ctx, "TXN-CU1", "BANK05")
		t1, _ := kdb.GetTxn(ctx, "TXN-CU1")
		if t1.State != StateSuccess {
			t.Fatalf("expected SUCCESS, got %s", t1.State)
		}

		// Txn C2: credit timeout -> status NOT_FOUND -> REVERSE_SENT -> REVERSED
		credStatus = "ERROR"
		_ = proc.HandlePay(ctx, sampleReq("TXN-CU2", 200), "dc-sg", 0)
		credStatus = "NOT_FOUND"
		_, _ = rec.RecoverTxn(ctx, "TXN-CU2", "BANK05")
		t2, _ := kdb.GetTxn(ctx, "TXN-CU2")
		if t2.State != StateReversed {
			t.Fatalf("expected REVERSED, got %s", t2.State)
		}
		if nd, _ := kdb.GetNetDebit(ctx, "BANK05"); nd != 200 {
			t.Fatalf("expected nd=200 (only TXN-CU1), got %d", nd)
		}
	})

	t.Run("NOT_OWNER and multi-writer direct credit", func(t *testing.T) {
		bank := &fakeBankClient{
			debitFn:  func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
			creditFn: func(string, string) (bankclient.OpResult, error) { return bankclient.OpResult{Result: "APPROVED"}, nil },
		}
		proc, _, kdb := setupTestProcessor(t, config.ModeSingleWriter, bank)
		notOwn := proc.HandlePay(ctx, PayRequest{
			TxnID: "TXN-NO", RemitterBank: "BANK10", RemitterAccount: "A1",
			BeneficiaryBank: "BANK05", BeneficiaryAccount: "A2", AmountMinor: 100,
		}, "dc-han", 0)
		if notOwn.Status != APIStatusFailed || notOwn.Code != CodeNotOwner {
			t.Fatalf("expected NOT_OWNER, got %+v", notOwn)
		}

		// Switch to multi-writer and process locally with direct beneficiary credit
		if err := proc.SetMode(ctx, config.ModeMultiWriter, []string{"BANK05", "BANK10"}); err != nil {
			t.Fatal(err)
		}
		mwResp := proc.HandlePay(ctx, sampleReq("TXN-MW", 150), "dc-sg", 0)
		if mwResp.Status != APIStatusSuccess {
			t.Fatalf("expected multi-writer SUCCESS, got %+v", mwResp)
		}
		if ndBen, _ := kdb.GetNetDebit(ctx, "BANK10"); ndBen != -150 {
			t.Fatalf("expected direct credit nd:BANK10 = -150, got %d", ndBen)
		}
	})
}

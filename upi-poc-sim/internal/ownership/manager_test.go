package ownership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
)

// mockZK implements an in-memory ZooKeeper server for unit testing election, CAS, leases, and fencing.
type mockZK struct {
	mu       sync.Mutex
	nodes    map[string]mockNode
	seq      int64
	watches  map[string][]chan zk.Event
	children map[string][]chan zk.Event
}

type mockNode struct {
	data    []byte
	version int32
	flags   int32
}

func newMockZK() *mockZK {
	return &mockZK{
		nodes:    make(map[string]mockNode),
		watches:  make(map[string][]chan zk.Event),
		children: make(map[string][]chan zk.Event),
	}
}

func (z *mockZK) Create(p string, data []byte, flags int32, _ []zk.ACL) (string, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	actual := p
	if flags&zk.FlagSequence != 0 {
		z.seq++
		actual = fmt.Sprintf("%s%010d", p, z.seq)
	}
	if _, exists := z.nodes[actual]; exists {
		return "", zk.ErrNodeExists
	}
	cp := append([]byte(nil), data...)
	z.nodes[actual] = mockNode{data: cp, version: 0, flags: flags}
	z.notifyWatch(actual, zk.EventNodeCreated)
	z.notifyChildren(path.Dir(actual))
	return actual, nil
}

func (z *mockZK) Get(p string) ([]byte, *zk.Stat, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	n, ok := z.nodes[p]
	if !ok {
		return nil, nil, zk.ErrNoNode
	}
	return append([]byte(nil), n.data...), &zk.Stat{Version: n.version}, nil
}

func (z *mockZK) GetW(p string) ([]byte, *zk.Stat, <-chan zk.Event, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	n, ok := z.nodes[p]
	if !ok {
		return nil, nil, nil, zk.ErrNoNode
	}
	ch := make(chan zk.Event, 1)
	z.watches[p] = append(z.watches[p], ch)
	return append([]byte(nil), n.data...), &zk.Stat{Version: n.version}, ch, nil
}

func (z *mockZK) Set(p string, data []byte, version int32) (*zk.Stat, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	n, ok := z.nodes[p]
	if !ok {
		return nil, zk.ErrNoNode
	}
	if version != -1 && n.version != version {
		return nil, zk.ErrBadVersion
	}
	n.data = append([]byte(nil), data...)
	n.version++
	z.nodes[p] = n
	z.notifyWatch(p, zk.EventNodeDataChanged)
	return &zk.Stat{Version: n.version}, nil
}

func (z *mockZK) Delete(p string, version int32) error {
	z.mu.Lock()
	defer z.mu.Unlock()
	n, ok := z.nodes[p]
	if !ok {
		return zk.ErrNoNode
	}
	if version != -1 && n.version != version {
		return zk.ErrBadVersion
	}
	delete(z.nodes, p)
	z.notifyWatch(p, zk.EventNodeDeleted)
	z.notifyChildren(path.Dir(p))
	return nil
}

func (z *mockZK) Exists(p string) (bool, *zk.Stat, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	n, ok := z.nodes[p]
	if !ok {
		return false, nil, nil
	}
	return true, &zk.Stat{Version: n.version}, nil
}

func (z *mockZK) ExistsW(p string) (bool, *zk.Stat, <-chan zk.Event, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	ch := make(chan zk.Event, 1)
	z.watches[p] = append(z.watches[p], ch)
	n, ok := z.nodes[p]
	if !ok {
		return false, nil, ch, nil
	}
	return true, &zk.Stat{Version: n.version}, ch, nil
}

func (z *mockZK) Children(p string) ([]string, *zk.Stat, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	var out []string
	prefix := p + "/"
	for k := range z.nodes {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix && path.Dir(k) == p {
			out = append(out, path.Base(k))
		}
	}
	return out, &zk.Stat{}, nil
}

func (z *mockZK) ChildrenW(p string) ([]string, *zk.Stat, <-chan zk.Event, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	var out []string
	prefix := p + "/"
	for k := range z.nodes {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix && path.Dir(k) == p {
			out = append(out, path.Base(k))
		}
	}
	ch := make(chan zk.Event, 1)
	z.children[p] = append(z.children[p], ch)
	return out, &zk.Stat{}, ch, nil
}

func (z *mockZK) Close() {}

func (z *mockZK) notifyWatch(p string, evType zk.EventType) {
	for _, ch := range z.watches[p] {
		select {
		case ch <- zk.Event{Type: evType, Path: p}:
		default:
		}
	}
	delete(z.watches, p)
}

func (z *mockZK) notifyChildren(parent string) {
	for _, ch := range z.children[parent] {
		select {
		case ch <- zk.Event{Type: zk.EventNodeChildrenChanged, Path: parent}:
		default:
		}
	}
	delete(z.children, parent)
}

type fakeKeyDB struct {
	mu     sync.Mutex
	epochs map[string]int64
	caps   map[string]int64
}

func newFakeKeyDB() *fakeKeyDB {
	return &fakeKeyDB{epochs: map[string]int64{}, caps: map[string]int64{}}
}

func (f *fakeKeyDB) Reserve(context.Context, keydb.ReserveParams) (keydb.ScriptOutcome, error) {
	return keydb.ScriptOutcome{}, nil
}
func (f *fakeKeyDB) Transition(context.Context, keydb.TransitionParams) (keydb.ScriptOutcome, error) {
	return keydb.ScriptOutcome{}, nil
}
func (f *fakeKeyDB) Release(context.Context, keydb.ReleaseParams) (keydb.ScriptOutcome, error) {
	return keydb.ScriptOutcome{}, nil
}
func (f *fakeKeyDB) ApplyCredit(context.Context, keydb.ApplyCreditParams) (keydb.ScriptOutcome, error) {
	return keydb.ScriptOutcome{}, nil
}
func (f *fakeKeyDB) Wait(context.Context, int, time.Duration) (int64, error) { return 0, nil }
func (f *fakeKeyDB) GetTxn(context.Context, string) (*keydb.TxnRecord, error) {
	return nil, nil
}
func (f *fakeKeyDB) InflightStuck(context.Context, string, int64, int64) ([]string, error) {
	return nil, nil
}
func (f *fakeKeyDB) InflightIDs(context.Context, string) ([]string, error) { return nil, nil }
func (f *fakeKeyDB) RemoveInflight(context.Context, string, string) error  { return nil }
func (f *fakeKeyDB) SetEpoch(_ context.Context, bank string, ep int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.epochs[bank] = ep
	return nil
}
func (f *fakeKeyDB) SetCap(_ context.Context, bank string, capMinor int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.caps[bank] = capMinor
	return nil
}
func (f *fakeKeyDB) GetNetDebit(context.Context, string) (int64, error) { return 0, nil }
func (f *fakeKeyDB) GetEpoch(_ context.Context, bank string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.epochs[bank], nil
}

func TestLeaderElectionRecipe(t *testing.T) {
	children := []string{"n_0000000012", "n_0000000005", "n_0000000009"}
	isLeader, pred, err := FindLeaderAndPredecessor(children, "n_0000000005")
	if err != nil || !isLeader || pred != "" {
		t.Fatalf("expected lowest node to be leader, got leader=%v pred=%q err=%v", isLeader, pred, err)
	}

	isLeader, pred, err = FindLeaderAndPredecessor(children, "n_0000000009")
	if err != nil || isLeader || pred != "n_0000000005" {
		t.Fatalf("expected pred=n_0000000005, got leader=%v pred=%q err=%v", isLeader, pred, err)
	}

	isLeader, pred, err = FindLeaderAndPredecessor(children, "n_0000000012")
	if err != nil || isLeader || pred != "n_0000000009" {
		t.Fatalf("expected pred=n_0000000009, got leader=%v pred=%q err=%v", isLeader, pred, err)
	}
}

func TestSelfFencingAndTakeoverWithReconcile(t *testing.T) {
	zkSrv := newMockZK()
	homeMap := &config.HomeDCMap{
		DCs: []string{"dc-sg", "dc-han"},
		Banks: map[string]config.BankHomeConfig{
			"BANK05": {HomeDC: "dc-han", StandbyDC: "dc-sg", CapMinor: 1000},
		},
	}
	kdbSG := newFakeKeyDB()
	kdbHAN := newFakeKeyDB()

	if err := InitClusterOwnership(context.Background(), zkSrv, homeMap, map[string]keydb.Store{
		"dc-sg":  kdbSG,
		"dc-han": kdbHAN,
	}); err != nil {
		t.Fatalf("init ownership: %v", err)
	}

	// Verify CAS version conflict handling
	raw, stat, err := zkSrv.Get("/upi/owners/BANK05")
	if err != nil {
		t.Fatal(err)
	}
	var rec OwnerRecord
	_ = json.Unmarshal(raw, &rec)
	if rec.DC != "dc-han" || rec.Epoch != 1 {
		t.Fatalf("unexpected initial owner: %+v", rec)
	}
	if _, err := zkSrv.Set("/upi/owners/BANK05", raw, stat.Version+1); !errors.Is(err, zk.ErrBadVersion) {
		t.Fatalf("expected ErrBadVersion on stale CAS, got %v", err)
	}

	dial := func([]string, time.Duration) (ZKConn, <-chan zk.Event, error) {
		ch := make(chan zk.Event, 4)
		ch <- zk.Event{Type: zk.EventSession, State: zk.StateHasSession}
		return zkSrv, ch, nil
	}

	recovered := false
	rewound := false
	mgrSG := NewManager(ManagerConfig{
		DCID:           "dc-sg",
		InstanceID:     "pu-sg-1",
		ZKServers:      []string{"zk:2181"},
		SessionTimeout: 200 * time.Millisecond,
		LeaseGrace:     20 * time.Millisecond,
		SafetyMargin:   300,
		ReplayWindow:   5 * time.Minute,
		HomeMap:        homeMap,
		KeyDB:          kdbSG,
		Dial:           dial,
		Hooks: TakeoverHooks{
			RecoverBank: func(context.Context, string) error {
				recovered = true
				return nil
			},
			RewindCreditReplay: func(context.Context, string, time.Time) error {
				rewound = true
				return nil
			},
		},
	})
	mgrHAN := NewManager(ManagerConfig{
		DCID:           "dc-han",
		InstanceID:     "pu-han-1",
		ZKServers:      []string{"zk:2181"},
		SessionTimeout: 200 * time.Millisecond,
		LeaseGrace:     20 * time.Millisecond,
		SafetyMargin:   300,
		ReplayWindow:   5 * time.Minute,
		HomeMap:        homeMap,
		KeyDB:          kdbHAN,
		Dial:           dial,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := mgrHAN.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer mgrHAN.Close()
	if err := mgrSG.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer mgrSG.Close()

	// HAN owns BANK05 initially
	ep, owner, reason, ok := mgrHAN.CheckOwner("BANK05")
	if !ok || ep != 1 || owner != "dc-han" || reason != "" {
		t.Fatalf("expected HAN active owner, got ok=%v ep=%d owner=%s reason=%s", ok, ep, owner, reason)
	}

	// Self-fencing on SUSPENDED
	mgrHAN.OnSessionState(ctx, zk.StateDisconnected)
	_, _, reason, ok = mgrHAN.CheckOwner("BANK05")
	if ok || reason != "zk_suspended" {
		t.Fatalf("expected zk_suspended fence, got ok=%v reason=%s", ok, reason)
	}

	// Self-fencing on LOST clears cache
	mgrHAN.OnSessionState(ctx, zk.StateExpired)
	if len(mgrHAN.OwnedBanks()) != 0 {
		t.Fatalf("expected empty owned cache on LOST, got %v", mgrHAN.OwnedBanks())
	}

	// Simulate lease expiry of dc-han and takeover on dc-sg
	_ = zkSrv.Delete("/upi/leases/BANK05", -1)
	next, err := mgrSG.Takeover(ctx, "BANK05")
	if err != nil {
		t.Fatalf("takeover failed: %v", err)
	}
	if next.DC != "dc-sg" || next.Epoch != 2 {
		t.Fatalf("expected dc-sg epoch 2, got %+v", next)
	}
	if !recovered || !rewound {
		t.Fatalf("expected recovery and credit rewind hooks to run (recovered=%v rewound=%v)", recovered, rewound)
	}
	if kdbSG.caps["BANK05"] != 700 {
		t.Fatalf("expected temp cap 700, got %d", kdbSG.caps["BANK05"])
	}
	if kdbSG.epochs["BANK05"] != 2 {
		t.Fatalf("expected keydb epoch 2, got %d", kdbSG.epochs["BANK05"])
	}

	// Reconcile restores full capMinor
	if err := mgrSG.Reconcile(ctx, "BANK05"); err != nil {
		t.Fatal(err)
	}
	if kdbSG.caps["BANK05"] != 1000 {
		t.Fatalf("expected restored cap 1000, got %d", kdbSG.caps["BANK05"])
	}
}

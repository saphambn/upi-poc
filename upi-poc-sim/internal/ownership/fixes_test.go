package ownership

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
)

func fixtureHomeMap() *config.HomeDCMap {
	return &config.HomeDCMap{
		DCs: []string{"dc-sg", "dc-han"},
		Banks: map[string]config.BankHomeConfig{
			"BANK05": {HomeDC: "dc-han", StandbyDC: "dc-sg", CapMinor: 1000},
		},
	}
}

func startManager(t *testing.T, ctx context.Context, zkSrv *mockZK, dc string, kdb keydb.Store, refresh time.Duration, hooks TakeoverHooks) *Manager {
	t.Helper()
	m := NewManager(ManagerConfig{
		DCID:                 dc,
		InstanceID:           "pu-" + dc,
		ZKServers:            []string{"zk:2181"},
		SessionTimeout:       200 * time.Millisecond,
		LeaseGrace:           20 * time.Millisecond,
		SafetyMargin:         300,
		ReplayWindow:         time.Minute,
		HomeMap:              fixtureHomeMap(),
		KeyDB:                kdb,
		OwnerRefreshInterval: refresh,
		Hooks:                hooks,
		Dial: func([]string, time.Duration) (ZKConn, <-chan zk.Event, error) {
			ch := make(chan zk.Event, 4)
			ch <- zk.Event{Type: zk.EventSession, State: zk.StateHasSession}
			return zkSrv, ch, nil
		},
	})
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func initOwnership(t *testing.T, zkSrv *mockZK) {
	t.Helper()
	if err := InitClusterOwnership(context.Background(), zkSrv, fixtureHomeMap(), map[string]keydb.Store{
		"dc-sg": newFakeKeyDB(), "dc-han": newFakeKeyDB(),
	}); err != nil {
		t.Fatal(err)
	}
}

// During takeover the recovery hook must be able to act with the new epoch while new transactions
// are still refused; afterwards the bank is served normally.
func TestTakeoverRecoveryEpochBeforeServing(t *testing.T) {
	zkSrv := newMockZK()
	initOwnership(t, zkSrv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mgr *Manager
	var hookEpoch int64
	var hookRecoveryOK, hookServing bool
	mgr = startManager(t, ctx, zkSrv, "dc-sg", newFakeKeyDB(), time.Hour, TakeoverHooks{
		RecoverBank: func(_ context.Context, bank string) error {
			hookEpoch, hookRecoveryOK = mgr.RecoveryEpoch(bank)
			_, _, _, hookServing = mgr.CheckOwner(bank)
			return nil
		},
	})

	if _, err := mgr.Takeover(ctx, "BANK05"); err != nil {
		t.Fatal(err)
	}
	if !hookRecoveryOK || hookEpoch != 2 {
		t.Fatalf("recovery during takeover: want epoch 2 allowed, got epoch=%d ok=%v", hookEpoch, hookRecoveryOK)
	}
	if hookServing {
		t.Fatal("CheckOwner allowed new transactions before the takeover finished")
	}
	if ep, _, _, ok := mgr.CheckOwner("BANK05"); !ok || ep != 2 {
		t.Fatalf("after takeover: want serving epoch 2, got ep=%d ok=%v", ep, ok)
	}
}

// A takeover elsewhere changes /upi/owners/{bank} with Set (no child event). The previous owner,
// still connected, must learn it from the data watch — not from a periodic poll — and drop its lease.
func TestOwnerChangeSeenThroughDataWatch(t *testing.T) {
	zkSrv := newMockZK()
	initOwnership(t, zkSrv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	han := startManager(t, ctx, zkSrv, "dc-han", newFakeKeyDB(), time.Hour, TakeoverHooks{})
	if _, _, _, ok := han.CheckOwner("BANK05"); !ok {
		t.Fatal("dc-han should own BANK05 initially")
	}
	waitFor(t, func() bool { d, _, err := zkSrv.Get("/upi/leases/BANK05"); return err == nil && string(d) == "dc-han" })

	if _, err := zkSrv.Set("/upi/owners/BANK05", []byte(`{"dc":"dc-sg","epoch":2}`), -1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		ep, owner, reason, ok := han.CheckOwner("BANK05")
		return !ok && reason == "not_owner" && owner == "dc-sg" && ep == 2
	})
	waitFor(t, func() bool { _, _, err := zkSrv.Get("/upi/leases/BANK05"); return errors.Is(err, zk.ErrNoNode) })
}

// A DC must never delete or overwrite a lease held by another DC, even with a stale cache.
func TestLeaseOfAnotherDCIsNeverTaken(t *testing.T) {
	zkSrv := newMockZK()
	initOwnership(t, zkSrv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sg := startManager(t, ctx, zkSrv, "dc-sg", newFakeKeyDB(), time.Hour, TakeoverHooks{})

	if _, err := zkSrv.Create("/upi/leases/BANK05", []byte("dc-han"), zk.FlagEphemeral, nil); err != nil && !errors.Is(err, zk.ErrNodeExists) {
		t.Fatal(err)
	}

	// Stale cache: dc-sg believes it owns BANK05.
	sg.mu.Lock()
	sg.owners["BANK05"] = OwnerRecord{DC: "dc-sg", Epoch: 2}
	sg.mu.Unlock()
	if err := sg.ensureLease(zkSrv, "BANK05"); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("want ErrLeaseConflict, got %v", err)
	}
	assertLeaseHolder(t, zkSrv, "dc-han")

	// Fresh cache after losing the bank: releasing must not delete dc-han's lease.
	sg.mu.Lock()
	sg.owners["BANK05"] = OwnerRecord{DC: "dc-han", Epoch: 3}
	sg.heldLeases["BANK05"] = true
	sg.mu.Unlock()
	_ = sg.syncLeases(zkSrv)
	assertLeaseHolder(t, zkSrv, "dc-han")
	sg.mu.RLock()
	held := sg.heldLeases["BANK05"]
	sg.mu.RUnlock()
	if held {
		t.Fatal("dc-sg should forget the lease it no longer owns")
	}
}

func assertLeaseHolder(t *testing.T, zkSrv *mockZK, want string) {
	t.Helper()
	d, _, err := zkSrv.Get("/upi/leases/BANK05")
	if err != nil || string(d) != want {
		t.Fatalf("lease holder: want %s, got %q (err %v)", want, d, err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met within 2s")
}

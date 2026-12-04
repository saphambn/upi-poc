package ownership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

const (
	zkRoot     = "/upi"
	zkOwners   = "/upi/owners"
	zkLeases   = "/upi/leases"
	zkElection = "/upi/election"
)

// OwnerRecord is stored as JSON in /upi/owners/{bank}.
type OwnerRecord struct {
	DC    string `json:"dc"`
	Epoch int64  `json:"epoch"`
}

// FencingState reflects ZooKeeper session health and self-fencing status.
type FencingState string

const (
	FencingActive    FencingState = "ACTIVE"
	FencingSuspended FencingState = "SUSPENDED"
	FencingLost      FencingState = "LOST"
)

// BankOwnershipView is the current cached and live ownership info for admin/metrics.
type BankOwnershipView struct {
	Bank            string `json:"bank"`
	OwnerDC         string `json:"ownerDc"`
	Epoch           int64  `json:"epoch"`
	OwnedByMe       bool   `json:"ownedByMe"`
	TempLimitActive bool   `json:"tempLimitActive"`
	ActiveCapMinor  int64  `json:"activeCapMinor"`
	BaseCapMinor    int64  `json:"baseCapMinor"`
}

// ZKConn abstracts *zk.Conn for deterministic unit testing.
type ZKConn interface {
	Create(path string, data []byte, flags int32, acl []zk.ACL) (string, error)
	Get(path string) ([]byte, *zk.Stat, error)
	GetW(path string) ([]byte, *zk.Stat, <-chan zk.Event, error)
	Set(path string, data []byte, version int32) (*zk.Stat, error)
	Delete(path string, version int32) error
	Exists(path string) (bool, *zk.Stat, error)
	ExistsW(path string) (bool, *zk.Stat, <-chan zk.Event, error)
	Children(path string) ([]string, *zk.Stat, error)
	ChildrenW(path string) ([]string, *zk.Stat, <-chan zk.Event, error)
	Close()
}

type zkConnAdapter struct {
	conn *zk.Conn
}

func (a *zkConnAdapter) Create(p string, d []byte, f int32, acl []zk.ACL) (string, error) {
	return a.conn.Create(p, d, f, acl)
}
func (a *zkConnAdapter) Get(p string) ([]byte, *zk.Stat, error) { return a.conn.Get(p) }
func (a *zkConnAdapter) GetW(p string) ([]byte, *zk.Stat, <-chan zk.Event, error) {
	return a.conn.GetW(p)
}
func (a *zkConnAdapter) Set(p string, d []byte, v int32) (*zk.Stat, error) {
	return a.conn.Set(p, d, v)
}
func (a *zkConnAdapter) Delete(p string, v int32) error          { return a.conn.Delete(p, v) }
func (a *zkConnAdapter) Exists(p string) (bool, *zk.Stat, error) { return a.conn.Exists(p) }
func (a *zkConnAdapter) ExistsW(p string) (bool, *zk.Stat, <-chan zk.Event, error) {
	return a.conn.ExistsW(p)
}
func (a *zkConnAdapter) Children(p string) ([]string, *zk.Stat, error) { return a.conn.Children(p) }
func (a *zkConnAdapter) ChildrenW(p string) ([]string, *zk.Stat, <-chan zk.Event, error) {
	return a.conn.ChildrenW(p)
}
func (a *zkConnAdapter) Close() { a.conn.Close() }

// DialFunc creates a ZKConn and returns its session event channel.
type DialFunc func(servers []string, sessionTimeout time.Duration) (ZKConn, <-chan zk.Event, error)

// DefaultDial connects to a real ZooKeeper ensemble.
func DefaultDial(servers []string, sessionTimeout time.Duration) (ZKConn, <-chan zk.Event, error) {
	conn, evCh, err := zk.Connect(servers, sessionTimeout)
	if err != nil {
		return nil, nil, err
	}
	return &zkConnAdapter{conn: conn}, evCh, nil
}

// TakeoverHooks allows pu-service to trigger recovery and credit replay on takeover.
type TakeoverHooks struct {
	RecoverBank        func(ctx context.Context, bank string) error
	RewindCreditReplay func(ctx context.Context, bank string, since time.Time) error
}

// Manager manages ZooKeeper leader election, ephemeral leases, owner cache, self-fencing, and takeover.
type Manager struct {
	dcID           string
	instanceID     string
	servers        []string
	sessionTimeout time.Duration
	leaseGrace     time.Duration
	safetyMargin   int64
	replayWindow   time.Duration
	autoTakeover   bool
	homeMap        *config.HomeDCMap
	kdb            keydb.Store
	metrics        *telemetry.PUMetrics
	dial           DialFunc
	hooks          TakeoverHooks

	mu               sync.RWMutex
	conn             ZKConn
	fencingState     FencingState
	isLeader         bool
	owners           map[string]OwnerRecord
	baseCaps         map[string]int64
	activeCaps       map[string]int64
	tempLimitActive  map[string]bool
	leaseAbsentSince map[string]time.Time
	lastTakeoverMs   map[string]int64
	heldLeases       map[string]bool
	forcedDownUntil  time.Time
	// takeoverEpoch marks banks with a takeover in progress on this DC (value: new epoch once the
	// owner znode CAS succeeded, 0 before). While set, CheckOwner refuses new transactions for the
	// bank (Spec step 6: accept only after recovery and lease), but RecoveryEpoch lets the takeover's
	// recovery sweep act with the new epoch. A takeover that fails after the CAS leaves the entry in
	// place so the bank stays fenced on this DC until the operator retries.
	takeoverEpoch map[string]int64

	ownerRefreshInterval time.Duration

	stopOnce sync.Once
	stopCh   chan struct{}
}

// ManagerConfig holds dependencies to construct Manager.
type ManagerConfig struct {
	DCID           string
	InstanceID     string
	ZKServers      []string
	SessionTimeout time.Duration
	LeaseGrace     time.Duration
	SafetyMargin   int64
	ReplayWindow   time.Duration
	AutoTakeover   bool
	HomeMap        *config.HomeDCMap
	KeyDB          keydb.Store
	Metrics        *telemetry.PUMetrics
	Dial           DialFunc
	Hooks          TakeoverHooks
	// OwnerRefreshInterval is the safety-net period for re-reading all owner znodes (default 5s),
	// in addition to per-bank data watches.
	OwnerRefreshInterval time.Duration
}

// ErrLeaseConflict is returned when /upi/leases/{bank} is held by another DC.
var ErrLeaseConflict = errors.New("lease held by another DC")

// NewManager creates an ownership Manager.
func NewManager(cfg ManagerConfig) *Manager {
	dial := cfg.Dial
	if dial == nil {
		dial = DefaultDial
	}
	refresh := cfg.OwnerRefreshInterval
	if refresh <= 0 {
		refresh = 5 * time.Second
	}
	baseCaps := make(map[string]int64, len(cfg.HomeMap.Banks))
	activeCaps := make(map[string]int64, len(cfg.HomeMap.Banks))
	for bank, b := range cfg.HomeMap.Banks {
		baseCaps[bank] = b.CapMinor
		activeCaps[bank] = b.CapMinor
	}
	return &Manager{
		dcID:             cfg.DCID,
		instanceID:       cfg.InstanceID,
		servers:          cfg.ZKServers,
		sessionTimeout:   cfg.SessionTimeout,
		leaseGrace:       cfg.LeaseGrace,
		safetyMargin:     cfg.SafetyMargin,
		replayWindow:     cfg.ReplayWindow,
		autoTakeover:     cfg.AutoTakeover,
		homeMap:          cfg.HomeMap,
		kdb:              cfg.KeyDB,
		metrics:          cfg.Metrics,
		dial:             dial,
		hooks:            cfg.Hooks,
		fencingState:     FencingSuspended,
		owners:           make(map[string]OwnerRecord),
		baseCaps:         baseCaps,
		activeCaps:       activeCaps,
		tempLimitActive:  make(map[string]bool),
		leaseAbsentSince: make(map[string]time.Time),
		lastTakeoverMs:   make(map[string]int64),
		heldLeases:       make(map[string]bool),
		takeoverEpoch:    make(map[string]int64),
		stopCh:           make(chan struct{}),

		ownerRefreshInterval: refresh,
	}
}

// Start connects to ZooKeeper, initializes paths, runs election and watch loops.
func (m *Manager) Start(ctx context.Context) error {
	if err := m.connectAndSync(ctx); err != nil {
		return err
	}
	go m.sessionLoop(ctx)
	return nil
}

// Close shuts down the ZooKeeper session and background loops.
func (m *Manager) Close() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		m.mu.Lock()
		c := m.conn
		m.conn = nil
		m.mu.Unlock()
		if c != nil {
			c.Close()
		}
	})
}

func (m *Manager) connectAndSync(ctx context.Context) error {
	conn, evCh, err := m.dial(m.servers, m.sessionTimeout)
	if err != nil {
		return fmt.Errorf("dial zookeeper: %w", err)
	}

	// Wait briefly for initial session establishment.
	deadline := time.NewTimer(m.sessionTimeout)
	defer deadline.Stop()
	connected := false
	for !connected {
		select {
		case <-ctx.Done():
			conn.Close()
			return ctx.Err()
		case <-deadline.C:
			conn.Close()
			return fmt.Errorf("zookeeper initial session timeout after %s", m.sessionTimeout)
		case ev, ok := <-evCh:
			if !ok {
				conn.Close()
				return fmt.Errorf("zookeeper event channel closed before session")
			}
			if ev.State == zk.StateHasSession {
				connected = true
			}
		}
	}

	m.mu.Lock()
	if m.conn != nil {
		m.conn.Close()
	}
	m.conn = conn
	m.fencingState = FencingActive
	m.mu.Unlock()

	if err := ensureBasePaths(conn, m.dcID); err != nil {
		return err
	}
	if err := m.RefreshOwners(ctx); err != nil {
		return err
	}
	go m.handleEvents(ctx, evCh)
	go m.electionLoop(ctx, conn)
	go m.watchOwnersLoop(ctx, conn)
	return nil
}

func (m *Manager) handleEvents(ctx context.Context, evCh <-chan zk.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case ev, ok := <-evCh:
			if !ok {
				return
			}
			if ev.Type == zk.EventSession {
				m.OnSessionState(ctx, ev.State)
			}
		}
	}
}

// OnSessionState maps ZooKeeper session states to self-fencing state transitions.
// Exposed for unit testing.
func (m *Manager) OnSessionState(ctx context.Context, state zk.State) {
	m.mu.Lock()
	switch state {
	case zk.StateDisconnected:
		m.fencingState = FencingSuspended
		m.mu.Unlock()
		return
	case zk.StateExpired:
		m.fencingState = FencingLost
		m.isLeader = false
		m.owners = make(map[string]OwnerRecord)
		m.heldLeases = make(map[string]bool)
		m.mu.Unlock()
		return
	case zk.StateHasSession:
		if time.Now().Before(m.forcedDownUntil) {
			m.fencingState = FencingSuspended
			m.mu.Unlock()
			return
		}
		m.fencingState = FencingActive
		m.mu.Unlock()
		_ = m.RefreshOwners(ctx)
		return
	default:
		m.mu.Unlock()
	}
}

func (m *Manager) sessionLoop(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.mu.RLock()
			state := m.fencingState
			until := m.forcedDownUntil
			m.mu.RUnlock()
			if state == FencingLost && time.Now().After(until) {
				_ = m.connectAndSync(ctx)
			}
		}
	}
}

// InjectDisconnect simulates/forces a ZooKeeper disconnection for duration to test self-fencing.
func (m *Manager) InjectDisconnect(ctx context.Context, duration time.Duration) {
	m.mu.Lock()
	m.forcedDownUntil = time.Now().Add(duration)
	m.fencingState = FencingSuspended
	oldConn := m.conn
	m.conn = nil
	m.isLeader = false
	m.heldLeases = make(map[string]bool)
	m.mu.Unlock()

	if oldConn != nil {
		oldConn.Close()
	}

	go func() {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-timer.C:
			m.mu.Lock()
			m.forcedDownUntil = time.Time{}
			m.mu.Unlock()
			_ = m.connectAndSync(ctx)
		}
	}()
}

// Fencing returns the current self-fencing state.
func (m *Manager) Fencing() FencingState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if time.Now().Before(m.forcedDownUntil) {
		return FencingSuspended
	}
	return m.fencingState
}

// IsLeader returns true when this PU currently holds the site ownership manager role.
func (m *Manager) IsLeader() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.isLeader
}

// CheckOwner verifies whether this site owns bank and is allowed to accept new transactions.
// Returns (epoch, ownerDC, reason, allowed). Reason is "" when allowed, otherwise "zk_suspended" or "not_owner".
func (m *Manager) CheckOwner(bank string) (int64, string, string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	rec, ok := m.owners[bank]
	if !ok {
		return 0, "", "not_owner", false
	}
	if time.Now().Before(m.forcedDownUntil) || m.fencingState == FencingSuspended {
		if rec.DC == m.dcID {
			return rec.Epoch, rec.DC, "zk_suspended", false
		}
		return rec.Epoch, rec.DC, "not_owner", false
	}
	if m.fencingState == FencingLost {
		return 0, "", "not_owner", false
	}
	if rec.DC != m.dcID {
		return rec.Epoch, rec.DC, "not_owner", false
	}
	if _, inTakeover := m.takeoverEpoch[bank]; inTakeover {
		return rec.Epoch, rec.DC, "not_owner", false
	}
	return rec.Epoch, rec.DC, "", true
}

// RecoveryEpoch returns the epoch recovery may use to drive bank's in-flight transactions.
// It is allowed when this DC is the active owner, or while this DC's takeover of bank is between
// the owner CAS and lease creation (Spec step 5 runs before the cache starts serving in step 6).
func (m *Manager) RecoveryEpoch(bank string) (int64, bool) {
	m.mu.RLock()
	ep, inTakeover := m.takeoverEpoch[bank]
	fencing := m.fencingState
	forced := time.Now().Before(m.forcedDownUntil)
	m.mu.RUnlock()
	if inTakeover && ep > 0 && fencing == FencingActive && !forced {
		return ep, true
	}
	ep, _, _, ok := m.CheckOwner(bank)
	return ep, ok
}

// EpochFor returns the cached epoch and owner DC for bank (used even in multi-writer/in-flight checks).
func (m *Manager) EpochFor(bank string) (int64, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec := m.owners[bank]
	return rec.Epoch, rec.DC
}

// OwnedBanks returns all banks currently owned by this DC.
func (m *Manager) OwnedBanks() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []string
	for bank, rec := range m.owners {
		if rec.DC == m.dcID {
			out = append(out, bank)
		}
	}
	sort.Strings(out)
	return out
}

// View returns sorted ownership state for all banks in home_dc_map.
func (m *Manager) View() []BankOwnershipView {
	m.mu.RLock()
	defer m.mu.RUnlock()
	banks := make([]string, 0, len(m.homeMap.Banks))
	for bank := range m.homeMap.Banks {
		banks = append(banks, bank)
	}
	sort.Strings(banks)

	out := make([]BankOwnershipView, 0, len(banks))
	for _, b := range banks {
		rec := m.owners[b]
		out = append(out, BankOwnershipView{
			Bank:            b,
			OwnerDC:         rec.DC,
			Epoch:           rec.Epoch,
			OwnedByMe:       rec.DC == m.dcID && m.fencingState == FencingActive,
			TempLimitActive: m.tempLimitActive[b],
			ActiveCapMinor:  m.activeCaps[b],
			BaseCapMinor:    m.baseCaps[b],
		})
	}
	return out
}

// RefreshOwners loads all /upi/owners/{bank} znodes into the local cache.
func (m *Manager) RefreshOwners(ctx context.Context) error {
	m.mu.RLock()
	conn := m.conn
	m.mu.RUnlock()
	if conn == nil {
		return errors.New("zookeeper not connected")
	}

	next := make(map[string]OwnerRecord, len(m.homeMap.Banks))
	for bank := range m.homeMap.Banks {
		p := path.Join(zkOwners, bank)
		raw, _, err := conn.Get(p)
		if errors.Is(err, zk.ErrNoNode) {
			continue
		}
		if err != nil {
			return fmt.Errorf("get owner %s: %w", bank, err)
		}
		var rec OwnerRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return fmt.Errorf("decode owner %s: %w", bank, err)
		}
		next[bank] = rec
		if m.metrics != nil {
			m.metrics.OwnershipEpoch.WithLabelValues(bank, rec.DC).Set(float64(rec.Epoch))
		}
	}

	m.mu.Lock()
	m.owners = next
	leader := m.isLeader
	m.mu.Unlock()

	if leader {
		_ = m.syncLeases(conn)
	}
	return nil
}

// SetBaseLimit updates the base capMinor for bank and pushes to KeyDB (respecting safety margin if active).
func (m *Manager) SetBaseLimit(ctx context.Context, bank string, capMinor int64) error {
	m.mu.Lock()
	m.baseCaps[bank] = capMinor
	effective := capMinor
	if m.tempLimitActive[bank] {
		effective = capMinor - m.safetyMargin
		if effective < 0 {
			effective = 0
		}
	}
	m.activeCaps[bank] = effective
	m.mu.Unlock()

	if m.kdb != nil {
		return m.kdb.SetCap(ctx, bank, effective)
	}
	return nil
}

// Takeover transfers ownership of bank to this DC with epoch fencing, grace wait, temp cap, and recovery.
func (m *Manager) Takeover(ctx context.Context, bank string) (OwnerRecord, error) {
	if _, ok := m.homeMap.Banks[bank]; !ok {
		return OwnerRecord{}, fmt.Errorf("unknown bank %q", bank)
	}
	m.mu.RLock()
	conn := m.conn
	fencing := m.fencingState
	m.mu.RUnlock()
	if conn == nil || fencing != FencingActive {
		return OwnerRecord{}, fmt.Errorf("cannot takeover while zookeeper fencing state is %s", fencing)
	}

	m.mu.Lock()
	if _, busy := m.takeoverEpoch[bank]; busy && m.takeoverEpoch[bank] == 0 {
		m.mu.Unlock()
		return OwnerRecord{}, fmt.Errorf("takeover of %s already in progress", bank)
	}
	m.takeoverEpoch[bank] = 0
	m.mu.Unlock()
	casDone := false
	succeeded := false
	defer func() {
		// Before the CAS nothing changed in ZooKeeper: clear the marker. After a failed post-CAS
		// step keep it so this DC stays fenced for bank until the takeover is retried.
		if succeeded || !casDone {
			m.mu.Lock()
			delete(m.takeoverEpoch, bank)
			m.mu.Unlock()
		}
	}()

	// Step 1: Ensure /upi/leases/{bank} is absent and wait LEASE_GRACE_MS.
	leasePath := path.Join(zkLeases, bank)
	if err := m.waitLeaseExpiredAndGrace(ctx, conn, bank, leasePath); err != nil {
		return OwnerRecord{}, err
	}

	// Step 2: CAS /upi/owners/{bank} -> {dc: myDC, epoch: e+1}
	ownerPath := path.Join(zkOwners, bank)
	raw, stat, err := conn.Get(ownerPath)
	var next OwnerRecord
	if errors.Is(err, zk.ErrNoNode) {
		next = OwnerRecord{DC: m.dcID, Epoch: 1}
		b, _ := json.Marshal(next)
		if _, err := conn.Create(ownerPath, b, 0, zk.WorldACL(zk.PermAll)); err != nil {
			return OwnerRecord{}, fmt.Errorf("create owner znode %s: %w", bank, err)
		}
	} else if err != nil {
		return OwnerRecord{}, fmt.Errorf("read owner znode %s: %w", bank, err)
	} else {
		var cur OwnerRecord
		if err := json.Unmarshal(raw, &cur); err != nil {
			return OwnerRecord{}, fmt.Errorf("decode owner znode %s: %w", bank, err)
		}
		next = OwnerRecord{DC: m.dcID, Epoch: cur.Epoch + 1}
		b, _ := json.Marshal(next)
		if _, err := conn.Set(ownerPath, b, stat.Version); err != nil {
			return OwnerRecord{}, fmt.Errorf("CAS owner znode %s (version %d): %w", bank, stat.Version, err)
		}
	}

	takeoverTime := time.Now()
	casDone = true
	m.mu.Lock()
	m.takeoverEpoch[bank] = next.Epoch
	m.owners[bank] = next // recovery and credit replay see the new owner; CheckOwner still refuses
	m.mu.Unlock()

	// Step 3 & 4: SET epoch:{bank} e+1 and enable temporary cap (cap - SAFETY_MARGIN_MINOR) in local KeyDB.
	m.mu.Lock()
	baseCap := m.baseCaps[bank]
	tempCap := baseCap - m.safetyMargin
	if tempCap < 0 {
		tempCap = 0
	}
	m.tempLimitActive[bank] = true
	m.activeCaps[bank] = tempCap
	m.lastTakeoverMs[bank] = takeoverTime.UnixMilli()
	m.mu.Unlock()

	if m.kdb != nil {
		if err := m.kdb.SetEpoch(ctx, bank, next.Epoch); err != nil {
			return OwnerRecord{}, fmt.Errorf("set epoch in keydb: %w", err)
		}
		if err := m.kdb.SetCap(ctx, bank, tempCap); err != nil {
			return OwnerRecord{}, fmt.Errorf("set temp cap in keydb: %w", err)
		}
	}

	// Step 5: Recover in-flight transactions visible in local KeyDB and rewind credit replay.
	if m.hooks.RecoverBank != nil {
		if err := m.hooks.RecoverBank(ctx, bank); err != nil {
			return OwnerRecord{}, fmt.Errorf("recover bank %s during takeover: %w", bank, err)
		}
	}
	if m.hooks.RewindCreditReplay != nil {
		since := takeoverTime.Add(-m.replayWindow)
		if err := m.hooks.RewindCreditReplay(ctx, bank, since); err != nil {
			return OwnerRecord{}, fmt.Errorf("rewind credit replay %s: %w", bank, err)
		}
	}

	// Step 6: Create lease and update local cache to start serving.
	if err := m.ensureLease(conn, bank); err != nil {
		return OwnerRecord{}, fmt.Errorf("create lease for %s: %w", bank, err)
	}
	m.mu.Lock()
	m.owners[bank] = next
	m.heldLeases[bank] = true
	m.mu.Unlock()
	succeeded = true

	if m.metrics != nil {
		m.metrics.OwnershipEpoch.WithLabelValues(bank, next.DC).Set(float64(next.Epoch))
	}
	return next, nil
}

// Reconcile restores full capMinor for bank after takeover recovery has drained.
func (m *Manager) Reconcile(ctx context.Context, bank string) error {
	if _, ok := m.homeMap.Banks[bank]; !ok {
		return fmt.Errorf("unknown bank %q", bank)
	}
	if m.hooks.RecoverBank != nil {
		if err := m.hooks.RecoverBank(ctx, bank); err != nil {
			return err
		}
	}
	m.mu.Lock()
	baseCap := m.baseCaps[bank]
	m.tempLimitActive[bank] = false
	m.activeCaps[bank] = baseCap
	m.mu.Unlock()

	if m.kdb != nil {
		return m.kdb.SetCap(ctx, bank, baseCap)
	}
	return nil
}

func (m *Manager) waitLeaseExpiredAndGrace(ctx context.Context, conn ZKConn, bank, leasePath string) error {
	for {
		exists, _, ch, err := conn.ExistsW(leasePath)
		if err != nil {
			return fmt.Errorf("check lease %s: %w", leasePath, err)
		}
		if !exists {
			break
		}
		// Check if lease belongs to us already.
		raw, _, gErr := conn.Get(leasePath)
		if gErr == nil && string(raw) == m.dcID {
			return nil
		}
		m.mu.Lock()
		delete(m.leaseAbsentSince, bank)
		m.mu.Unlock()

		waitTimeout := m.sessionTimeout + m.leaseGrace + 2*time.Second
		timer := time.NewTimer(waitTimeout)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			return fmt.Errorf("timed out waiting for lease %s to expire", leasePath)
		case ev := <-ch:
			timer.Stop()
			if ev.Type == zk.EventNodeDeleted {
				m.mu.Lock()
				m.leaseAbsentSince[bank] = time.Now()
				m.mu.Unlock()
			}
		}
	}

	m.mu.Lock()
	absentSince, known := m.leaseAbsentSince[bank]
	if !known {
		absentSince = time.Now()
		m.leaseAbsentSince[bank] = absentSince
	}
	m.mu.Unlock()

	remaining := m.leaseGrace - time.Since(absentSince)
	if remaining > 0 {
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return nil
}

func (m *Manager) electionLoop(ctx context.Context, conn ZKConn) {
	electionParent := path.Join(zkElection, m.dcID)
	myPath, err := conn.Create(electionParent+"/n_", []byte(m.instanceID), zk.FlagEphemeral|zk.FlagSequence, zk.WorldACL(zk.PermAll))
	if err != nil {
		return
	}
	myNode := path.Base(myPath)

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		default:
		}

		children, _, err := conn.Children(electionParent)
		if err != nil {
			return
		}
		isLeader, pred, err := FindLeaderAndPredecessor(children, myNode)
		if err != nil {
			return
		}
		m.mu.Lock()
		m.isLeader = isLeader
		m.mu.Unlock()

		if isLeader {
			_ = m.syncLeases(conn)
			// Keep leader alive until session/watch wakes.
			_, _, ch, err := conn.ChildrenW(electionParent)
			if err != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			case <-ch:
			}
			continue
		}

		predPath := path.Join(electionParent, pred)
		exists, _, watchCh, err := conn.ExistsW(predPath)
		if err != nil || !exists {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-watchCh:
		}
	}
}

// watchOwnersLoop keeps the owner cache in sync with changes other DCs make to /upi/owners/{bank}.
// A takeover changes an existing znode's data with Set, which does not fire a child watch, so every
// bank znode gets its own data watch (re-armed after each event). A periodic full refresh covers
// watches lost across reconnects. All goroutines exit once conn is no longer the active connection.
func (m *Manager) watchOwnersLoop(ctx context.Context, conn ZKConn) {
	for bank := range m.homeMap.Banks {
		go m.watchOwnerNode(ctx, conn, bank)
	}
	ticker := time.NewTicker(m.ownerRefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-ticker.C:
			if !m.isActiveConn(conn) {
				return
			}
			_ = m.RefreshOwners(ctx)
		}
	}
}

func (m *Manager) watchOwnerNode(ctx context.Context, conn ZKConn, bank string) {
	p := path.Join(zkOwners, bank)
	for {
		raw, _, ch, err := conn.GetW(p)
		if errors.Is(err, zk.ErrNoNode) {
			var exists bool
			exists, _, ch, err = conn.ExistsW(p)
			if err == nil && exists {
				continue // created between the two calls: read it with a data watch
			}
		} else if err == nil {
			m.applyOwnerData(conn, bank, raw)
		}
		if err != nil {
			if !m.isActiveConn(conn) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			case <-time.After(time.Second):
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-ch:
		}
		if !m.isActiveConn(conn) {
			return
		}
	}
}

// applyOwnerData updates the cached owner of bank from znode data and, on the leader, releases the
// lease if this DC just lost the bank.
func (m *Manager) applyOwnerData(conn ZKConn, bank string, raw []byte) {
	var rec OwnerRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return
	}
	m.mu.Lock()
	if m.fencingState == FencingLost {
		// Session expired: the cache stays empty until connectAndSync rebuilds it.
		m.mu.Unlock()
		return
	}
	prev, had := m.owners[bank]
	m.owners[bank] = rec
	leader := m.isLeader
	m.mu.Unlock()
	if m.metrics != nil {
		m.metrics.OwnershipEpoch.WithLabelValues(bank, rec.DC).Set(float64(rec.Epoch))
	}
	if leader && had && prev.DC == m.dcID && rec.DC != m.dcID {
		_ = m.syncLeases(conn)
	}
}

func (m *Manager) isActiveConn(conn ZKConn) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.conn == conn
}

func (m *Manager) syncLeases(conn ZKConn) error {
	m.mu.RLock()
	lost := m.fencingState == FencingLost
	m.mu.RUnlock()
	if lost {
		// A DC whose session expired must not (re)create leases from goroutines of the old session.
		return nil
	}
	owned := m.OwnedBanks()
	ownedSet := make(map[string]bool, len(owned))
	var firstErr error
	acquired := make(map[string]bool, len(owned))
	for _, bank := range owned {
		ownedSet[bank] = true
		if err := m.ensureLease(conn, bank); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		acquired[bank] = true
	}
	m.mu.Lock()
	var release []string
	for bank := range m.heldLeases {
		if !ownedSet[bank] {
			delete(m.heldLeases, bank)
			release = append(release, bank)
		}
	}
	for bank := range acquired {
		m.heldLeases[bank] = true
	}
	m.mu.Unlock()
	for _, bank := range release {
		m.releaseLease(conn, bank)
	}
	return firstErr
}

// ensureLease creates /upi/leases/{bank} for this DC. A lease already held by this DC is accepted;
// a lease held by another DC is never deleted or overwritten (ErrLeaseConflict): it disappears on
// its own when that DC's session expires.
func (m *Manager) ensureLease(conn ZKConn, bank string) error {
	leasePath := path.Join(zkLeases, bank)
	for attempt := 0; attempt < 2; attempt++ {
		_, err := conn.Create(leasePath, []byte(m.dcID), zk.FlagEphemeral, zk.WorldACL(zk.PermAll))
		if err == nil {
			return nil
		}
		if !errors.Is(err, zk.ErrNodeExists) {
			return err
		}
		raw, _, gErr := conn.Get(leasePath)
		if errors.Is(gErr, zk.ErrNoNode) {
			continue // expired between Create and Get: try once more
		}
		if gErr != nil {
			return gErr
		}
		if string(raw) == m.dcID {
			return nil
		}
		return fmt.Errorf("%w: %s held by %s", ErrLeaseConflict, leasePath, string(raw))
	}
	return fmt.Errorf("create lease %s: node keeps reappearing", leasePath)
}

// releaseLease deletes /upi/leases/{bank} only if this DC holds it (version-checked).
func (m *Manager) releaseLease(conn ZKConn, bank string) {
	leasePath := path.Join(zkLeases, bank)
	raw, stat, err := conn.Get(leasePath)
	if err != nil || stat == nil || string(raw) != m.dcID {
		return
	}
	_ = conn.Delete(leasePath, stat.Version)
}

// ParseSeq extracts the ZooKeeper sequence number from an ephemeral sequential node name like "n_0000000012".
func ParseSeq(nodeName string) (uint64, error) {
	idx := strings.LastIndex(nodeName, "_")
	if idx < 0 || idx+1 >= len(nodeName) {
		return 0, fmt.Errorf("invalid sequential node name %q", nodeName)
	}
	seq, err := strconv.ParseUint(nodeName[idx+1:], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse sequence in %q: %w", nodeName, err)
	}
	return seq, nil
}

// FindLeaderAndPredecessor implements the ZooKeeper leader election recipe:
// lowest sequence number is leader; otherwise watches immediate predecessor.
func FindLeaderAndPredecessor(children []string, myNode string) (bool, string, error) {
	if len(children) == 0 {
		return false, "", errors.New("no election children")
	}
	type nodeSeq struct {
		name string
		seq  uint64
	}
	list := make([]nodeSeq, 0, len(children))
	for _, ch := range children {
		seq, err := ParseSeq(ch)
		if err != nil {
			continue
		}
		list = append(list, nodeSeq{name: ch, seq: seq})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].seq == list[j].seq {
			return list[i].name < list[j].name
		}
		return list[i].seq < list[j].seq
	})
	if len(list) == 0 {
		return false, "", errors.New("no valid sequential election nodes")
	}
	if list[0].name == myNode {
		return true, "", nil
	}
	for i := 1; i < len(list); i++ {
		if list[i].name == myNode {
			return false, list[i-1].name, nil
		}
	}
	return false, "", fmt.Errorf("node %q not present in election children", myNode)
}

func ensureBasePaths(conn ZKConn, dcID string) error {
	paths := []string{
		zkRoot,
		zkOwners,
		zkLeases,
		zkElection,
		path.Join(zkElection, dcID),
	}
	for _, p := range paths {
		if err := createPersistentIfMissing(conn, p, nil); err != nil {
			return err
		}
	}
	return nil
}

func createPersistentIfMissing(conn ZKConn, p string, data []byte) error {
	exists, _, err := conn.Exists(p)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	_, err = conn.Create(p, data, 0, zk.WorldACL(zk.PermAll))
	if errors.Is(err, zk.ErrNodeExists) {
		return nil
	}
	return err
}

// InitClusterOwnership initializes /upi/owners/{bank} in ZooKeeper and epoch/cap in KeyDB (used by ctl init).
func InitClusterOwnership(ctx context.Context, conn ZKConn, homeMap *config.HomeDCMap, kdbByDC map[string]keydb.Store) error {
	for _, dc := range homeMap.DCs {
		if err := ensureBasePaths(conn, dc); err != nil {
			return err
		}
	}
	for bank, cfg := range homeMap.Banks {
		ownerPath := path.Join(zkOwners, bank)
		rec := OwnerRecord{DC: cfg.HomeDC, Epoch: 1}
		b, _ := json.Marshal(rec)
		exists, stat, err := conn.Exists(ownerPath)
		if err != nil {
			return err
		}
		if !exists {
			if _, err := conn.Create(ownerPath, b, 0, zk.WorldACL(zk.PermAll)); err != nil && !errors.Is(err, zk.ErrNodeExists) {
				return err
			}
		} else {
			curBytes, _, _ := conn.Get(ownerPath)
			var cur OwnerRecord
			_ = json.Unmarshal(curBytes, &cur)
			if cur.Epoch > 0 {
				rec = cur
			} else if stat != nil {
				_, _ = conn.Set(ownerPath, b, stat.Version)
			}
		}
		for _, kdb := range kdbByDC {
			if err := kdb.SetEpoch(ctx, bank, rec.Epoch); err != nil {
				return err
			}
			if err := kdb.SetCap(ctx, bank, cfg.CapMinor); err != nil {
				return err
			}
		}
	}
	return nil
}

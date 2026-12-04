package txn

import (
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// FaultRequest models POST /admin/v1/fault payloads.
type FaultRequest struct {
	Type       string `json:"type"`
	DurationMs int64  `json:"durationMs,omitempty"`
	DelayMs    int64  `json:"delayMs,omitempty"`
	Bank       string `json:"bank,omitempty"`
	Op         string `json:"op,omitempty"`
	Stage      string `json:"stage,omitempty"`
	Count      int    `json:"count,omitempty"`
}

type crashRule struct {
	stage     string
	remaining atomic.Int64
}

// FaultController coordinates runtime fault injection in pu-service.
type FaultController struct {
	mu         sync.RWMutex
	pauseUntil time.Time
	crash      *crashRule
	exitFn     func(int)
}

// NewFaultController creates a FaultController.
func NewFaultController() *FaultController {
	return &FaultController{
		exitFn: os.Exit,
	}
}

// SetPause pauses request processing and healthchecks for duration.
func (f *FaultController) SetPause(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pauseUntil = time.Now().Add(d)
}

// IsPaused reports whether a pause fault is currently active.
func (f *FaultController) IsPaused() bool {
	f.mu.RLock()
	until := f.pauseUntil
	f.mu.RUnlock()
	return !until.IsZero() && time.Now().Before(until)
}

// WaitIfPaused blocks until any active pause window expires.
func (f *FaultController) WaitIfPaused() {
	for {
		f.mu.RLock()
		until := f.pauseUntil
		f.mu.RUnlock()
		if until.IsZero() || !time.Now().Before(until) {
			return
		}
		time.Sleep(time.Until(until))
	}
}

// SetCrashAfterStage arms a crash after count hits of stage.
func (f *FaultController) SetCrashAfterStage(stage string, count int) {
	if count <= 0 {
		count = 1
	}
	rule := &crashRule{stage: stage}
	rule.remaining.Store(int64(count))

	f.mu.Lock()
	f.crash = rule
	f.mu.Unlock()
}

// CheckCrash exits the process when an armed crash_after_stage reaches zero.
func (f *FaultController) CheckCrash(stage string) {
	f.mu.RLock()
	rule := f.crash
	exit := f.exitFn
	f.mu.RUnlock()
	if rule == nil || rule.stage != stage {
		return
	}
	if rule.remaining.Add(-1) == 0 {
		exit(1)
	}
}

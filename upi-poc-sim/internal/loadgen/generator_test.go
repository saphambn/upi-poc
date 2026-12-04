package loadgen

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/txn"
)

func TestBankPickerHotShareAndCrossHome(t *testing.T) {
	homeMap := &config.HomeDCMap{
		DCs: []string{"dc-sg", "dc-han", "dc-hl"},
		Banks: map[string]config.BankHomeConfig{
			"BANK01": {HomeDC: "dc-sg"},
			"BANK02": {HomeDC: "dc-sg"},
			"BANK05": {HomeDC: "dc-han"},
			"BANK06": {HomeDC: "dc-han"},
			"BANK09": {HomeDC: "dc-hl"},
			"BANK10": {HomeDC: "dc-hl"},
		},
	}
	picker, err := newBankPicker(homeMap, config.ScenarioBankDist{
		Distribution: "zipf",
		ZipfS:        1.1,
		HotBank:      "BANK05",
		HotShare:     0.40,
	}, 0.70)
	if err != nil {
		t.Fatal(err)
	}

	const n = 4000
	hotCount := 0
	crossCount := 0
	for i := 0; i < n; i++ {
		rem, ben := picker.PickPair()
		if rem == "BANK05" {
			hotCount++
		}
		if homeMap.Banks[rem].HomeDC != homeMap.Banks[ben].HomeDC {
			crossCount++
		}
	}
	hotFrac := float64(hotCount) / n
	crossFrac := float64(crossCount) / n
	if hotFrac < 0.34 || hotFrac > 0.46 {
		t.Fatalf("expected hotShare ~0.40, got %.3f", hotFrac)
	}
	if crossFrac < 0.64 || crossFrac > 0.76 {
		t.Fatalf("expected crossHomeRatio ~0.70, got %.3f", crossFrac)
	}
}

func TestOpenLoopRunnerAndMultiWriterHeader(t *testing.T) {
	var sawRoutingHeader atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-routing-mode") == "multi-writer" {
			sawRoutingHeader.Add(1)
		}
		time.Sleep(15 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(txn.PayResponse{
			TxnID:     "X",
			Status:    txn.APIStatusSuccess,
			Code:      txn.CodeOK,
			IngressDC: "dc-sg",
			OwnerDC:   "dc-sg",
		})
	}))
	defer srv.Close()

	homeMap := &config.HomeDCMap{
		DCs: []string{"dc-sg", "dc-han"},
		Banks: map[string]config.BankHomeConfig{
			"BANK01": {HomeDC: "dc-sg"},
			"BANK05": {HomeDC: "dc-han"},
		},
	}
	outDir := t.TempDir()
	runner := NewRunner("dc-sg", "ag1", srv.URL, outDir, homeMap, nil)
	sc := &config.ScenarioConfig{
		Scenario:         "T3",
		RunID:            "T3-test",
		Mode:             config.ModeMultiWriter,
		TPSPerAgent:      50,
		DurationSeconds:  1,
		AmountMinor:      config.AmountRange{Min: 100, Max: 200},
		RequestTimeoutMs: 2000,
		MaxInFlight:      50,
		PSPID:            "PSP01",
	}

	summary, err := runner.Run(context.Background(), sc)
	if err != nil {
		t.Fatalf("runner error: %v", err)
	}
	if summary.TotalSent < 30 {
		t.Fatalf("expected open-loop ~50 requests in 1s, got %d", summary.TotalSent)
	}
	if sawRoutingHeader.Load() != summary.TotalSent {
		t.Fatalf("expected multi-writer routing header on all requests, got %d/%d", sawRoutingHeader.Load(), summary.TotalSent)
	}
}

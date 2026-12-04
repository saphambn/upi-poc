package keydb

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func keydbTestImage() string {
	if img := os.Getenv("KEYDB_TEST_IMAGE"); img != "" {
		return img
	}
	return "eqalpha/keydb:x86_64_v6.3.4"
}

func startKeyDBContainer(t *testing.T) (*Client, func()) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping KeyDB Testcontainers test in -short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	req := testcontainers.ContainerRequest{
		Image:        keydbTestImage(),
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor:   wait.ForListeningPort("6379/tcp").WithStartupTimeout(60 * time.Second),
	}
	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start keydb 6.3.4 container: %v", err)
	}

	endpoint, err := ctr.Endpoint(ctx, "")
	if err != nil {
		_ = ctr.Terminate(context.Background())
		t.Fatalf("keydb endpoint: %v", err)
	}

	client, err := NewClient(ctx, "redis://"+endpoint, "")
	if err != nil {
		_ = ctr.Terminate(context.Background())
		t.Fatalf("connect keydb client: %v", err)
	}

	cleanup := func() {
		_ = client.Close()
		_ = ctr.Terminate(context.Background())
	}
	return client, cleanup
}

func TestLuaScriptsOnRealKeyDB634(t *testing.T) {
	c, cleanup := startKeyDBContainer(t)
	defer cleanup()

	ctx := context.Background()
	if err := c.SetEpoch(ctx, "BANK05", 7); err != nil {
		t.Fatal(err)
	}
	if err := c.SetCap(ctx, "BANK05", 1000); err != nil {
		t.Fatal(err)
	}
	if err := c.SetEpoch(ctx, "BANK10", 3); err != nil {
		t.Fatal(err)
	}

	t.Run("reserve OK, FENCED, DUPLICATE, LIMIT_EXCEEDED", func(t *testing.T) {
		// FENCED
		out, err := c.Reserve(ctx, ReserveParams{
			TxnID: "T-FENCE", Remitter: "BANK05", Beneficiary: "BANK10",
			AmountMinor: 100, OwnerDC: "dc-han", IngressDC: "dc-sg",
			Epoch: 6, EnforceEpoch: true, TTLSec: 600, NowMs: 1000,
		})
		if err != nil || out.Code != "FENCED" {
			t.Fatalf("expected FENCED, got %+v err=%v", out, err)
		}

		// OK
		out, err = c.Reserve(ctx, ReserveParams{
			TxnID: "T-1", Remitter: "BANK05", Beneficiary: "BANK10",
			AmountMinor: 600, OwnerDC: "dc-han", IngressDC: "dc-sg",
			Epoch: 7, EnforceEpoch: true, TTLSec: 600, NowMs: 1000,
		})
		if err != nil || out.Code != "OK" {
			t.Fatalf("expected OK, got %+v err=%v", out, err)
		}

		// DUPLICATE
		out, err = c.Reserve(ctx, ReserveParams{
			TxnID: "T-1", Remitter: "BANK05", Beneficiary: "BANK10",
			AmountMinor: 600, OwnerDC: "dc-han", IngressDC: "dc-sg",
			Epoch: 7, EnforceEpoch: true, TTLSec: 600, NowMs: 1001,
		})
		if err != nil || out.Code != "DUPLICATE" || out.Detail != "RESERVED" {
			t.Fatalf("expected DUPLICATE/RESERVED, got %+v err=%v", out, err)
		}

		// LIMIT_EXCEEDED
		out, err = c.Reserve(ctx, ReserveParams{
			TxnID: "T-2", Remitter: "BANK05", Beneficiary: "BANK10",
			AmountMinor: 500, OwnerDC: "dc-han", IngressDC: "dc-sg",
			Epoch: 7, EnforceEpoch: true, TTLSec: 600, NowMs: 1002,
		})
		if err != nil || out.Code != "LIMIT_EXCEEDED" {
			t.Fatalf("expected LIMIT_EXCEEDED, got %+v err=%v", out, err)
		}
	})

	t.Run("transition OK, FENCED, BAD_STATE, and outbox", func(t *testing.T) {
		// BAD_STATE
		out, err := c.Transition(ctx, TransitionParams{
			TxnID: "T-1", Remitter: "BANK05", Beneficiary: "BANK10", OwnerDC: "dc-han",
			Epoch: 7, EnforceEpoch: true, AllowedFrom: []string{"CREDIT_SENT"}, NewState: "SUCCESS",
			NowMs: 1010, EmitOutbox: true, CompletedAtISO: "2026-12-15T09:00:00Z", RunID: "R1",
		})
		if err != nil || out.Code != "BAD_STATE" || out.Detail != "RESERVED" {
			t.Fatalf("expected BAD_STATE/RESERVED, got %+v err=%v", out, err)
		}

		// FENCED
		out, err = c.Transition(ctx, TransitionParams{
			TxnID: "T-1", Remitter: "BANK05", Beneficiary: "BANK10", OwnerDC: "dc-han",
			Epoch: 6, EnforceEpoch: true, AllowedFrom: []string{"RESERVED"}, NewState: "DEBIT_SENT", NowMs: 1011,
		})
		if err != nil || out.Code != "FENCED" {
			t.Fatalf("expected FENCED, got %+v err=%v", out, err)
		}

		// Happy chain -> SUCCESS
		steps := []struct {
			from []string
			to   string
			emit bool
		}{
			{[]string{"RESERVED"}, "DEBIT_SENT", false},
			{[]string{"DEBIT_SENT"}, "DEBITED", false},
			{[]string{"DEBITED"}, "CREDIT_SENT", false},
			{[]string{"CREDIT_SENT"}, "SUCCESS", true},
		}
		for i, s := range steps {
			out, err = c.Transition(ctx, TransitionParams{
				TxnID: "T-1", Remitter: "BANK05", Beneficiary: "BANK10", OwnerDC: "dc-han",
				Epoch: 7, EnforceEpoch: true, AllowedFrom: s.from, NewState: s.to,
				NowMs: int64(1020 + i), EmitOutbox: s.emit, CompletedAtISO: "2026-12-15T09:00:01Z", RunID: "R1",
			})
			if err != nil || out.Code != "OK" {
				t.Fatalf("step %s failed: %+v err=%v", s.to, out, err)
			}
		}

		inflight, err := c.InflightIDs(ctx, "BANK05")
		if err != nil || len(inflight) != 0 {
			t.Fatalf("expected empty inflight after SUCCESS, got %v err=%v", inflight, err)
		}

		msgs, err := c.Raw().XRange(ctx, KeyOutbox("dc-han"), "-", "+").Result()
		if err != nil || len(msgs) != 2 {
			t.Fatalf("expected 2 outbox entries, got %d err=%v", len(msgs), err)
		}
		var ev map[string]any
		if err := json.Unmarshal([]byte(msgs[0].Values["payload"].(string)), &ev); err != nil {
			t.Fatal(err)
		}
		if ev["txnId"] != "T-1" || ev["seq"].(float64) != 1 {
			t.Fatalf("unexpected outbox payload: %+v", ev)
		}
	})

	t.Run("release OK, FENCED, ALREADY_RELEASED, BAD_STATE", func(t *testing.T) {
		// Release on SUCCESS -> BAD_STATE
		out, err := c.Release(ctx, ReleaseParams{
			TxnID: "T-1", Remitter: "BANK05", Epoch: 7, EnforceEpoch: true,
			AllowedFrom: []string{"DEBIT_SENT", "REVERSE_SENT"}, NewState: "REVERSED", NowMs: 2000,
		})
		if err != nil || out.Code != "BAD_STATE" || out.Detail != "SUCCESS" {
			t.Fatalf("expected BAD_STATE/SUCCESS, got %+v err=%v", out, err)
		}

		// Reserve T-REL
		out, err = c.Reserve(ctx, ReserveParams{
			TxnID: "T-REL", Remitter: "BANK05", Beneficiary: "BANK10",
			AmountMinor: 300, OwnerDC: "dc-han", IngressDC: "dc-sg",
			Epoch: 7, EnforceEpoch: true, TTLSec: 600, NowMs: 2001,
		})
		if err != nil || out.Code != "OK" {
			t.Fatalf("reserve T-REL failed: %+v err=%v", out, err)
		}

		// FENCED release
		out, err = c.Release(ctx, ReleaseParams{
			TxnID: "T-REL", Remitter: "BANK05", Epoch: 99, EnforceEpoch: true,
			AllowedFrom: []string{"RESERVED"}, NewState: "DEBIT_DECLINED", NowMs: 2002,
		})
		if err != nil || out.Code != "FENCED" {
			t.Fatalf("expected FENCED, got %+v err=%v", out, err)
		}

		// OK release
		out, err = c.Release(ctx, ReleaseParams{
			TxnID: "T-REL", Remitter: "BANK05", Epoch: 7, EnforceEpoch: true,
			AllowedFrom: []string{"RESERVED"}, NewState: "DEBIT_DECLINED", NowMs: 2003,
		})
		if err != nil || out.Code != "OK" {
			t.Fatalf("expected OK release, got %+v err=%v", out, err)
		}

		// ALREADY_RELEASED
		out, err = c.Release(ctx, ReleaseParams{
			TxnID: "T-REL", Remitter: "BANK05", Epoch: 7, EnforceEpoch: true,
			AllowedFrom: []string{"RESERVED"}, NewState: "DEBIT_DECLINED", NowMs: 2004,
		})
		if err != nil || out.Code != "ALREADY_RELEASED" {
			t.Fatalf("expected ALREADY_RELEASED, got %+v err=%v", out, err)
		}

		nd, err := c.GetNetDebit(ctx, "BANK05")
		if err != nil || nd != 600 {
			t.Fatalf("expected nd BANK05 = 600 after release, got %d err=%v", nd, err)
		}
	})

	t.Run("apply_credit APPLIED, DUPLICATE, FENCED", func(t *testing.T) {
		out, err := c.ApplyCredit(ctx, ApplyCreditParams{
			TxnID: "T-1", Beneficiary: "BANK10", AmountMinor: 600,
			Epoch: 2, EnforceEpoch: true, TTLSec: 600,
		})
		if err != nil || out.Code != "FENCED" {
			t.Fatalf("expected FENCED, got %+v err=%v", out, err)
		}

		out, err = c.ApplyCredit(ctx, ApplyCreditParams{
			TxnID: "T-1", Beneficiary: "BANK10", AmountMinor: 600,
			Epoch: 3, EnforceEpoch: true, TTLSec: 600,
		})
		if err != nil || out.Code != "APPLIED" {
			t.Fatalf("expected APPLIED, got %+v err=%v", out, err)
		}

		out, err = c.ApplyCredit(ctx, ApplyCreditParams{
			TxnID: "T-1", Beneficiary: "BANK10", AmountMinor: 600,
			Epoch: 3, EnforceEpoch: true, TTLSec: 600,
		})
		if err != nil || out.Code != "DUPLICATE" {
			t.Fatalf("expected DUPLICATE, got %+v err=%v", out, err)
		}

		nd, err := c.GetNetDebit(ctx, "BANK10")
		if err != nil || nd != -600 {
			t.Fatalf("expected nd BANK10 = -600, got %d err=%v", nd, err)
		}
	})
}

func TestParseRedisOptionsNoLeak(t *testing.T) {
	opts, err := ParseRedisOptions("redis://10.99.2.20:6379", "secret-val")
	if err != nil {
		t.Fatal(err)
	}
	if opts.Addr != "10.99.2.20:6379" || opts.Password != "secret-val" {
		t.Fatalf("unexpected opts: %+v", opts)
	}
}

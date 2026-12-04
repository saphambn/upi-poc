package credit

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/outbox"
	"github.com/mdp/upi-poc-sim/internal/ownership"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

// Applier consumes local and MM2-mirrored credit.events and applies credits atomically in KeyDB.
type Applier struct {
	dcID      string
	bootstrap []string
	groupID   string
	kdb       keydb.Store
	own       *ownership.Manager
	metrics   *telemetry.PUMetrics
	txnTTL    time.Duration
	tracer    trace.Tracer

	modeMu sync.RWMutex
	mode   config.WriteMode

	rewindCh chan time.Time

	// retryBackoff is the pause before refetching a partition rewound to a record that failed.
	retryBackoff time.Duration
}

// NewApplier constructs a credit event Applier.
func NewApplier(dcID string, bootstrap []string, mode config.WriteMode, kdb keydb.Store, own *ownership.Manager, metrics *telemetry.PUMetrics, txnTTL time.Duration) *Applier {
	return &Applier{
		dcID:      dcID,
		bootstrap: bootstrap,
		groupID:   "credit-applier-" + dcID,
		mode:      mode,
		kdb:       kdb,
		own:       own,
		metrics:   metrics,
		txnTTL:    txnTTL,
		tracer:    telemetry.Tracer("upi-poc-sim/credit"),
		rewindCh:  make(chan time.Time, 8),

		retryBackoff: 200 * time.Millisecond,
	}
}

// SetMode updates the active write mode.
func (a *Applier) SetMode(m config.WriteMode) {
	a.modeMu.Lock()
	a.mode = m
	a.modeMu.Unlock()
}

// RewindFrom requests the consumer to rewind its group offsets to timestamp since (used on takeover).
func (a *Applier) RewindFrom(_ context.Context, _ string, since time.Time) error {
	select {
	case a.rewindCh <- since:
	default:
	}
	return nil
}

// Run starts consuming credit.events and mirrored *.credit.events until ctx is canceled.
func (a *Applier) Run(ctx context.Context) error {
	if len(a.bootstrap) == 0 {
		return nil
	}

	for {
		if err := a.runSession(ctx, time.Time{}); err != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		return nil
	}
}

func (a *Applier) runSession(ctx context.Context, rewindTo time.Time) error {
	if !rewindTo.IsZero() {
		_ = a.resetGroupOffsetsToTime(ctx, rewindTo)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(a.bootstrap...),
		kgo.ConsumerGroup(a.groupID),
		kgo.ConsumeTopics(`^([a-z0-9-]+\.)?credit\.events$`),
		kgo.ConsumeRegex(),
		kgo.DisableAutoCommit(),
		// SetOffsets (rewind to a failed record) must run while no revoke can happen.
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return fmt.Errorf("create credit consumer: %w", err)
	}
	defer cl.Close()

	for {
		select {
		case <-ctx.Done():
			return nil
		case since := <-a.rewindCh:
			cl.Close()
			return a.runSession(ctx, since)
		default:
		}

		pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		cancel()

		if ctx.Err() != nil {
			return nil
		}
		if fetches.IsClientClosed() {
			return nil
		}

		var toCommit []*kgo.Record
		rewind := map[string]map[int32]kgo.EpochOffset{}
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			done, failed := processPartition(ftp.Records, func(rec *kgo.Record) bool {
				return a.handleRecord(ctx, rec)
			})
			toCommit = append(toCommit, done...)
			if failed != nil {
				if rewind[failed.Topic] == nil {
					rewind[failed.Topic] = map[int32]kgo.EpochOffset{}
				}
				rewind[failed.Topic][failed.Partition] = kgo.EpochOffset{Epoch: failed.LeaderEpoch, Offset: failed.Offset}
			}
		})
		if len(toCommit) > 0 {
			_ = cl.CommitRecords(ctx, toCommit...)
		}
		if len(rewind) > 0 {
			// Refetch from the first unhandled record: the consumer has already moved past it.
			cl.SetOffsets(rewind)
		}
		cl.AllowRebalance()
		if len(rewind) > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(a.retryBackoff):
			}
		}
	}
}

// processPartition handles one partition's records in offset order and stops at the first record
// that could not be handled. It returns the handled prefix (safe to commit) and the failed record
// (nil if all were handled). Committing a later record would move the group offset past the failed
// one and lose that credit for good.
func processPartition(recs []*kgo.Record, handle func(*kgo.Record) bool) (done []*kgo.Record, failed *kgo.Record) {
	for _, rec := range recs {
		if !handle(rec) {
			return done, rec
		}
		done = append(done, rec)
	}
	return done, nil
}

func (a *Applier) handleRecord(ctx context.Context, rec *kgo.Record) bool {
	a.modeMu.RLock()
	mode := a.mode
	a.modeMu.RUnlock()
	if mode == config.ModeMultiWriter {
		// In multi-writer mode credit was applied directly in transition.lua.
		return true
	}

	var ev outbox.CreditEvent
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		return true
	}

	epoch, _, reason, ok := a.own.CheckOwner(ev.BeneficiaryBank)
	if !ok {
		return a.skipNotOwned(ev.BeneficiaryBank, reason)
	}

	carrier := propagation.MapCarrier{}
	for _, h := range rec.Headers {
		carrier[h.Key] = string(h.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	ctx, span := a.tracer.Start(ctx, "credit.apply", trace.WithAttributes(
		telemetry.TxnAttributes(ev.TxnID, "", ev.BeneficiaryBank, a.dcID, epoch, ev.RunID)...,
	))
	defer span.End()

	out, err := a.kdb.ApplyCredit(ctx, keydb.ApplyCreditParams{
		TxnID:        ev.TxnID,
		Beneficiary:  ev.BeneficiaryBank,
		AmountMinor:  ev.AmountMinor,
		Epoch:        epoch,
		EnforceEpoch: true,
		TTLSec:       int64(a.txnTTL.Seconds()),
	})
	if a.metrics != nil {
		res := out.Code
		if err != nil {
			res = "ERROR"
		}
		a.metrics.KeyDBScriptTotal.WithLabelValues("apply_credit", res).Inc()
	}
	if err != nil {
		return false
	}

	switch out.Code {
	case "APPLIED":
		if a.metrics != nil {
			if completedAt, pErr := time.Parse(time.RFC3339Nano, ev.CompletedAt); pErr == nil {
				a.metrics.CreditApplyLag.Observe(time.Since(completedAt).Seconds())
			}
		}
		return true
	case "DUPLICATE":
		return true
	case "FENCED":
		if a.metrics != nil {
			a.metrics.FencedTotal.WithLabelValues(ev.BeneficiaryBank, "epoch").Inc()
		}
		return false
	default:
		return false
	}
}

// skipNotOwned decides whether a credit for a bank this DC may not apply right now can be committed.
// Under a ZooKeeper suspension this DC may still own the bank: keep the record (false) so it is
// retried. Otherwise another DC owns it; advancing is safe because takeover rewinds offsets.
func (a *Applier) skipNotOwned(bank, reason string) bool {
	if reason == "zk_suspended" {
		if a.metrics != nil {
			a.metrics.FencedTotal.WithLabelValues(bank, "zk_suspended").Inc()
		}
		return false
	}
	return true
}

func (a *Applier) resetGroupOffsetsToTime(ctx context.Context, since time.Time) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(a.bootstrap...))
	if err != nil {
		return err
	}
	defer cl.Close()

	adm := kadm.NewClient(cl)
	listed, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	var topics []string
	for name := range listed {
		if name == "credit.events" || (len(name) > len(".credit.events") && name[len(name)-len(".credit.events"):] == ".credit.events") {
			topics = append(topics, name)
		}
	}
	if len(topics) == 0 {
		return nil
	}
	offsets, err := adm.ListOffsetsAfterMilli(ctx, since.UnixMilli(), topics...)
	if err != nil {
		return err
	}
	commitOffsets := offsets.Offsets()
	_, err = adm.CommitOffsets(ctx, a.groupID, commitOffsets)
	return err
}

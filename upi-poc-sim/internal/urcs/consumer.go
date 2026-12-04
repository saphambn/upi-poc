package urcs

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mdp/upi-poc-sim/internal/outbox"
)

// Consumer ingests txn.completed (local + MM2 mirrored) into PostgreSQL for I4 verification.
type Consumer struct {
	pool      *pgxpool.Pool
	bootstrap []string
	groupID   string
}

// NewConsumer connects to PostgreSQL, ensures urcs_completed schema, and returns Consumer.
func NewConsumer(ctx context.Context, pgDSN string, kafkaBootstrap []string) (*Consumer, error) {
	pool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		return nil, fmt.Errorf("connect urcs postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping urcs postgres: %w", err)
	}
	ddl := `CREATE TABLE IF NOT EXISTS urcs_completed (
		txn_id TEXT PRIMARY KEY,
		remitter_bank TEXT NOT NULL,
		beneficiary_bank TEXT NOT NULL,
		amount_minor BIGINT NOT NULL,
		status TEXT NOT NULL,
		owner_dc TEXT NOT NULL,
		epoch BIGINT NOT NULL,
		seq BIGINT NOT NULL,
		completed_at TEXT NOT NULL,
		run_id TEXT NOT NULL,
		receive_count INT NOT NULL DEFAULT 1,
		first_received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		last_received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`
	if _, err := pool.Exec(ctx, ddl); err != nil {
		pool.Close()
		return nil, fmt.Errorf("create urcs_completed table: %w", err)
	}
	return &Consumer{
		pool:      pool,
		bootstrap: kafkaBootstrap,
		groupID:   "urcs-sim",
	}, nil
}

// Close closes the PostgreSQL pool.
func (c *Consumer) Close() {
	if c.pool != nil {
		c.pool.Close()
	}
}

// Run polls Kafka and persists events until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	if len(c.bootstrap) == 0 {
		return fmt.Errorf("KAFKA_BOOTSTRAP is required")
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.bootstrap...),
		kgo.ConsumerGroup(c.groupID),
		kgo.ConsumeTopics(`^([a-z0-9-]+\.)?txn\.completed$`),
		kgo.ConsumeRegex(),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("create urcs kafka client: %w", err)
	}
	defer cl.Close()

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}

		var toCommit []*kgo.Record
		fetches.EachRecord(func(rec *kgo.Record) {
			if err := c.StoreEvent(ctx, rec.Value); err == nil {
				toCommit = append(toCommit, rec)
			}
		})
		if len(toCommit) > 0 {
			_ = cl.CommitRecords(ctx, toCommit...)
		}
	}
}

// StoreEvent decodes and idempotently upserts a txn.completed JSON payload.
func (c *Consumer) StoreEvent(ctx context.Context, payload []byte) error {
	var ev outbox.CompletedTxnEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return err
	}
	if ev.TxnID == "" {
		return fmt.Errorf("empty txnId")
	}
	_, err := c.pool.Exec(ctx, `
		INSERT INTO urcs_completed (
			txn_id, remitter_bank, beneficiary_bank, amount_minor,
			status, owner_dc, epoch, seq, completed_at, run_id
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (txn_id) DO UPDATE SET
			receive_count = urcs_completed.receive_count + 1,
			last_received_at = NOW()
	`, ev.TxnID, ev.RemitterBank, ev.BeneficiaryBank, ev.AmountMinor,
		ev.Status, ev.OwnerDC, ev.Epoch, ev.Seq, ev.CompletedAt, ev.RunID)
	return err
}

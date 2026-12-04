package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

const (
	relayGroup = "relay-group"

	// claimMinIdle: entries delivered to any consumer and not acked for this long are taken over.
	// Consumer names derive from the hostname, so after a container is recreated the old consumer's
	// pending entries would otherwise never be read again.
	claimMinIdle   = 30 * time.Second
	claimInterval  = 5 * time.Second
	claimPageCount = 100
)

// Relay reads KeyDB stream outbox:{dc} via XREADGROUP, publishes idempotently to Kafka,
// writes completed_txn to Cassandra, and trims acked entries.
type Relay struct {
	dcID         string
	consumerName string
	rdb          *redis.Client
	kafka        *kgo.Client
	cass         *CassandraStore
	metrics      *telemetry.PUMetrics
	tracer       trace.Tracer
}

// NewRelay constructs an outbox Relay.
func NewRelay(dcID, instanceID string, rdb *redis.Client, kafkaBootstrap []string, cass *CassandraStore, metrics *telemetry.PUMetrics) (*Relay, error) {
	var kcl *kgo.Client
	if len(kafkaBootstrap) > 0 {
		var err error
		kcl, err = kgo.NewClient(
			kgo.SeedBrokers(kafkaBootstrap...),
			kgo.RequiredAcks(kgo.AllISRAcks()),
			kgo.RecordRetries(10),
		)
		if err != nil {
			return nil, fmt.Errorf("create outbox kafka producer: %w", err)
		}
	}
	return &Relay{
		dcID:         dcID,
		consumerName: "relay-" + instanceID,
		rdb:          rdb,
		kafka:        kcl,
		cass:         cass,
		metrics:      metrics,
		tracer:       telemetry.Tracer("upi-poc-sim/outbox"),
	}, nil
}

// Close shuts down the Kafka producer.
func (r *Relay) Close() {
	if r.kafka != nil {
		r.kafka.Close()
	}
}

// Run continuously relays entries from outbox:{dc} until ctx is canceled.
func (r *Relay) Run(ctx context.Context) {
	stream := keydb.KeyOutbox(r.dcID)
	r.ensureGroup(ctx, stream)

	lastPendingCheck := time.Time{}
	lastClaim := time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Periodically drain un-acked pending entries (e.g. after crash/restart)
		if time.Since(lastPendingCheck) > 2*time.Second {
			r.processStreamID(ctx, stream, "0")
			lastPendingCheck = time.Now()
		}
		if time.Since(lastClaim) > claimInterval {
			r.ClaimStale(ctx, stream, claimMinIdle)
			lastClaim = time.Now()
		}

		r.processStreamID(ctx, stream, ">")

		if r.metrics != nil {
			if n, err := r.rdb.XLen(ctx, stream).Result(); err == nil {
				r.metrics.OutboxLag.WithLabelValues(r.dcID).Set(float64(n))
			}
		}
	}
}

func (r *Relay) ensureGroup(ctx context.Context, stream string) {
	for {
		err := r.rdb.XGroupCreateMkStream(ctx, stream, relayGroup, "0").Err()
		if err == nil || strings.Contains(err.Error(), "BUSYGROUP") {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (r *Relay) processStreamID(ctx context.Context, stream, id string) {
	block := 500 * time.Millisecond
	if id == "0" {
		block = -1
	}
	streams, err := r.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    relayGroup,
		Consumer: r.consumerName,
		Streams:  []string{stream, id},
		Count:    100,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return
		}
		if strings.Contains(err.Error(), "NOGROUP") {
			r.ensureGroup(ctx, stream)
		}
		return
	}

	for _, st := range streams {
		r.relayAndAck(ctx, stream, st.Messages)
	}
}

// ClaimStale takes over entries of relay-group that have been pending on any consumer (including
// consumers of PU instances that no longer exist) for at least minIdle, and relays them.
// It returns the number of entries claimed.
func (r *Relay) ClaimStale(ctx context.Context, stream string, minIdle time.Duration) int {
	claimed := 0
	start := "0-0"
	for {
		msgs, next, err := r.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   stream,
			Group:    relayGroup,
			Consumer: r.consumerName,
			MinIdle:  minIdle,
			Start:    start,
			Count:    claimPageCount,
		}).Result()
		if err != nil {
			if strings.Contains(err.Error(), "NOGROUP") {
				r.ensureGroup(ctx, stream)
			}
			return claimed
		}
		claimed += len(msgs)
		r.relayAndAck(ctx, stream, msgs)
		if next == "0-0" || next == "" || len(msgs) == 0 && next == start {
			return claimed
		}
		start = next
	}
}

// relayAndAck relays messages and acks/deletes the ones that were published successfully.
// Failed messages stay pending and are retried by the pending drain or ClaimStale.
func (r *Relay) relayAndAck(ctx context.Context, stream string, msgs []redis.XMessage) {
	var ackedIDs []string
	for _, msg := range msgs {
		if err := r.relayMessage(ctx, msg); err != nil {
			continue
		}
		ackedIDs = append(ackedIDs, msg.ID)
	}
	if len(ackedIDs) > 0 {
		if err := r.rdb.XAck(ctx, stream, relayGroup, ackedIDs...).Err(); err == nil {
			_ = r.rdb.XDel(ctx, stream, ackedIDs...).Err()
		}
	}
}

func (r *Relay) relayMessage(ctx context.Context, msg redis.XMessage) error {
	evType, _ := msg.Values["type"].(string)
	key, _ := msg.Values["key"].(string)
	payload, _ := msg.Values["payload"].(string)
	if evType == "" || payload == "" {
		return nil
	}

	ctx, span := r.tracer.Start(ctx, "outbox.relay", trace.WithAttributes(
		attribute.String("outbox.type", evType),
		attribute.String("outbox.id", msg.ID),
	))
	defer span.End()

	if r.kafka != nil {
		headers := make([]kgo.RecordHeader, 0, 2)
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		for hk, hv := range carrier {
			headers = append(headers, kgo.RecordHeader{Key: hk, Value: []byte(hv)})
		}
		rec := &kgo.Record{
			Topic:   evType,
			Key:     []byte(key),
			Value:   []byte(payload),
			Headers: headers,
		}
		if err := r.kafka.ProduceSync(ctx, rec).FirstErr(); err != nil {
			return fmt.Errorf("kafka produce %s: %w", evType, err)
		}
	}

	if evType == "txn.completed" && r.cass != nil {
		var ev CompletedTxnEvent
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			return err
		}
		if err := r.cass.InsertCompletedTxn(ctx, ev); err != nil {
			return fmt.Errorf("cassandra insert completed_txn %s: %w", ev.TxnID, err)
		}
	}
	return nil
}

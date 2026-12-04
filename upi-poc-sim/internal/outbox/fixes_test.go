package outbox

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.opentelemetry.io/otel/trace/noop"
)

// The session default (used by reads) must follow CASSANDRA_READ_CL, not the write CL.
func TestSessionReadConsistency(t *testing.T) {
	cases := map[string]gocql.Consistency{
		"LOCAL_ONE":    gocql.LocalOne,
		"QUORUM":       gocql.Quorum,
		"":             gocql.LocalQuorum,
		"SERIAL":       gocql.LocalQuorum, // serial levels only apply to LWT
		"LOCAL_SERIAL": gocql.LocalQuorum,
		"BOGUS":        gocql.LocalQuorum,
	}
	for in, want := range cases {
		if got := sessionReadConsistency(in); got != want {
			t.Errorf("sessionReadConsistency(%q) = %v, want %v", in, got, want)
		}
	}
}

func keydbImage() string {
	if img := os.Getenv("KEYDB_TEST_IMAGE"); img != "" {
		return img
	}
	return "eqalpha/keydb:x86_64_v6.3.4"
}

// Entries delivered to a consumer that no longer exists (PU container recreated with a new
// hostname) must be claimed and relayed by the new consumer. Runs against real KeyDB 6.3.4, whose
// XAUTOCLAIM reply has the Redis 6.2 two-element shape.
func TestClaimStaleRelaysOrphanedEntries(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping KeyDB Testcontainers test in -short mode")
	}
	ctx := context.Background()
	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        keydbImage(),
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForListeningPort("6379/tcp").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start keydb: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, _ := ctr.Host(ctx)
	port, _ := ctr.MappedPort(ctx, "6379/tcp")
	rdb := redis.NewClient(&redis.Options{Addr: host + ":" + port.Port()})
	t.Cleanup(func() { _ = rdb.Close() })

	const stream = "outbox:dc-test"
	if err := rdb.XGroupCreateMkStream(ctx, stream, relayGroup, "0").Err(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{
			"type": "credit.events", "key": "BANK10", "payload": `{"txnId":"T"}`,
		}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	// The old PU instance read the entries and crashed before XACK.
	if err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: relayGroup, Consumer: "relay-old-host", Streams: []string{stream, ">"}, Count: 10,
	}).Err(); err != nil {
		t.Fatal(err)
	}

	r := &Relay{dcID: "dc-test", consumerName: "relay-new-host", rdb: rdb, tracer: noop.NewTracerProvider().Tracer("test")} // no Kafka/Cassandra: relay is a no-op success

	if n := r.ClaimStale(ctx, stream, time.Hour); n != 0 {
		t.Fatalf("entries younger than minIdle must not be claimed, claimed %d", n)
	}
	time.Sleep(150 * time.Millisecond)
	if n := r.ClaimStale(ctx, stream, 100*time.Millisecond); n != 3 {
		t.Fatalf("want 3 orphaned entries claimed, got %d", n)
	}
	pending, err := rdb.XPending(ctx, stream, relayGroup).Result()
	if err != nil {
		t.Fatal(err)
	}
	if pending.Count != 0 {
		t.Fatalf("want 0 pending after relay+ack, got %d", pending.Count)
	}
	if n, _ := rdb.XLen(ctx, stream).Result(); n != 0 {
		t.Fatalf("want relayed entries deleted from stream, %d left", n)
	}
}

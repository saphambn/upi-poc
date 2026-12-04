package outbox

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

// CompletedTxnEvent mirrors the JSON written to outbox:{dc} / Kafka txn.completed and Cassandra completed_txn.
type CompletedTxnEvent struct {
	TxnID           string `json:"txnId"`
	RemitterBank    string `json:"remitterBank"`
	BeneficiaryBank string `json:"beneficiaryBank"`
	AmountMinor     int64  `json:"amountMinor"`
	Status          string `json:"status"`
	OwnerDC         string `json:"ownerDc"`
	IngressDC       string `json:"ingressDc"`
	Epoch           int64  `json:"epoch"`
	Seq             int64  `json:"seq"`
	CreatedAtMs     int64  `json:"createdAtMs"`
	CompletedAt     string `json:"completedAt"`
	RunID           string `json:"runId"`
}

// CreditEvent mirrors the JSON written to outbox:{dc} / Kafka credit.events.
type CreditEvent struct {
	TxnID           string `json:"txnId"`
	BeneficiaryBank string `json:"beneficiaryBank"`
	AmountMinor     int64  `json:"amountMinor"`
	SourceDC        string `json:"sourceDc"`
	Epoch           int64  `json:"epoch"`
	Seq             int64  `json:"seq"`
	CompletedAt     string `json:"completedAt"`
	RunID           string `json:"runId"`
}

// CassandraStore manages writes to upi_poc.completed_txn and upi_poc.device_fingerprint.
type CassandraStore struct {
	session    *gocql.Session
	keyspace   string
	writeCL    gocql.Consistency
	serialCL   gocql.SerialConsistency
	useLWT     bool
	fpCh       chan fpItem
	stopOnce   sync.Once
	stopCh     chan struct{}
}

type fpItem struct {
	deviceID string
	dc       string
	txnID    string
	seenAt   time.Time
}

// NewCassandraSession creates a gocql session configured for multi-DC awareness.
func NewCassandraSession(contacts []string, localDC, keyspace string, readCL, writeCL string) (*gocql.Session, error) {
	cluster := gocql.NewCluster(contacts...)
	cluster.Keyspace = keyspace
	cluster.ProtoVersion = 4
	cluster.DisableInitialHostLookup = true
	cluster.ConnectTimeout = 5 * time.Second
	cluster.Timeout = 5 * time.Second
	if localDC != "" {
		cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy(localDC))
	}
	// The session default applies to reads. Writes set Consistency(writeCL) per query
	// (CassandraStore), so the write CL must not overwrite the read default here.
	cluster.Consistency = sessionReadConsistency(readCL)
	return cluster.CreateSession()
}

// sessionReadConsistency returns the session default consistency for reads: readCL when it is a
// regular level, otherwise LOCAL_QUORUM (serial levels apply only to LWT).
func sessionReadConsistency(readCL string) gocql.Consistency {
	if cl, _, isLWT, err := ParseConsistency(readCL); err == nil && !isLWT {
		return cl
	}
	return gocql.LocalQuorum
}

// ParseConsistency maps string consistency names to gocql Consistency and SerialConsistency.
func ParseConsistency(raw string) (gocql.Consistency, gocql.SerialConsistency, bool, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "LOCAL_QUORUM":
		return gocql.LocalQuorum, gocql.LocalSerial, false, nil
	case "EACH_QUORUM":
		return gocql.EachQuorum, gocql.LocalSerial, false, nil
	case "QUORUM":
		return gocql.Quorum, gocql.Serial, false, nil
	case "ONE":
		return gocql.One, gocql.LocalSerial, false, nil
	case "LOCAL_ONE":
		return gocql.LocalOne, gocql.LocalSerial, false, nil
	case "ALL":
		return gocql.All, gocql.Serial, false, nil
	case "SERIAL":
		return gocql.Quorum, gocql.Serial, true, nil
	case "LOCAL_SERIAL":
		return gocql.LocalQuorum, gocql.LocalSerial, true, nil
	default:
		return gocql.LocalQuorum, gocql.LocalSerial, false, fmt.Errorf("unsupported cassandra consistency %q", raw)
	}
}

// EnsureCassandraSchema creates the upi_poc keyspace and tables when bootstrapping.
func EnsureCassandraSchema(contacts []string, keyspace string, dcReplication map[string]int) error {
	cluster := gocql.NewCluster(contacts...)
	cluster.DisableInitialHostLookup = true
	cluster.ConnectTimeout = 10 * time.Second
	cluster.Timeout = 10 * time.Second
	sess, err := cluster.CreateSession()
	if err != nil {
		return err
	}
	defer sess.Close()

	var parts []string
	for dc, rf := range dcReplication {
		parts = append(parts, fmt.Sprintf("'%s': %d", dc, rf))
	}
	if len(parts) == 0 {
		parts = []string{"'dc_sg': 1", "'dc_han': 1", "'dc_hl': 1"}
	}
	createKS := fmt.Sprintf(
		"CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', %s}",
		keyspace, strings.Join(parts, ", "),
	)
	if err := sess.Query(createKS).Exec(); err != nil {
		return fmt.Errorf("create keyspace: %w", err)
	}

	createTxn := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.completed_txn (
		txn_id text PRIMARY KEY,
		remitter_bank text,
		beneficiary_bank text,
		amount_minor bigint,
		status text,
		owner_dc text,
		ingress_dc text,
		epoch int,
		seq bigint,
		created_at timestamp,
		completed_at timestamp,
		run_id text
	) WITH compaction = {'class': 'TimeWindowCompactionStrategy'} AND default_time_to_live = 604800`, keyspace)
	if err := sess.Query(createTxn).Exec(); err != nil {
		return fmt.Errorf("create completed_txn: %w", err)
	}

	createFP := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.device_fingerprint (
		device_id text PRIMARY KEY,
		last_seen timestamp,
		last_dc text,
		last_txn_id text
	)`, keyspace)
	if err := sess.Query(createFP).Exec(); err != nil {
		return fmt.Errorf("create device_fingerprint: %w", err)
	}
	return nil
}

// NewCassandraStore creates a CassandraStore and starts its async fingerprint worker.
func NewCassandraStore(session *gocql.Session, keyspace, writeCL string) *CassandraStore {
	cl, serialCL, useLWT, _ := ParseConsistency(writeCL)
	cs := &CassandraStore{
		session:  session,
		keyspace: keyspace,
		writeCL:  cl,
		serialCL: serialCL,
		useLWT:   useLWT,
		fpCh:     make(chan fpItem, 4096),
		stopCh:   make(chan struct{}),
	}
	go cs.runFingerprintWorker()
	return cs
}

// Close stops the fingerprint worker and closes the Cassandra session.
func (s *CassandraStore) Close() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.session != nil {
			s.session.Close()
		}
	})
}

// InsertCompletedTxn inserts a completed transaction record into completed_txn.
func (s *CassandraStore) InsertCompletedTxn(ctx context.Context, ev CompletedTxnEvent) error {
	if s.session == nil {
		return nil
	}
	completedAt, err := time.Parse(time.RFC3339Nano, ev.CompletedAt)
	if err != nil {
		completedAt = time.Now().UTC()
	}
	createdAt := completedAt
	if ev.CreatedAtMs > 0 {
		createdAt = time.UnixMilli(ev.CreatedAtMs).UTC()
	}

	stmt := fmt.Sprintf(`INSERT INTO %s.completed_txn (
		txn_id, remitter_bank, beneficiary_bank, amount_minor, status,
		owner_dc, ingress_dc, epoch, seq, created_at, completed_at, run_id
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, s.keyspace)
	if s.useLWT {
		stmt += " IF NOT EXISTS"
	}
	q := s.session.Query(stmt,
		ev.TxnID, ev.RemitterBank, ev.BeneficiaryBank, ev.AmountMinor, ev.Status,
		ev.OwnerDC, ev.IngressDC, int(ev.Epoch), ev.Seq, createdAt, completedAt, ev.RunID,
	).WithContext(ctx).Consistency(s.writeCL)
	if s.useLWT {
		q = q.SerialConsistency(s.serialCL)
	}
	return q.Exec()
}

// UpsertAsync queues a non-blocking device_fingerprint upsert (intentional LWW for T11).
func (s *CassandraStore) UpsertAsync(deviceID, dc, txnID string, seenAt time.Time) {
	if s.session == nil || deviceID == "" {
		return
	}
	select {
	case s.fpCh <- fpItem{deviceID: deviceID, dc: dc, txnID: txnID, seenAt: seenAt}:
	default:
	}
}

func (s *CassandraStore) runFingerprintWorker() {
	stmt := fmt.Sprintf(
		`INSERT INTO %s.device_fingerprint (device_id, last_seen, last_dc, last_txn_id) VALUES (?, ?, ?, ?)`,
		s.keyspace,
	)
	for {
		select {
		case <-s.stopCh:
			return
		case item := <-s.fpCh:
			_ = s.session.Query(stmt, item.deviceID, item.seenAt, item.dc, item.txnID).
				Consistency(s.writeCL).Exec()
		}
	}
}

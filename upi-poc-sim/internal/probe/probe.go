package probe

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mdp/upi-poc-sim/internal/keydb"
)

var lagBuckets = []float64{0.5, 1, 2, 5, 10, 15, 20, 30, 40, 50, 75, 100, 150, 250, 500, 1000, 2500, 5000}

// Metrics holds Prometheus histograms exported by lag-probe.
type Metrics struct {
	KeyDBReplLagMs *prometheus.HistogramVec
	KafkaMM2LagMs  *prometheus.HistogramVec
}

// NewMetrics registers lag-probe metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		KeyDBReplLagMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "keydb_repl_lag_ms",
			Help:    "KeyDB active-replica replication lag in milliseconds.",
			Buckets: lagBuckets,
		}, []string{"src", "dst", "method"}),
		KafkaMM2LagMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "kafka_mm2_lag_ms",
			Help:    "Kafka MirrorMaker 2 replication lag in milliseconds.",
			Buckets: lagBuckets,
		}, []string{"src", "dst"}),
	}
	reg.MustRegister(m.KeyDBReplLagMs, m.KafkaMM2LagMs)
	return m
}

// Config configures Prober.
type Config struct {
	DCID          string
	PeerDCs       []string
	KeyDB         *redis.Client
	KafkaBrokers  []string
	ClockOffsets  map[string]float64 // optional peer clock offset correction in ms
	WriteInterval time.Duration
	PollInterval  time.Duration
	ProbeTTL      time.Duration
	Metrics       *Metrics
}

// Prober measures KeyDB (one-way + round-trip ack) and Kafka MM2 replication lag.
type Prober struct {
	cfg      Config
	seq      atomic.Int64
	kSeq     atomic.Int64
	mu       sync.Mutex
	sentAt   map[int64]time.Time
	lastSeen map[string]int64
	ackSeen  map[string]map[int64]bool
}

// NewProber constructs a Prober.
func NewProber(cfg Config) *Prober {
	if cfg.WriteInterval <= 0 {
		cfg.WriteInterval = 100 * time.Millisecond
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Millisecond
	}
	if cfg.ProbeTTL <= 0 {
		cfg.ProbeTTL = 10 * time.Minute
	}
	if cfg.ClockOffsets == nil {
		cfg.ClockOffsets = map[string]float64{}
	}
	lastSeen := make(map[string]int64, len(cfg.PeerDCs))
	ackSeen := make(map[string]map[int64]bool, len(cfg.PeerDCs))
	for _, p := range cfg.PeerDCs {
		lastSeen[p] = 0
		ackSeen[p] = map[int64]bool{}
	}
	return &Prober{
		cfg:      cfg,
		sentAt:   make(map[int64]time.Time),
		lastSeen: lastSeen,
		ackSeen:  ackSeen,
	}
}

// Run starts KeyDB and Kafka lag probing loops until ctx is canceled.
func (p *Prober) Run(ctx context.Context) {
	if p.cfg.KeyDB != nil {
		go p.runKeyDBWriter(ctx)
		go p.runKeyDBPoller(ctx)
	}
	if len(p.cfg.KafkaBrokers) > 0 {
		go p.runKafkaWriter(ctx)
		go p.runKafkaReader(ctx)
	}
	<-ctx.Done()
}

func (p *Prober) runKeyDBWriter(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.WriteInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			seq := p.seq.Add(1)
			now := time.Now()
			p.mu.Lock()
			p.sentAt[seq] = now
			// Keep bounded history for round-trip ack matching
			if len(p.sentAt) > 10000 {
				delete(p.sentAt, seq-10000)
			}
			p.mu.Unlock()

			key := keydb.KeyProbe(p.cfg.DCID, strconv.FormatInt(seq, 10))
			_ = p.cfg.KeyDB.Set(ctx, key, strconv.FormatInt(now.UnixNano(), 10), p.cfg.ProbeTTL).Err()
		}
	}
}

func (p *Prober) runKeyDBPoller(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.pollPeersOnce(ctx)
			p.pollAcksOnce(ctx)
		}
	}
}

func (p *Prober) pollPeersOnce(ctx context.Context) {
	for _, peer := range p.cfg.PeerDCs {
		p.mu.Lock()
		nextSeq := p.lastSeen[peer] + 1
		p.mu.Unlock()

		// Scan forward from nextSeq (or discover current max via SCAN if behind on startup)
		if nextSeq == 1 {
			if maxS := p.findLatestSeq(ctx, "probe:"+peer+":*"); maxS > 1 {
				nextSeq = maxS
			}
		}

		for {
			key := keydb.KeyProbe(peer, strconv.FormatInt(nextSeq, 10))
			val, err := p.cfg.KeyDB.Get(ctx, key).Result()
			if err != nil {
				break
			}
			sentNs, pErr := strconv.ParseInt(val, 10, 64)
			if pErr == nil {
				lagMs := float64(time.Now().UnixNano()-sentNs)/1e6 - p.cfg.ClockOffsets[peer]
				if lagMs < 0 {
					lagMs = 0
				}
				if p.cfg.Metrics != nil {
					p.cfg.Metrics.KeyDBReplLagMs.WithLabelValues(peer, p.cfg.DCID, "oneway").Observe(lagMs)
				}
			}
			// Write round-trip ack back to local KeyDB
			ackKey := keydb.KeyAck(p.cfg.DCID, peer, strconv.FormatInt(nextSeq, 10))
			_ = p.cfg.KeyDB.Set(ctx, ackKey, "1", p.cfg.ProbeTTL).Err()

			p.mu.Lock()
			p.lastSeen[peer] = nextSeq
			p.mu.Unlock()
			nextSeq++
		}
	}
}

func (p *Prober) pollAcksOnce(ctx context.Context) {
	p.mu.Lock()
	snapshot := make(map[int64]time.Time, len(p.sentAt))
	for seq, t := range p.sentAt {
		snapshot[seq] = t
	}
	p.mu.Unlock()

	for seq, tSent := range snapshot {
		if time.Since(tSent) > 30*time.Second {
			continue
		}
		for _, peer := range p.cfg.PeerDCs {
			p.mu.Lock()
			seen := p.ackSeen[peer][seq]
			p.mu.Unlock()
			if seen {
				continue
			}
			ackKey := keydb.KeyAck(peer, p.cfg.DCID, strconv.FormatInt(seq, 10))
			n, err := p.cfg.KeyDB.Exists(ctx, ackKey).Result()
			if err == nil && n > 0 {
				rttMs := float64(time.Since(tSent).Microseconds()) / 1000.0
				if p.cfg.Metrics != nil {
					p.cfg.Metrics.KeyDBReplLagMs.WithLabelValues(p.cfg.DCID, peer, "rtt").Observe(rttMs)
				}
				p.mu.Lock()
				p.ackSeen[peer][seq] = true
				p.mu.Unlock()
			}
		}
	}
}

func (p *Prober) findLatestSeq(ctx context.Context, pattern string) int64 {
	var cursor uint64
	var maxSeq int64
	for {
		keys, next, err := p.cfg.KeyDB.Scan(ctx, cursor, pattern, 200).Result()
		if err != nil {
			return maxSeq
		}
		for _, k := range keys {
			var idx int
			for i := len(k) - 1; i >= 0; i-- {
				if k[i] == ':' {
					idx = i + 1
					break
				}
			}
			if idx > 0 {
				if s, err := strconv.ParseInt(k[idx:], 10, 64); err == nil && s > maxSeq {
					maxSeq = s
				}
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return maxSeq
}

type kafkaProbeMsg struct {
	SrcDC      string `json:"srcDc"`
	Seq        int64  `json:"seq"`
	SentUnixNs int64  `json:"sentUnixNs"`
}

func (p *Prober) runKafkaWriter(ctx context.Context) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(p.cfg.KafkaBrokers...))
	if err != nil {
		return
	}
	defer cl.Close()

	ticker := time.NewTicker(p.cfg.WriteInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			seq := p.kSeq.Add(1)
			raw, _ := json.Marshal(kafkaProbeMsg{
				SrcDC:      p.cfg.DCID,
				Seq:        seq,
				SentUnixNs: time.Now().UnixNano(),
			})
			_ = cl.ProduceSync(ctx, &kgo.Record{
				Topic: "probe.lag",
				Key:   []byte(p.cfg.DCID),
				Value: raw,
			})
		}
	}
}

func (p *Prober) runKafkaReader(ctx context.Context) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(p.cfg.KafkaBrokers...),
		kgo.ConsumerGroup("lag-probe-"+p.cfg.DCID),
		kgo.ConsumeTopics(`^([a-z0-9-]+\.)?probe\.lag$`),
		kgo.ConsumeRegex(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		return
	}
	defer cl.Close()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			var msg kafkaProbeMsg
			if err := json.Unmarshal(rec.Value, &msg); err != nil {
				return
			}
			if msg.SrcDC == "" || msg.SrcDC == p.cfg.DCID {
				return
			}
			lagMs := float64(time.Now().UnixNano()-msg.SentUnixNs)/1e6 - p.cfg.ClockOffsets[msg.SrcDC]
			if lagMs < 0 {
				lagMs = 0
			}
			if p.cfg.Metrics != nil {
				p.cfg.Metrics.KafkaMM2LagMs.WithLabelValues(msg.SrcDC, p.cfg.DCID).Observe(lagMs)
			}
		})
	}
}

// ComputeOneWayLagMs exposes one-way lag math for testing.
func ComputeOneWayLagMs(sentUnixNs, recvUnixNs int64, clockOffsetMs float64) float64 {
	lag := float64(recvUnixNs-sentUnixNs)/1e6 - clockOffsetMs
	if lag < 0 {
		return 0
	}
	return lag
}

// FormatProbeHealth renders quick JSON status.
func FormatProbeHealth(dc string, peers []string) string {
	return fmt.Sprintf(`{"status":"UP","dc":%q,"peers":%d}`, dc, len(peers))
}

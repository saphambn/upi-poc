package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
)

// PUMetrics defines all mandatory Prometheus metrics for pu-service.
type PUMetrics struct {
	TxnTotal         *prometheus.CounterVec
	TxnLatency       *prometheus.HistogramVec
	StageLatency     *prometheus.HistogramVec
	KeyDBScriptTotal *prometheus.CounterVec
	WaitAcks         prometheus.Histogram
	Inflight         *prometheus.GaugeVec
	NetDebitMinor    *prometheus.GaugeVec
	OwnershipEpoch   *prometheus.GaugeVec
	FencedTotal      *prometheus.CounterVec
	OutboxLag        *prometheus.GaugeVec
	CreditApplyLag   prometheus.Histogram
	RecoveryActions  *prometheus.CounterVec
	PaySyncTimeouts  *prometheus.CounterVec
}

var latencyBuckets = []float64{
	0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

// NewPUMetrics registers and returns pu-service Prometheus metrics against reg.
func NewPUMetrics(reg prometheus.Registerer) *PUMetrics {
	m := &PUMetrics{
		TxnTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "upi_txn_total",
			Help: "Total transactions processed by PU.",
		}, []string{"ingress_dc", "owner_dc", "status", "code", "mode"}),
		TxnLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "upi_txn_latency_seconds",
			Help:    "End-to-end transaction latency observed by PU.",
			Buckets: latencyBuckets,
		}, []string{"ingress_dc", "owner_dc", "status"}),
		StageLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "upi_stage_latency_seconds",
			Help:    "Latency per processing stage (forward, reserve, debit, credit, finalize, wait).",
			Buckets: latencyBuckets,
		}, []string{"stage"}),
		KeyDBScriptTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "upi_keydb_script_total",
			Help: "Count of KeyDB Lua script executions by script and result.",
		}, []string{"script", "result"}),
		WaitAcks: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "upi_wait_acks",
			Help:    "Number of replicas acknowledging KeyDB WAIT.",
			Buckets: []float64{0, 1, 2, 3},
		}),
		Inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "upi_inflight",
			Help: "In-flight transaction gauge by bank and state.",
		}, []string{"bank", "state"}),
		NetDebitMinor: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "upi_net_debit_minor",
			Help: "Current Net Debit read periodically from local KeyDB.",
		}, []string{"bank", "site"}),
		OwnershipEpoch: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "upi_ownership_epoch",
			Help: "Current ownership epoch per bank and owner DC.",
		}, []string{"bank", "owner_dc"}),
		FencedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "upi_fenced_total",
			Help: "Fenced operations by bank and reason (epoch, zk_suspended, not_owner).",
		}, []string{"bank", "reason"}),
		OutboxLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "upi_outbox_lag",
			Help: "Pending un-acked entries in outbox:{dc} stream.",
		}, []string{"dc"}),
		CreditApplyLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "upi_credit_apply_lag_seconds",
			Help:    "Time from completedAt to applying credit at beneficiary home DC.",
			Buckets: latencyBuckets,
		}),
		RecoveryActions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "upi_recovery_actions_total",
			Help: "Recovery worker state transitions.",
		}, []string{"from_state", "to_state"}),
		PaySyncTimeouts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "upi_pay_sync_timeout_total",
			Help: "Requests answered PENDING because PAY_SYNC_TIMEOUT_MS elapsed (final outcome is counted in upi_txn_total).",
		}, []string{"ingress_dc", "owner_dc"}),
	}

	reg.MustRegister(
		m.TxnTotal,
		m.TxnLatency,
		m.StageLatency,
		m.KeyDBScriptTotal,
		m.WaitAcks,
		m.Inflight,
		m.NetDebitMinor,
		m.OwnershipEpoch,
		m.FencedTotal,
		m.OutboxLag,
		m.CreditApplyLag,
		m.RecoveryActions,
		m.PaySyncTimeouts,
	)
	return m
}

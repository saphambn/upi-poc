package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// WriteMode defines the transaction write/routing strategy for pu-service.
type WriteMode string

const (
	ModeMultiWriter      WriteMode = "multi-writer"
	ModeSingleWriter     WriteMode = "single-writer"
	ModeSingleWriterWait WriteMode = "single-writer-wait"
)

// Valid reports whether m is a supported WriteMode.
func (m WriteMode) Valid() bool {
	switch m {
	case ModeMultiWriter, ModeSingleWriter, ModeSingleWriterWait:
		return true
	default:
		return false
	}
}

// BankHomeConfig describes a bank's home DC, optional standby DC, and initial cap.
type BankHomeConfig struct {
	HomeDC    string `yaml:"homeDc" json:"homeDc"`
	StandbyDC string `yaml:"standbyDc" json:"standbyDc"`
	CapMinor  int64  `yaml:"capMinor" json:"capMinor"`
}

// HomeDCMap maps bank codes (e.g. BANK01..BANK12) to their DC configuration.
type HomeDCMap struct {
	DCs   []string                  `yaml:"dcs" json:"dcs"`
	Banks map[string]BankHomeConfig `yaml:"banks" json:"banks"`
}

// LoadHomeDCMap parses home_dc_map.yaml from disk.
func LoadHomeDCMap(path string) (*HomeDCMap, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read home dc map %q: %w", path, err)
	}
	var m HomeDCMap
	if err := yaml.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("parse home dc map %q: %w", path, err)
	}
	if len(m.Banks) == 0 {
		return nil, fmt.Errorf("home dc map %q contains no banks", path)
	}
	if len(m.DCs) == 0 {
		seen := map[string]struct{}{}
		for _, b := range m.Banks {
			if b.HomeDC != "" {
				seen[b.HomeDC] = struct{}{}
			}
		}
		for dc := range seen {
			m.DCs = append(m.DCs, dc)
		}
	}
	return &m, nil
}

// BanksForDC returns sorted or deterministic list of banks whose HomeDC equals dc.
func (m *HomeDCMap) BanksForDC(dc string) []string {
	var out []string
	for bank, cfg := range m.Banks {
		if cfg.HomeDC == dc {
			out = append(out, bank)
		}
	}
	return out
}

// ScenarioConfig models loadgen-agent and ctl scenario YAML files.
type ScenarioConfig struct {
	Scenario            string            `yaml:"scenario" json:"scenario"`
	RunID               string            `yaml:"runId" json:"runId"`
	Mode                WriteMode         `yaml:"mode,omitempty" json:"mode,omitempty"`
	TPSPerAgent         float64           `yaml:"tpsPerAgent" json:"tpsPerAgent"`
	RampSeconds         int               `yaml:"rampSeconds" json:"rampSeconds"`
	DurationSeconds     int               `yaml:"durationSeconds" json:"durationSeconds"`
	Banks               ScenarioBankDist  `yaml:"banks" json:"banks"`
	CrossHomeRatio      float64           `yaml:"crossHomeRatio" json:"crossHomeRatio"`
	DuplicateRetryRatio float64           `yaml:"duplicateRetryRatio" json:"duplicateRetryRatio"`
	DuplicateDelayMs    int               `yaml:"duplicateDelayMs" json:"duplicateDelayMs"`
	AmountMinor         AmountRange       `yaml:"amountMinor" json:"amountMinor"`
	RequestTimeoutMs    int               `yaml:"requestTimeoutMs" json:"requestTimeoutMs"`
	MaxInFlight         int               `yaml:"maxInFlight" json:"maxInFlight"`
	PSPID               string            `yaml:"pspId,omitempty" json:"pspId,omitempty"`
	RoutingHeader       string            `yaml:"routingHeader,omitempty" json:"routingHeader,omitempty"`
	ExtraHeaders        map[string]string `yaml:"extraHeaders,omitempty" json:"extraHeaders,omitempty"`
}

// ScenarioBankDist configures bank selection skew.
type ScenarioBankDist struct {
	Distribution string  `yaml:"distribution" json:"distribution"` // uniform | zipf
	ZipfS        float64 `yaml:"zipfS" json:"zipfS"`
	HotBank      string  `yaml:"hotBank" json:"hotBank"`
	HotShare     float64 `yaml:"hotShare" json:"hotShare"`
}

// AmountRange defines min/max amount in minor units.
type AmountRange struct {
	Min int64 `yaml:"min" json:"min"`
	Max int64 `yaml:"max" json:"max"`
}

// LoadScenario parses a scenario YAML file.
func LoadScenario(path string) (*ScenarioConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read scenario %q: %w", path, err)
	}
	return ParseScenario(raw)
}

// ParseScenario parses scenario YAML bytes and validates defaults.
func ParseScenario(raw []byte) (*ScenarioConfig, error) {
	var s ScenarioConfig
	if err := yaml.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("parse scenario yaml: %w", err)
	}
	if s.PSPID == "" {
		s.PSPID = "PSP01"
	}
	if s.RequestTimeoutMs <= 0 {
		s.RequestTimeoutMs = 6000
	}
	if s.MaxInFlight <= 0 {
		s.MaxInFlight = 2000
	}
	if s.AmountMinor.Min <= 0 {
		s.AmountMinor.Min = 10000
	}
	if s.AmountMinor.Max < s.AmountMinor.Min {
		s.AmountMinor.Max = s.AmountMinor.Min
	}
	if s.Banks.Distribution == "" {
		s.Banks.Distribution = "uniform"
	}
	if s.Banks.ZipfS <= 1.0 && s.Banks.Distribution == "zipf" {
		s.Banks.ZipfS = 1.1
	}
	return &s, nil
}

// PUConfig holds configuration for pu-service read strictly from environment variables.
// Secrets (KEYDB_PASSWORD, ADMIN_TOKEN) never have hardcoded defaults.
type PUConfig struct {
	DCID                  string
	InstanceID            string
	HTTPAddr              string
	Mode                  WriteMode
	HomeDCMapFile         string
	KeyDBURL              string
	KeyDBPassword         string
	KafkaBootstrap        []string
	CassandraContacts     []string
	CassandraLocalDC      string
	CassandraKeyspace     string
	CassandraWriteCL      string
	CassandraReadCL       string
	ZKConnect             []string
	ZKSessionTimeout      time.Duration
	LeaseGrace            time.Duration
	SafetyMarginMinor     int64
	BankSimURLs           map[string]string
	AdminToken            string
	OTELEndpoint          string
	OTELSamplerRatio      float64
	BankTimeout           time.Duration
	StatusCheckBackoffMin time.Duration
	StatusCheckBackoffMax time.Duration
	PaySyncTimeout        time.Duration
	WaitTimeout           time.Duration
	TxnTTL                time.Duration
	StuckAfter            time.Duration
	ReplayWindow          time.Duration
	AutoTakeover          bool
}

// LoadPUConfigFromEnv reads PUConfig from environment variables.
func LoadPUConfigFromEnv() (*PUConfig, error) {
	hostname, _ := os.Hostname()
	mode := WriteMode(EnvString("MODE", string(ModeSingleWriter)))
	if !mode.Valid() {
		return nil, fmt.Errorf("invalid MODE %q", mode)
	}

	bankURLs, err := ParseKeyValueCSV(os.Getenv("BANK_SIM_URLS"))
	if err != nil {
		return nil, fmt.Errorf("parse BANK_SIM_URLS: %w", err)
	}

	cfg := &PUConfig{
		DCID:                  EnvString("DC_ID", "dc-sg"),
		InstanceID:            EnvString("PU_INSTANCE_ID", hostname),
		HTTPAddr:              EnvString("HTTP_ADDR", ":8080"),
		Mode:                  mode,
		HomeDCMapFile:         EnvString("HOME_DC_MAP_FILE", "/etc/upi/home_dc_map.yaml"),
		KeyDBURL:              EnvString("KEYDB_URL", ""),
		KeyDBPassword:         os.Getenv("KEYDB_PASSWORD"),
		KafkaBootstrap:        SplitCSV(os.Getenv("KAFKA_BOOTSTRAP")),
		CassandraContacts:     SplitCSV(os.Getenv("CASSANDRA_CONTACT_POINTS")),
		CassandraLocalDC:      EnvString("CASSANDRA_LOCAL_DC", "dc_sg"),
		CassandraKeyspace:     EnvString("CASSANDRA_KEYSPACE", "upi_poc"),
		CassandraWriteCL:      EnvString("CASSANDRA_WRITE_CL", "LOCAL_QUORUM"),
		CassandraReadCL:       EnvString("CASSANDRA_READ_CL", "LOCAL_QUORUM"),
		ZKConnect:             SplitCSV(os.Getenv("ZK_CONNECT")),
		ZKSessionTimeout:      time.Duration(EnvInt("ZK_SESSION_TIMEOUT_MS", 10000)) * time.Millisecond,
		LeaseGrace:            time.Duration(EnvInt("LEASE_GRACE_MS", 10000)) * time.Millisecond,
		SafetyMarginMinor:     EnvInt64("SAFETY_MARGIN_MINOR", 500000000),
		BankSimURLs:           bankURLs,
		AdminToken:            os.Getenv("ADMIN_TOKEN"),
		OTELEndpoint:          os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		OTELSamplerRatio:      EnvFloat("OTEL_TRACES_SAMPLER_ARG", 1.0),
		BankTimeout:           time.Duration(EnvInt("BANK_TIMEOUT_MS", 3000)) * time.Millisecond,
		StatusCheckBackoffMin: time.Duration(EnvInt("STATUS_CHECK_BACKOFF_MS", 500)) * time.Millisecond,
		StatusCheckBackoffMax: time.Duration(EnvInt("STATUS_CHECK_BACKOFF_MAX_MS", 10000)) * time.Millisecond,
		PaySyncTimeout:        time.Duration(EnvInt("PAY_SYNC_TIMEOUT_MS", 5000)) * time.Millisecond,
		WaitTimeout:           time.Duration(EnvInt("WAIT_TIMEOUT_MS", 50)) * time.Millisecond,
		TxnTTL:                time.Duration(EnvInt("TXN_TTL_SEC", 172800)) * time.Second,
		StuckAfter:            time.Duration(EnvInt("STUCK_AFTER_MS", 10000)) * time.Millisecond,
		ReplayWindow:          time.Duration(EnvInt("REPLAY_WINDOW_MS", 600000)) * time.Millisecond,
		AutoTakeover:          EnvBool("AUTO_TAKEOVER", false),
	}

	if cfg.KeyDBURL == "" {
		return nil, fmt.Errorf("KEYDB_URL is required")
	}
	if cfg.AdminToken == "" {
		return nil, fmt.Errorf("ADMIN_TOKEN is required (must be provided via environment)")
	}
	if len(cfg.ZKConnect) == 0 {
		return nil, fmt.Errorf("ZK_CONNECT is required")
	}
	return cfg, nil
}

// EnvString returns env var key or fallback when unset/empty.
func EnvString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// EnvInt parses an integer env var or returns fallback.
func EnvInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

// EnvInt64 parses an int64 env var or returns fallback.
func EnvInt64(key string, fallback int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

// EnvFloat parses a float64 env var or returns fallback.
func EnvFloat(key string, fallback float64) float64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return f
}

// EnvBool parses a boolean env var or returns fallback.
func EnvBool(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

// SplitCSV splits a comma-separated list into trimmed non-empty elements.
func SplitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// ParseKeyValueCSV parses "K1=V1,K2=V2" mappings.
func ParseKeyValueCSV(raw string) (map[string]string, error) {
	res := make(map[string]string)
	for _, item := range SplitCSV(raw) {
		k, v, ok := strings.Cut(item, "=")
		if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return nil, fmt.Errorf("invalid key=value pair %q", item)
		}
		res[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return res, nil
}

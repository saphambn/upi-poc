package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/outbox"
	"github.com/mdp/upi-poc-sim/internal/ownership"
	"github.com/mdp/upi-poc-sim/internal/verifier"
)

func main() {
	root := &cobra.Command{
		Use:   "ctl",
		Short: "Orchestration and verification CLI for UPI multi-DC PoC",
	}

	root.AddCommand(
		cmdInit(),
		cmdMode(),
		cmdLimits(),
		cmdOwnership(),
		cmdTakeover(),
		cmdReconcile(),
		cmdFault(),
		cmdVerify(),
		cmdRun(),
	)

	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

func cmdInit() *cobra.Command {
	var homeMapPath string
	var zkConnect string
	var keydbMap string
	var cassContacts string
	var kafkaBootstrap string

	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize ZooKeeper ownership, KeyDB epochs/caps, Cassandra schema, and Kafka topics",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(cmd.Context(), 60*time.Second)
			defer cancel()

			homeMap, err := config.LoadHomeDCMap(homeMapPath)
			if err != nil {
				return err
			}

			kdbMap, err := parseKeyDBMap(ctx, keydbMap, os.Getenv("KEYDB_PASSWORD"))
			if err != nil {
				return err
			}
			defer closeKeyDBMap(kdbMap)

			stores := make(map[string]keydb.Store, len(kdbMap))
			for dc, cl := range kdbMap {
				stores[dc] = cl
			}

			zkServers := config.SplitCSV(zkConnect)
			zkConn, evCh, err := ownership.DefaultDial(zkServers, 10*time.Second)
			if err != nil {
				return fmt.Errorf("connect zookeeper: %w", err)
			}
			defer zkConn.Close()
			for ev := range evCh {
				if ev.State.String() == "StateHasSession" {
					break
				}
			}

			if err := ownership.InitClusterOwnership(ctx, zkConn, homeMap, stores); err != nil {
				return fmt.Errorf("init ownership: %w", err)
			}

			if contacts := config.SplitCSV(cassContacts); len(contacts) > 0 {
				dcRep := map[string]int{"dc_sg": 1, "dc_han": 1, "dc_hl": 1}
				if err := outbox.EnsureCassandraSchema(contacts, "upi_poc", dcRep); err != nil {
					return fmt.Errorf("init cassandra schema: %w", err)
				}
			}

			if brokers := config.SplitCSV(kafkaBootstrap); len(brokers) > 0 {
				if err := ensureKafkaTopics(ctx, brokers); err != nil {
					return fmt.Errorf("init kafka topics: %w", err)
				}
			}

			fmt.Println("Cluster initialization complete.")
			return nil
		},
	}

	cmd.Flags().StringVar(&homeMapPath, "home-map", config.EnvString("HOME_DC_MAP_FILE", "deploy/config/home_dc_map.yaml"), "Path to home_dc_map.yaml")
	cmd.Flags().StringVar(&zkConnect, "zk", os.Getenv("ZK_CONNECT"), "ZooKeeper hosts CSV")
	cmd.Flags().StringVar(&keydbMap, "keydbs", os.Getenv("KEYDB_URLS"), "DC=redis://host:port CSV")
	cmd.Flags().StringVar(&cassContacts, "cassandra", os.Getenv("CASSANDRA_CONTACT_POINTS"), "Cassandra contact points CSV")
	cmd.Flags().StringVar(&kafkaBootstrap, "kafka", os.Getenv("KAFKA_BOOTSTRAP"), "Kafka bootstrap servers CSV")
	return cmd
}

func cmdMode() *cobra.Command {
	var puURLs string
	cmd := &cobra.Command{
		Use:   "mode <multi-writer|single-writer|single-writer-wait>",
		Short: "Switch write mode across PU instances",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			mode := config.WriteMode(args[0])
			if !mode.Valid() {
				return fmt.Errorf("invalid mode %q", args[0])
			}
			for _, u := range config.SplitCSV(puURLs) {
				if err := callAdminJSON(http.MethodPut, strings.TrimRight(u, "/")+"/admin/v1/mode", map[string]any{"mode": mode}, nil); err != nil {
					return err
				}
			}
			fmt.Printf("Switched all PUs to mode %s\n", mode)
			return nil
		},
	}
	cmd.Flags().StringVar(&puURLs, "pus", os.Getenv("PU_URLS"), "Comma-separated PU base URLs")
	return cmd
}

func cmdLimits() *cobra.Command {
	var puURLs string
	cmd := &cobra.Command{
		Use:   "limits <bank> <capMinor>",
		Short: "Update bank Net Debit cap across PUs",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			var capMinor int64
			if _, err := fmt.Sscan(args[1], &capMinor); err != nil {
				return err
			}
			for _, u := range config.SplitCSV(puURLs) {
				if err := callAdminJSON(http.MethodPut, fmt.Sprintf("%s/admin/v1/limits/%s", strings.TrimRight(u, "/"), args[0]), map[string]any{"capMinor": capMinor}, nil); err != nil {
					return err
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&puURLs, "pus", os.Getenv("PU_URLS"), "Comma-separated PU base URLs")
	return cmd
}

func cmdOwnership() *cobra.Command {
	var puURL string
	cmd := &cobra.Command{
		Use:   "ownership",
		Short: "Query ownership table from a PU",
		RunE: func(_ *cobra.Command, _ []string) error {
			var out any
			if err := callAdminJSON(http.MethodGet, strings.TrimRight(puURL, "/")+"/admin/v1/ownership", nil, &out); err != nil {
				return err
			}
			b, _ := json.MarshalIndent(out, "", "  ")
			fmt.Println(string(b))
			return nil
		},
	}
	cmd.Flags().StringVar(&puURL, "pu", os.Getenv("PU_URL"), "PU base URL")
	return cmd
}

func cmdTakeover() *cobra.Command {
	var puURL, bank, takeoverFile string
	var leaseGraceMs int64
	cmd := &cobra.Command{
		Use:   "takeover",
		Short: "Trigger bank ownership takeover on target PU and log event for I5 verification",
		RunE: func(_ *cobra.Command, _ []string) error {
			var rec ownership.OwnerRecord
			if err := callAdminJSON(http.MethodPost, fmt.Sprintf("%s/admin/v1/ownership/%s/takeover", strings.TrimRight(puURL, "/"), bank), nil, &rec); err != nil {
				return err
			}
			ev := verifier.TakeoverEvent{
				Bank:         bank,
				NewEpoch:     rec.Epoch,
				TakeoverAtMs: time.Now().UnixMilli(),
				LeaseGraceMs: leaseGraceMs,
			}
			if takeoverFile != "" {
				_ = appendTakeoverEvent(takeoverFile, ev)
			}
			b, _ := json.MarshalIndent(rec, "", "  ")
			fmt.Println(string(b))
			return nil
		},
	}
	cmd.Flags().StringVar(&puURL, "pu", os.Getenv("PU_URL"), "Target PU base URL")
	cmd.Flags().StringVar(&bank, "bank", "", "Bank code (e.g. BANK05)")
	cmd.Flags().StringVar(&takeoverFile, "takeover-log", "", "JSON file tracking takeover events for I5")
	cmd.Flags().Int64Var(&leaseGraceMs, "grace-ms", 10000, "LEASE_GRACE_MS")
	_ = cmd.MarkFlagRequired("bank")
	return cmd
}

func cmdReconcile() *cobra.Command {
	var puURL, bank string
	cmd := &cobra.Command{
		Use:   "reconcile",
		Short: "Reconcile bank and clear temporary takeover safety margin",
		RunE: func(_ *cobra.Command, _ []string) error {
			var out any
			if err := callAdminJSON(http.MethodPost, fmt.Sprintf("%s/admin/v1/ownership/%s/reconcile", strings.TrimRight(puURL, "/"), bank), nil, &out); err != nil {
				return err
			}
			b, _ := json.MarshalIndent(out, "", "  ")
			fmt.Println(string(b))
			return nil
		},
	}
	cmd.Flags().StringVar(&puURL, "pu", os.Getenv("PU_URL"), "Target PU base URL")
	cmd.Flags().StringVar(&bank, "bank", "", "Bank code")
	_ = cmd.MarkFlagRequired("bank")
	return cmd
}

func cmdFault() *cobra.Command {
	var puURL, fType, bank, op, stage string
	var durationMs, delayMs int64
	var count int
	cmd := &cobra.Command{
		Use:   "fault",
		Short: "Inject runtime fault into a PU instance",
		RunE: func(_ *cobra.Command, _ []string) error {
			body := map[string]any{
				"type":       fType,
				"durationMs": durationMs,
				"delayMs":    delayMs,
				"bank":       bank,
				"op":         op,
				"stage":      stage,
				"count":      count,
			}
			var out any
			if err := callAdminJSON(http.MethodPost, strings.TrimRight(puURL, "/")+"/admin/v1/fault", body, &out); err != nil {
				return err
			}
			b, _ := json.MarshalIndent(out, "", "  ")
			fmt.Println(string(b))
			return nil
		},
	}
	cmd.Flags().StringVar(&puURL, "pu", os.Getenv("PU_URL"), "Target PU base URL")
	cmd.Flags().StringVar(&fType, "type", "", "pause|slow_keydb|drop_bank_calls|crash_after_stage|zk_disconnect")
	cmd.Flags().Int64Var(&durationMs, "duration-ms", 5000, "Fault duration ms")
	cmd.Flags().Int64Var(&delayMs, "delay-ms", 50, "slow_keydb delay ms")
	cmd.Flags().StringVar(&bank, "bank", "", "Target bank")
	cmd.Flags().StringVar(&op, "op", "", "Target op (debit|credit|reverse|status)")
	cmd.Flags().StringVar(&stage, "stage", "", "crash_after_stage target stage")
	cmd.Flags().IntVar(&count, "count", 1, "crash trigger count")
	_ = cmd.MarkFlagRequired("type")
	return cmd
}

func cmdVerify() *cobra.Command {
	var (
		runID            string
		mode             string
		homeMapPath      string
		keydbMap         string
		bankPGMap        string
		urcsDSN          string
		cassContacts     string
		kafkaBootstrap   string
		zkConnect        string
		loadgenLogs      string
		takeoverFile     string
		promOutFile      string
		waitDrain        bool
		drainTimeoutSec  int
		failOnViolation  bool
	)

	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Run invariant checks (I1-I6) and emit JSON report + Prometheus metrics",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Duration(drainTimeoutSec+120)*time.Second)
			defer cancel()

			reg := prometheus.NewRegistry()
			metrics := verifier.NewMetrics(reg)

			ts, cleanup, err := buildTargetSet(ctx, targetSetArgs{
				RunID:          runID,
				HomeMapPath:    homeMapPath,
				KeyDBMap:       keydbMap,
				BankPGMap:      bankPGMap,
				URCSDSN:        urcsDSN,
				CassContacts:   cassContacts,
				KafkaBootstrap: kafkaBootstrap,
				ZKConnect:      zkConnect,
				LoadgenLogs:    loadgenLogs,
				TakeoverFile:   takeoverFile,
				Metrics:        metrics,
			})
			if err != nil {
				return err
			}
			defer cleanup()

			drained := false
			if waitDrain {
				drained, _ = verifier.WaitDrain(ctx, ts, time.Duration(drainTimeoutSec)*time.Second)
			} else {
				drained, _ = verifier.CheckDrained(ctx, ts)
			}

			rep, err := verifier.Run(ctx, ts, verifier.Mode(mode), drained)
			if err != nil {
				return err
			}
			b, _ := json.MarshalIndent(rep, "", "  ")
			fmt.Println(string(b))

			if promOutFile != "" {
				_ = writePrometheusTextfile(reg, promOutFile)
			}

			if failOnViolation {
				for _, inv := range rep.Invariants {
					if !inv.Pass {
						return fmt.Errorf("invariant %s failed with %d violations", inv.ID, inv.Violations)
					}
				}
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&runID, "run-id", "manual-verify", "Run identifier")
	cmd.Flags().StringVar(&mode, "mode", "full", "periodic|full")
	cmd.Flags().StringVar(&homeMapPath, "home-map", config.EnvString("HOME_DC_MAP_FILE", "deploy/config/home_dc_map.yaml"), "Path to home_dc_map.yaml")
	cmd.Flags().StringVar(&keydbMap, "keydbs", os.Getenv("KEYDB_URLS"), "DC=redis://host:port CSV")
	cmd.Flags().StringVar(&bankPGMap, "bank-pgs", os.Getenv("BANK_PG_DSNS"), "BANK=postgres://... CSV")
	cmd.Flags().StringVar(&urcsDSN, "urcs-pg", os.Getenv("URCS_POSTGRES_DSN"), "URCS Postgres DSN")
	cmd.Flags().StringVar(&cassContacts, "cassandra", os.Getenv("CASSANDRA_CONTACT_POINTS"), "Cassandra contact points CSV")
	cmd.Flags().StringVar(&kafkaBootstrap, "kafka", os.Getenv("KAFKA_BOOTSTRAP"), "Kafka bootstrap CSV")
	cmd.Flags().StringVar(&zkConnect, "zk", os.Getenv("ZK_CONNECT"), "ZooKeeper hosts CSV")
	cmd.Flags().StringVar(&loadgenLogs, "loadgen-logs", "", "Comma-separated loadgen .ndjson.gz files")
	cmd.Flags().StringVar(&takeoverFile, "takeover-log", "", "Takeover events JSON file")
	cmd.Flags().StringVar(&promOutFile, "prom-out", "", "Optional textfile output for verifier_violations_total")
	cmd.Flags().BoolVar(&waitDrain, "wait-drain", false, "Wait up to --drain-timeout-sec for system drain before verify")
	cmd.Flags().IntVar(&drainTimeoutSec, "drain-timeout-sec", 600, "Max seconds to wait for drain")
	cmd.Flags().BoolVar(&failOnViolation, "fail-on-violation", false, "Exit non-zero if any invariant fails")
	return cmd
}

func cmdRun() *cobra.Command {
	var (
		scenarioPath   string
		puURLs         string
		agentURLs      string
		outDir         string
		homeMapPath    string
		keydbMap       string
		bankPGMap      string
		urcsDSN        string
		cassContacts   string
		kafkaBootstrap string
		zkConnect      string
	)

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Orchestrate a full test run: set mode, start loadgen agents, run periodic verify, drain, full verify, and bundle artifacts",
		RunE: func(cmd *cobra.Command, _ []string) error {
			sc, err := config.LoadScenario(scenarioPath)
			if err != nil {
				return err
			}
			if sc.Mode != "" {
				for _, u := range config.SplitCSV(puURLs) {
					if err := callAdminJSON(http.MethodPut, strings.TrimRight(u, "/")+"/admin/v1/mode", map[string]any{"mode": sc.Mode}, nil); err != nil {
						return fmt.Errorf("set mode on %s: %w", u, err)
					}
				}
			}

			rawScenario, err := os.ReadFile(scenarioPath)
			if err != nil {
				return err
			}

			agents := config.SplitCSV(agentURLs)
			for _, ag := range agents {
				if err := postRaw(strings.TrimRight(ag, "/")+"/run", rawScenario); err != nil {
					return fmt.Errorf("start loadgen %s: %w", ag, err)
				}
			}

			// Periodic 1-minute I3+I5 verification while load runs
			runCtx, cancelRun := context.WithTimeout(cmd.Context(), time.Duration(sc.DurationSeconds+120)*time.Second)
			defer cancelRun()

			ts, cleanup, err := buildTargetSet(runCtx, targetSetArgs{
				RunID:          sc.RunID,
				HomeMapPath:    homeMapPath,
				KeyDBMap:       keydbMap,
				BankPGMap:      bankPGMap,
				URCSDSN:        urcsDSN,
				CassContacts:   cassContacts,
				KafkaBootstrap: kafkaBootstrap,
				ZKConnect:      zkConnect,
			})
			if err != nil {
				return err
			}
			defer cleanup()

			periodicTicker := time.NewTicker(60 * time.Second)
			defer periodicTicker.Stop()

			for {
				allDone := true
				var logFiles []string
				for _, ag := range agents {
					st, err := getAgentStatus(ag)
					if err != nil {
						allDone = false
						continue
					}
					if st.Running {
						allDone = false
					} else if st.LastSummary != nil && st.LastSummary.LogFile != "" {
						logFiles = append(logFiles, st.LastSummary.LogFile)
					} else {
						logFiles = append(logFiles, "")
					}
				}
				if allDone {
					// Each agent wrote its log on its own host; fetch them into the bundle.
					local, err := collectAgentLogs(agents, logFiles, filepath.Join(outDir, sc.RunID, "loadgen"))
					if err != nil {
						return err
					}
					ts.LoadgenLogFiles = local
					break
				}
				select {
				case <-runCtx.Done():
					return runCtx.Err()
				case <-periodicTicker.C:
					if rep, err := verifier.Run(runCtx, ts, verifier.ModePeriodic, false); err == nil {
						b, _ := json.Marshal(rep)
						log.Printf("periodic verify: %s", string(b))
					}
				case <-time.After(2 * time.Second):
				}
			}

			drainCtx, cancelDrain := context.WithTimeout(cmd.Context(), 11*time.Minute)
			defer cancelDrain()
			drained, _ := verifier.WaitDrain(drainCtx, ts, 10*time.Minute)

			finalRep, err := verifier.Run(drainCtx, ts, verifier.ModeFull, drained)
			if err != nil {
				return err
			}

			bundleDir := filepath.Join(outDir, sc.RunID)
			if err := os.MkdirAll(bundleDir, 0o755); err != nil {
				return err
			}
			repBytes, _ := json.MarshalIndent(finalRep, "", "  ")
			if err := os.WriteFile(filepath.Join(bundleDir, "verifier-report.json"), repBytes, 0o644); err != nil {
				return err
			}
			_ = os.WriteFile(filepath.Join(bundleDir, "scenario.yaml"), rawScenario, 0o644)
			fmt.Println(string(repBytes))
			return nil
		},
	}

	cmd.Flags().StringVar(&scenarioPath, "scenario", "", "Scenario YAML path")
	cmd.Flags().StringVar(&puURLs, "pus", os.Getenv("PU_URLS"), "PU URLs CSV")
	cmd.Flags().StringVar(&agentURLs, "agents", os.Getenv("LOADGEN_URLS"), "loadgen-agent URLs CSV")
	cmd.Flags().StringVar(&outDir, "out-dir", "./runs", "Bundle output directory")
	cmd.Flags().StringVar(&homeMapPath, "home-map", config.EnvString("HOME_DC_MAP_FILE", "deploy/config/home_dc_map.yaml"), "Path to home_dc_map.yaml")
	cmd.Flags().StringVar(&keydbMap, "keydbs", os.Getenv("KEYDB_URLS"), "DC=redis://host:port CSV")
	cmd.Flags().StringVar(&bankPGMap, "bank-pgs", os.Getenv("BANK_PG_DSNS"), "BANK=postgres://... CSV")
	cmd.Flags().StringVar(&urcsDSN, "urcs-pg", os.Getenv("URCS_POSTGRES_DSN"), "URCS Postgres DSN")
	cmd.Flags().StringVar(&cassContacts, "cassandra", os.Getenv("CASSANDRA_CONTACT_POINTS"), "Cassandra contact points CSV")
	cmd.Flags().StringVar(&kafkaBootstrap, "kafka", os.Getenv("KAFKA_BOOTSTRAP"), "Kafka bootstrap CSV")
	cmd.Flags().StringVar(&zkConnect, "zk", os.Getenv("ZK_CONNECT"), "ZooKeeper hosts CSV")
	_ = cmd.MarkFlagRequired("scenario")
	return cmd
}

type targetSetArgs struct {
	RunID          string
	HomeMapPath    string
	KeyDBMap       string
	BankPGMap      string
	URCSDSN        string
	CassContacts   string
	KafkaBootstrap string
	ZKConnect      string
	LoadgenLogs    string
	TakeoverFile   string
	Metrics        *verifier.Metrics
}

func buildTargetSet(ctx context.Context, a targetSetArgs) (verifier.TargetSet, func(), error) {
	var cleanups []func()
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}

	homeMap, err := config.LoadHomeDCMap(a.HomeMapPath)
	if err != nil {
		return verifier.TargetSet{}, cleanup, err
	}

	kdbClients, err := parseKeyDBMap(ctx, a.KeyDBMap, os.Getenv("KEYDB_PASSWORD"))
	if err != nil {
		return verifier.TargetSet{}, cleanup, err
	}
	cleanups = append(cleanups, func() { closeKeyDBMap(kdbClients) })
	kdbRaw := make(map[string]*redis.Client, len(kdbClients))
	for dc, c := range kdbClients {
		kdbRaw[dc] = c.Raw()
	}

	bankPGs := map[string]*pgxpool.Pool{}
	poolCache := map[string]*pgxpool.Pool{}
	pgPairs, err := config.ParseKeyValueCSV(a.BankPGMap)
	if err != nil {
		cleanup()
		return verifier.TargetSet{}, cleanup, err
	}
	for bank, dsn := range pgPairs {
		p, ok := poolCache[dsn]
		if !ok {
			p, err = pgxpool.New(ctx, dsn)
			if err != nil {
				cleanup()
				return verifier.TargetSet{}, cleanup, err
			}
			poolCache[dsn] = p
			cleanups = append(cleanups, p.Close)
		}
		bankPGs[bank] = p
	}

	var urcsPG *pgxpool.Pool
	if a.URCSDSN != "" {
		urcsPG, err = pgxpool.New(ctx, a.URCSDSN)
		if err != nil {
			cleanup()
			return verifier.TargetSet{}, cleanup, err
		}
		cleanups = append(cleanups, urcsPG.Close)
	}

	var cassSess *gocql.Session
	if contacts := config.SplitCSV(a.CassContacts); len(contacts) > 0 {
		cassSess, err = outbox.NewCassandraSession(contacts, "", "upi_poc", "LOCAL_QUORUM", "LOCAL_QUORUM")
		if err != nil {
			cleanup()
			return verifier.TargetSet{}, cleanup, err
		}
		cleanups = append(cleanups, cassSess.Close)
	}

	var owners map[string]string
	if zkList := config.SplitCSV(a.ZKConnect); len(zkList) > 0 {
		owners, _ = verifier.FetchOwnersFromZK(zkList, homeMap)
	}

	var takeovers []verifier.TakeoverEvent
	if a.TakeoverFile != "" {
		if raw, err := os.ReadFile(a.TakeoverFile); err == nil {
			_ = json.Unmarshal(raw, &takeovers)
		}
	}

	return verifier.TargetSet{
		RunID:            a.RunID,
		HomeMap:          homeMap,
		KeyDBByDC:        kdbRaw,
		BankPGByBank:     bankPGs,
		URCSPG:           urcsPG,
		CassandraSession: cassSess,
		CassandraKS:      "upi_poc",
		KafkaBrokers:     config.SplitCSV(a.KafkaBootstrap),
		LoadgenLogFiles:  config.SplitCSV(a.LoadgenLogs),
		Takeovers:        takeovers,
		OwnerDCByBank:    owners,
		Metrics:          a.Metrics,
	}, cleanup, nil
}

func parseKeyDBMap(ctx context.Context, raw, password string) (map[string]*keydb.Client, error) {
	pairs, err := config.ParseKeyValueCSV(raw)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*keydb.Client, len(pairs))
	for dc, url := range pairs {
		cl, err := keydb.NewClient(ctx, url, password)
		if err != nil {
			closeKeyDBMap(out)
			return nil, fmt.Errorf("connect keydb %s: %w", dc, err)
		}
		out[dc] = cl
	}
	return out, nil
}

func closeKeyDBMap(m map[string]*keydb.Client) {
	for _, c := range m {
		_ = c.Close()
	}
}

func ensureKafkaTopics(ctx context.Context, brokers []string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()

	adm := kadm.NewClient(cl)
	specs := []struct {
		name       string
		partitions int32
	}{
		{"txn.completed", 12},
		{"credit.events", 12},
		{"probe.lag", 3},
	}
	for _, s := range specs {
		res, err := adm.CreateTopics(ctx, s.partitions, 1, nil, s.name)
		if err != nil {
			return err
		}
		for _, t := range res {
			if t.Err != nil && !strings.Contains(t.Err.Error(), "TOPIC_ALREADY_EXISTS") {
				return fmt.Errorf("create topic %s: %w", s.name, t.Err)
			}
		}
	}
	return nil
}

func callAdminJSON(method, url string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		return err
	}
	if tok := os.Getenv("ADMIN_TOKEN"); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s HTTP %d: %s", method, url, resp.StatusCode, string(raw))
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func postRaw(url string, raw []byte) error {
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Post(url, "application/x-yaml", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST %s HTTP %d: %s", url, resp.StatusCode, string(b))
	}
	return nil
}

type agentStatusResp struct {
	Running     bool `json:"running"`
	LastSummary *struct {
		LogFile string `json:"logFile"`
	} `json:"lastSummary"`
}

func getAgentStatus(baseURL string) (*agentStatusResp, error) {
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(strings.TrimRight(baseURL, "/") + "/status")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var st agentStatusResp
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

func appendTakeoverEvent(file string, ev verifier.TakeoverEvent) error {
	var list []verifier.TakeoverEvent
	if raw, err := os.ReadFile(file); err == nil {
		_ = json.Unmarshal(raw, &list)
	}
	list = append(list, ev)
	b, _ := json.MarshalIndent(list, "", "  ")
	return os.WriteFile(file, b, 0o644)
}

func writePrometheusTextfile(reg *prometheus.Registry, outPath string) error {
	mfs, err := reg.Gather()
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, mf := range mfs {
		if _, err := expfmt.MetricFamilyToText(&buf, mf); err != nil {
			return err
		}
	}
	return os.WriteFile(outPath, buf.Bytes(), 0o644)
}

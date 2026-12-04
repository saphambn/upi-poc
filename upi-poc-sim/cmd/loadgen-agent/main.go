package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/loadgen"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

func main() {
	scenarioFlag := flag.String("scenario", os.Getenv("SCENARIO_FILE"), "Path to scenario YAML (if set, runs once and exits)")
	flag.Parse()

	dcID := config.EnvString("DC_ID", "dc-sg")
	agentID := config.EnvString("AGENT_ID", "ag-"+dcID)
	targetURL := config.EnvString("TARGET_URL", "http://localhost:8080/v1/pay")
	homeMapPath := config.EnvString("HOME_DC_MAP_FILE", "/etc/upi/home_dc_map.yaml")
	outputDir := config.EnvString("OUTPUT_DIR", "./runs")
	httpAddr := config.EnvString("HTTP_ADDR", ":8085")

	homeMap, err := config.LoadHomeDCMap(homeMapPath)
	if err != nil {
		log.Fatalf("load home dc map: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownOTel, err := telemetry.InitTracing(
		ctx,
		"loadgen-agent",
		dcID,
		os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		config.EnvFloat("OTEL_TRACES_SAMPLER_ARG", 1.0),
	)
	if err != nil {
		log.Fatalf("init tracing: %v", err)
	}
	defer func() {
		sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownOTel(sCtx)
	}()

	reg := prometheus.NewRegistry()
	metrics := loadgen.NewMetrics(reg)
	runner := loadgen.NewRunner(dcID, agentID, targetURL, outputDir, homeMap, metrics)

	if *scenarioFlag != "" {
		sc, err := config.LoadScenario(*scenarioFlag)
		if err != nil {
			log.Fatalf("load scenario: %v", err)
		}
		summary, err := runner.Run(ctx, sc)
		if err != nil {
			log.Fatalf("run scenario: %v", err)
		}
		raw, _ := json.MarshalIndent(summary, "", "  ")
		os.Stdout.Write(append(raw, '\n'))
		return
	}

	// HTTP agent control mode for ctl orchestration across 3 sites.
	var mu sync.Mutex
	var running bool
	var runCancel context.CancelFunc
	var lastSummary *loadgen.RunSummary
	var lastErr string

	mux := http.NewServeMux()
	mux.HandleFunc("POST /run", func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		sc, err := config.ParseScenario(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}

		mu.Lock()
		if running {
			mu.Unlock()
			writeJSON(w, http.StatusConflict, map[string]string{"error": "load run already active"})
			return
		}
		rCtx, cancel := context.WithCancel(ctx)
		running = true
		runCancel = cancel
		lastErr = ""
		mu.Unlock()

		waitSync := r.URL.Query().Get("wait") == "true"
		done := make(chan struct{})
		go func() {
			defer close(done)
			sum, runErr := runner.Run(rCtx, sc)
			mu.Lock()
			running = false
			runCancel = nil
			if runErr != nil {
				lastErr = runErr.Error()
			} else {
				lastSummary = sum
			}
			mu.Unlock()
		}()

		if waitSync {
			<-done
			mu.Lock()
			s, e := lastSummary, lastErr
			mu.Unlock()
			if e != "" {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": e})
				return
			}
			writeJSON(w, http.StatusOK, s)
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "STARTED", "runId": sc.RunID})
	})

	mux.HandleFunc("POST /stop", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		cancel := runCancel
		mu.Unlock()
		if cancel != nil {
			cancel()
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "STOPPING"})
	})

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{
			"running":     running,
			"lastError":   lastErr,
			"lastSummary": lastSummary,
		})
	})

	// Run logs are written to this agent's local OUTPUT_DIR; ctl downloads them from here for the
	// client-view checks, since the agents run on different hosts. Only bare run-log file names are served.
	mux.HandleFunc("GET /runs/{name}", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		if !runLogName.MatchString(name) {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/gzip")
		http.ServeFile(w, r, filepath.Join(outputDir, name))
	})

	mux.HandleFunc("GET /actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP", "agent": agentID, "dc": dcID})
	})
	mux.Handle("/actuator/prometheus", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	srv := &http.Server{Addr: httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("loadgen-agent listening on %s (dc=%s target=%s)", httpAddr, dcID, targetURL)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

var runLogName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*\.ndjson\.gz$`)

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

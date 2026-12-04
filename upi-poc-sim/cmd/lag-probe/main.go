package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/probe"
)

func main() {
	dcID := config.EnvString("DC_ID", "dc-sg")
	peers := config.SplitCSV(os.Getenv("PEER_DCS"))
	if len(peers) == 0 {
		for _, dc := range []string{"dc-sg", "dc-han", "dc-hl"} {
			if dc != dcID {
				peers = append(peers, dc)
			}
		}
	}
	addr := config.EnvString("HTTP_ADDR", ":8083")
	keydbURL := os.Getenv("KEYDB_URL")
	if keydbURL == "" {
		log.Fatal("KEYDB_URL is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	kdb, err := keydb.NewClient(ctx, keydbURL, os.Getenv("KEYDB_PASSWORD"))
	if err != nil {
		log.Fatalf("connect keydb: %v", err)
	}
	defer kdb.Close()

	reg := prometheus.NewRegistry()
	metrics := probe.NewMetrics(reg)

	p := probe.NewProber(probe.Config{
		DCID:          dcID,
		PeerDCs:       peers,
		KeyDB:         kdb.Raw(),
		KafkaBrokers:  config.SplitCSV(os.Getenv("KAFKA_BOOTSTRAP")),
		WriteInterval: time.Duration(config.EnvInt("PROBE_WRITE_INTERVAL_MS", 100)) * time.Millisecond,
		PollInterval:  time.Duration(config.EnvInt("PROBE_POLL_INTERVAL_MS", 1)) * time.Millisecond,
		Metrics:       metrics,
	})
	go p.Run(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(probe.FormatProbeHealth(dcID, peers)))
	})
	mux.Handle("/actuator/prometheus", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("lag-probe listening on %s (dc=%s peers=%v)", addr, dcID, peers)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

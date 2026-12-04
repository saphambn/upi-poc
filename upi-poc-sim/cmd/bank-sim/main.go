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

	"github.com/mdp/upi-poc-sim/internal/banksim"
	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
)

func main() {
	dcID := config.EnvString("DC_ID", "dc-sg")
	addr := config.EnvString("HTTP_ADDR", ":8081")
	pgDSN := os.Getenv("POSTGRES_DSN")
	if pgDSN == "" {
		log.Fatal("POSTGRES_DSN is required (must be provided via environment)")
	}

	banks := config.SplitCSV(os.Getenv("BANKS"))
	if len(banks) == 0 {
		if mapPath := os.Getenv("HOME_DC_MAP_FILE"); mapPath != "" {
			if m, err := config.LoadHomeDCMap(mapPath); err == nil {
				banks = m.BanksForDC(dcID)
			}
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownOTel, err := telemetry.InitTracing(
		ctx,
		"bank-sim",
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

	svc, err := banksim.NewService(ctx, pgDSN, banks)
	if err != nil {
		log.Fatalf("init bank-sim service: %v", err)
	}
	defer svc.Close()

	srv := &http.Server{
		Addr:              addr,
		Handler:           svc.Router(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("bank-sim listening on %s (dc=%s banks=%v)", addr, dcID, banks)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

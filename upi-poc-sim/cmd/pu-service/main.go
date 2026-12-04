package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/mdp/upi-poc-sim/internal/bankclient"
	"github.com/mdp/upi-poc-sim/internal/config"
	"github.com/mdp/upi-poc-sim/internal/credit"
	"github.com/mdp/upi-poc-sim/internal/keydb"
	"github.com/mdp/upi-poc-sim/internal/outbox"
	"github.com/mdp/upi-poc-sim/internal/ownership"
	"github.com/mdp/upi-poc-sim/internal/telemetry"
	"github.com/mdp/upi-poc-sim/internal/txn"
)

func main() {
	cfg, err := config.LoadPUConfigFromEnv()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	homeMap, err := config.LoadHomeDCMap(cfg.HomeDCMapFile)
	if err != nil {
		log.Fatalf("load home dc map: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownOTel, err := telemetry.InitTracing(ctx, "pu-service", cfg.DCID, cfg.OTELEndpoint, cfg.OTELSamplerRatio)
	if err != nil {
		log.Fatalf("init tracing: %v", err)
	}
	defer func() {
		sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownOTel(sCtx)
	}()

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	puMetrics := telemetry.NewPUMetrics(reg)

	kdb, err := keydb.NewClient(ctx, cfg.KeyDBURL, cfg.KeyDBPassword)
	if err != nil {
		log.Fatalf("connect keydb: %v", err)
	}
	defer kdb.Close()

	var cassStore *outbox.CassandraStore
	if len(cfg.CassandraContacts) > 0 {
		sess, err := outbox.NewCassandraSession(
			cfg.CassandraContacts,
			cfg.CassandraLocalDC,
			cfg.CassandraKeyspace,
			cfg.CassandraReadCL,
			cfg.CassandraWriteCL,
		)
		if err != nil {
			log.Fatalf("connect cassandra: %v", err)
		}
		cassStore = outbox.NewCassandraStore(sess, cfg.CassandraKeyspace, cfg.CassandraWriteCL)
		defer cassStore.Close()
	}

	bankClient := bankclient.NewHTTPClient(cfg.BankSimURLs, cfg.BankTimeout)
	faults := txn.NewFaultController()

	var recovery *txn.RecoveryWorker
	var creditApplier *credit.Applier

	ownMgr := ownership.NewManager(ownership.ManagerConfig{
		DCID:           cfg.DCID,
		InstanceID:     cfg.InstanceID,
		ZKServers:      cfg.ZKConnect,
		SessionTimeout: cfg.ZKSessionTimeout,
		LeaseGrace:     cfg.LeaseGrace,
		SafetyMargin:   cfg.SafetyMarginMinor,
		ReplayWindow:   cfg.ReplayWindow,
		AutoTakeover:   cfg.AutoTakeover,
		HomeMap:        homeMap,
		KeyDB:          kdb,
		Metrics:        puMetrics,
		Hooks: ownership.TakeoverHooks{
			RecoverBank: func(rCtx context.Context, bank string) error {
				if recovery != nil {
					return recovery.SweepBank(rCtx, bank, true)
				}
				return nil
			},
			RewindCreditReplay: func(rCtx context.Context, bank string, since time.Time) error {
				if creditApplier != nil {
					return creditApplier.RewindFrom(rCtx, bank, since)
				}
				return nil
			},
		},
	})
	if err := ownMgr.Start(ctx); err != nil {
		log.Fatalf("start ownership manager: %v", err)
	}
	defer ownMgr.Close()

	var fpWriter txn.FingerprintWriter
	if cassStore != nil {
		fpWriter = cassStore
	}

	proc := txn.NewProcessor(txn.ProcessorConfig{
		DCID:           cfg.DCID,
		Mode:           cfg.Mode,
		KeyDB:          kdb,
		Ownership:      ownMgr,
		BankClient:     bankClient,
		Fingerprints:   fpWriter,
		Metrics:        puMetrics,
		Faults:         faults,
		PaySyncTimeout: cfg.PaySyncTimeout,
		WaitTimeout:    cfg.WaitTimeout,
		TxnTTL:         cfg.TxnTTL,
		StuckAfter:     cfg.StuckAfter,
		BackoffMin:     cfg.StatusCheckBackoffMin,
		BackoffMax:     cfg.StatusCheckBackoffMax,
		BankTimeout:    cfg.BankTimeout,
	})
	recovery = txn.NewRecoveryWorker(proc, homeMap)
	go recovery.Run(ctx)

	relay, err := outbox.NewRelay(cfg.DCID, cfg.InstanceID, kdb.Raw(), cfg.KafkaBootstrap, cassStore, puMetrics)
	if err != nil {
		log.Fatalf("init outbox relay: %v", err)
	}
	defer relay.Close()
	go relay.Run(ctx)

	creditApplier = credit.NewApplier(cfg.DCID, cfg.KafkaBootstrap, cfg.Mode, kdb, ownMgr, puMetrics, cfg.TxnTTL)
	go func() {
		if err := creditApplier.Run(ctx); err != nil {
			log.Printf("credit applier stopped: %v", err)
		}
	}()

	allBanks := make([]string, 0, len(homeMap.Banks))
	for b := range homeMap.Banks {
		allBanks = append(allBanks, b)
	}

	r := buildRouter(cfg, proc, ownMgr, kdb, bankClient, creditApplier, faults, allBanks, reg)
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           otelhttp.NewHandler(r, "pu-service"),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("pu-service listening on %s (dc=%s mode=%s)", cfg.HTTPAddr, cfg.DCID, cfg.Mode)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func buildRouter(
	cfg *config.PUConfig,
	proc *txn.Processor,
	ownMgr *ownership.Manager,
	kdb *keydb.Client,
	bankClient *bankclient.HTTPClient,
	creditApplier *credit.Applier,
	faults *txn.FaultController,
	allBanks []string,
	reg *prometheus.Registry,
) http.Handler {
	r := chi.NewRouter()

	r.Post("/v1/pay", handlePay(cfg.DCID, proc, false))
	r.Post("/internal/v1/pay", handlePay(cfg.DCID, proc, true))
	r.Get("/v1/txn/{txnId}", func(w http.ResponseWriter, r *http.Request) {
		txnID := chi.URLParam(r, "txnId")
		resp, err := proc.GetTxn(r.Context(), txnID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if resp == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "txn not found"})
			return
		}
		writeJSON(w, http.StatusOK, resp)
	})

	r.Get("/actuator/health", func(w http.ResponseWriter, _ *http.Request) {
		if faults.IsPaused() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "DOWN", "reason": "paused"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "UP",
			"dc":      cfg.DCID,
			"mode":    proc.Mode(),
			"fencing": ownMgr.Fencing(),
		})
	})
	r.Handle("/actuator/prometheus", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	r.Route("/admin/v1", func(ar chi.Router) {
		ar.Use(bearerAuthMiddleware(cfg.AdminToken))

		ar.Get("/ownership", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{
				"dc":      cfg.DCID,
				"fencing": ownMgr.Fencing(),
				"leader":  ownMgr.IsLeader(),
				"banks":   ownMgr.View(),
			})
		})

		ar.Post("/ownership/{bank}/takeover", func(w http.ResponseWriter, r *http.Request) {
			bank := chi.URLParam(r, "bank")
			rec, err := ownMgr.Takeover(r.Context(), bank)
			if err != nil {
				writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, rec)
		})

		ar.Post("/ownership/{bank}/reconcile", func(w http.ResponseWriter, r *http.Request) {
			bank := chi.URLParam(r, "bank")
			if err := ownMgr.Reconcile(r.Context(), bank); err != nil {
				writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"status": "RECONCILED", "bank": bank})
		})

		ar.Put("/limits/{bank}", func(w http.ResponseWriter, r *http.Request) {
			bank := chi.URLParam(r, "bank")
			var req struct {
				CapMinor int64 `json:"capMinor"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.CapMinor < 0 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid capMinor"})
				return
			}
			if err := ownMgr.SetBaseLimit(r.Context(), bank, req.CapMinor); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"bank": bank, "capMinor": req.CapMinor})
		})

		ar.Put("/mode", func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Mode config.WriteMode `json:"mode"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if err := proc.SetMode(r.Context(), req.Mode, allBanks); err != nil {
				writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				return
			}
			creditApplier.SetMode(req.Mode)
			writeJSON(w, http.StatusOK, map[string]any{"mode": req.Mode})
		})

		ar.Post("/fault", func(w http.ResponseWriter, r *http.Request) {
			var req txn.FaultRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			d := time.Duration(req.DurationMs) * time.Millisecond
			switch req.Type {
			case "pause":
				faults.SetPause(d)
			case "slow_keydb":
				kdb.SetSlowFault(time.Duration(req.DelayMs)*time.Millisecond, d)
			case "drop_bank_calls":
				bankClient.InjectDropFault(req.Bank, req.Op, d)
			case "crash_after_stage":
				faults.SetCrashAfterStage(req.Stage, req.Count)
			case "zk_disconnect":
				ownMgr.InjectDisconnect(context.Background(), d)
			default:
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported fault type"})
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"status": "ARMED", "type": req.Type})
		})
	})

	return r
}

func handlePay(localDC string, proc *txn.Processor, internal bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		forwardedDC := strings.TrimSpace(r.Header.Get("x-forwarded-dc"))
		if internal && forwardedDC == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "x-forwarded-dc header is required on /internal/v1/pay"})
			return
		}
		ingressDC := strings.TrimSpace(r.Header.Get("x-ingress-dc"))
		if ingressDC == "" {
			if forwardedDC != "" {
				ingressDC = forwardedDC
			} else {
				ingressDC = localDC
			}
		}

		var req txn.PayRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, txn.PayResponse{
				Status:    txn.APIStatusDeclined,
				Code:      txn.CodeInvalidRequest,
				IngressDC: ingressDC,
				OwnerDC:   localDC,
			})
			return
		}

		resp := proc.HandlePay(r.Context(), req, ingressDC, 0)
		httpStatus := http.StatusOK
		switch resp.Code {
		case txn.CodeInvalidRequest:
			httpStatus = http.StatusBadRequest
		case txn.CodeFenced:
			httpStatus = http.StatusServiceUnavailable
		case txn.CodeNotOwner:
			httpStatus = http.StatusMisdirectedRequest
		}
		writeJSON(w, httpStatus, resp)
	}
}

func bearerAuthMiddleware(expected string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth := r.Header.Get("Authorization")
			const prefix = "Bearer "
			if !strings.HasPrefix(auth, prefix) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing bearer token"})
				return
			}
			got := auth[len(prefix):]
			if subtle.ConstantTimeCompare([]byte(got), []byte(expected)) != 1 {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "invalid admin token"})
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/auction"
	"github.com/example/high-frequency-ad-auction/internal/bidder"
	"github.com/example/high-frequency-ad-auction/internal/config"
	"github.com/example/high-frequency-ad-auction/internal/openrtb"
	"github.com/example/high-frequency-ad-auction/internal/publisher"
	"github.com/example/high-frequency-ad-auction/internal/registry"
	"github.com/example/high-frequency-ad-auction/internal/server"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	clientFactory := registry.NewClientFactory()
	repository, err := registry.NewPostgres(ctx, cfg.DatabaseURL, clientFactory)
	if err != nil {
		logger.Error("configure postgres", "error", err)
		os.Exit(1)
	}
	defer repository.Close()
	defer clientFactory.CloseIdleConnections()
	var tlsConfig *tls.Config
	if cfg.KafkaTLS {
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	producer, err := publisher.NewKafka(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaClientID, tlsConfig)
	if err != nil {
		logger.Error("configure kafka producer", "error", err)
		os.Exit(1)
	}
	defer producer.Close()

	store := &bidder.Store{}
	refresher := registry.NewRefresher(repository, store, cfg.SnapshotRefresh, cfg.SnapshotJitter, logger)
	conductor := auction.NewConductor(store, producer, auction.Config{MaxBidders: cfg.MaxBidders, KafkaReserve: cfg.KafkaReserve})
	var initialized atomic.Bool
	ready := func() bool {
		if !initialized.Load() {
			return false
		}
		snapshot := store.Load()
		return snapshot != nil && time.Since(snapshot.LoadedAt) <= cfg.SnapshotMaxAge
	}
	api := server.New(conductor, logger, server.Config{MaxInFlight: cfg.MaxInFlight,
		Deadlines: openrtb.DeadlineConfig{Default: cfg.DefaultTMax, Min: cfg.MinTMax, Max: cfg.MaxTMax}}, ready)
	httpServer := &http.Server{Addr: cfg.ListenAddress, Handler: api.Handler(), ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout: cfg.MaxTMax + time.Second, WriteTimeout: cfg.MaxTMax + time.Second, IdleTimeout: 90 * time.Second}

	go initialize(ctx, refresher, producer, &initialized, logger)
	go func() {
		logger.Info("auction service listening", "address", cfg.ListenAddress)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server failed", "error", err)
			stop()
		}
	}()
	<-ctx.Done()
	api.StopAccepting()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
}

func initialize(ctx context.Context, refresher *registry.Refresher, producer publisher.Publisher, initialized *atomic.Bool, logger *slog.Logger) {
	backoff := time.Second
	for ctx.Err() == nil {
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := refresher.LoadOnce(probeCtx)
		if err == nil {
			err = producer.Ping(probeCtx)
		}
		cancel()
		if err == nil {
			initialized.Store(true)
			go refresher.Run(ctx)
			return
		}
		logger.Error("initial dependency validation failed; pod remains unready", "error", err, "retry_in", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

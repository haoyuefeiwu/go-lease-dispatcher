package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/haoyuefeiwu/go-lease-dispatcher/internal/httpapi"
	"github.com/haoyuefeiwu/go-lease-dispatcher/pkg/dispatcher"
)

func main() {
	var (
		addr         = flag.String("addr", ":8080", "HTTP listen address")
		maxQueue     = flag.Int("max-queue", 10000, "maximum pending queue depth before backpressure")
		leaseTTL     = flag.Duration("lease-ttl", 30*time.Second, "default worker lease duration")
		reapInterval = flag.Duration("reap-interval", 1*time.Second, "background expired-lease sweep interval")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	disp := dispatcher.New(nil, dispatcher.Config{
		DefaultLeaseTTL:    *leaseTTL,
		ReapInterval:       *reapInterval,
		MaxQueueSize:       *maxQueue,
		DefaultMaxAttempts: 3,
	})

	srv := &http.Server{
		Addr:              *addr,
		Handler:           httpapi.NewServer(disp, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("dispatcher listening", "addr", *addr, "max_queue", *maxQueue, "lease_ttl", leaseTTL.String())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down gracefully")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown failed", "err", err)
	}
	if err := disp.Shutdown(shutdownCtx); err != nil {
		logger.Error("dispatcher shutdown failed", "err", err)
	}
}

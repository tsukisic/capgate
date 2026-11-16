package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/server"
	"github.com/tsukisic/gateway/internal/ui"
)

// shutdownTimeout bounds how long in-flight handlers may drain after a stop signal.
const shutdownTimeout = 120 * time.Second

func run(log *slog.Logger) error {
	cfg, err := config.Load("config.yaml")
	if err != nil {
		return err
	}
	db, err := pg.Open(cfg.Database.URL)
	if err != nil {
		return err
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	defer func() { _ = pool.Close() }()
	router := server.New(log, pool.PingContext)
	ui.Mount(router)
	server.RegisterChat(router, log, route.New(cfg), proxy.New())
	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			_ = srv.Close()
			return err
		}
		return nil
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("startup or shutdown failed", "error", err)
		os.Exit(1)
	}
}

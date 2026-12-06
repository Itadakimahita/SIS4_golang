package sis

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

type Config struct {
	Workers         int
	QueueSize       int
	TaskTimeout     time.Duration
	ProcessDelay    time.Duration
	ShutdownTimeout time.Duration
}

func Run(ctx context.Context, ln net.Listener, cfg Config) error {
	store := NewStore()
	pool := NewPool(PoolConfig{
		Workers:     cfg.Workers,
		QueueSize:   cfg.QueueSize,
		TaskTimeout: cfg.TaskTimeout,
	}, store, NewProcessor(cfg.ProcessDelay))
	srv := &http.Server{
		Handler:           NewServer(store, pool).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		return errors.Join(err, pool.Shutdown(shutdownCtx))
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	pool.Close()
	httpErr := srv.Shutdown(shutdownCtx)
	poolErr := pool.Wait(shutdownCtx)
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		httpErr = errors.Join(httpErr, err)
	}
	return errors.Join(httpErr, poolErr)
}

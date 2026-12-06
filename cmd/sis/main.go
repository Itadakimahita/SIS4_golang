package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis/internal/sis"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	workers := flag.Int("workers", 4, "number of workers")
	queue := flag.Int("queue", 16, "task queue capacity")
	taskTimeout := flag.Duration("task-timeout", 5*time.Second, "per-task processing timeout")
	delay := flag.Duration("delay", 500*time.Millisecond, "simulated processing time per order")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "graceful shutdown timeout")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		slog.Error("listen failed", "error", err)
		os.Exit(1)
	}
	slog.Info("listening", "addr", ln.Addr().String())

	err = sis.Run(ctx, ln, sis.Config{
		Workers:         *workers,
		QueueSize:       *queue,
		TaskTimeout:     *taskTimeout,
		ProcessDelay:    *delay,
		ShutdownTimeout: *shutdownTimeout,
	})
	if err != nil {
		slog.Error("shutdown finished with error", "error", err)
		os.Exit(1)
	}
	slog.Info("shutdown complete")
}

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	logger := NewLogger()
	logger.Info("Starting Kafka-esque server")

	server := NewServer("0.0.0.0:9092", logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := server.Start(); err != nil {
			logger.Error("server failed to start", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()

	logger.Info("shutting down gracefully")
	if err := server.Shutdown(context.Background()); err != nil {
		logger.Error("server shutdown failed", "error", err)
	}
	logger.Info("server shutdown complete")
}

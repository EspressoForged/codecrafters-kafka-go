package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// The instructions specify this exact path for the metadata log file.
const metadataLogPath = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"

func main() {
	logger := NewLogger()
	logger.Info("Starting Kafka-esque server")

	metadataCache, err := LoadMetadata(metadataLogPath, logger)
	if err != nil {
		// Log a fatal error if we can't read the topic metadata, as the server can't function.
		logger.Error("failed to load initial topic metadata", "error", err)
		os.Exit(1)
	}
	logger.Info("successfully loaded topic metadata", "topic_count", len(metadataCache.Topics))

	// The first argument to the program is the server properties file, which we don't use.
	// The path to the metadata log is hardcoded as per the instructions.
	server := NewServer("0.0.0.0:9092", logger, metadataCache)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := server.Start(); err != nil {
			if !isGracefulShutdown(err) {
				logger.Error("server failed to start", "error", err)
				os.Exit(1)
			}
		}
	}()

	<-ctx.Done()

	logger.Info("shutting down gracefully")
	if err := server.Shutdown(context.Background()); err != nil {
		logger.Error("server shutdown failed", "error", err)
	}
	logger.Info("server shutdown complete")
}

// isGracefulShutdown checks if the error is due to a planned shutdown.
func isGracefulShutdown(err error) bool {
	// In a graceful shutdown, server.Start() returns after the listener is closed.
	// This can manifest as different errors, but we can check if the context is done.
	return err == nil || err.Error() == "http: Server closed" || err.Error() == "accept tcp [::]:9092: use of closed network connection"
}

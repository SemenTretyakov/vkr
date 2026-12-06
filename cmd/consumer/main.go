package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"event-delivery-lab/internal/config"
	"event-delivery-lab/internal/consumer"
	"event-delivery-lab/internal/consumer/postgres"
	"event-delivery-lab/internal/kafka"
)

func main() {
	if err := run(); err != nil {
		slog.Error("consumer stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := os.Getenv(config.EnvDatabaseURL)
	broker := os.Getenv(config.EnvKafkaBroker)
	if dbURL == "" || broker == "" {
		return fmt.Errorf("%s and %s are required", config.EnvDatabaseURL, config.EnvKafkaBroker)
	}
	db, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("open consumer database: %w", err)
	}
	defer db.Close()

	subscriber, err := kafka.NewSubscriber(broker, "disposal-view")
	if err != nil {
		return fmt.Errorf("open Kafka subscriber: %w", err)
	}
	defer subscriber.Close()

	handler := consumer.NewHandler(postgres.NewProjectionStore(db))
	return subscriber.Run(ctx, handler.Handle)
}

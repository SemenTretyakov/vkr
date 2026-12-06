package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"event-delivery-lab/internal/config"
	"event-delivery-lab/internal/kafka"
	"event-delivery-lab/internal/producer"
	"event-delivery-lab/internal/producer/httpapi"
	"event-delivery-lab/internal/producer/postgres"
)

func main() {
	if err := run(); err != nil {
		slog.Error("producer stopped", "error", err)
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
		return fmt.Errorf("open producer database: %w", err)
	}
	defer db.Close()

	publisher, err := kafka.NewPublisher(broker)
	if err != nil {
		return fmt.Errorf("open Kafka publisher: %w", err)
	}
	defer publisher.Close()

	service := producer.NewService(postgres.NewRequestStore(db), publisher)
	srv := &http.Server{
		Addr:              ":8080",
		Handler:           httpapi.NewHandler(service, db.Ping),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      12 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() { serverErr <- srv.ListenAndServe() }()
	slog.Info("producer listening", "addr", srv.Addr)

	select {
	case err := <-serverErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdown)
	}
}

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"eventix/pkg/emailverification"
	"eventix/pkg/kafkaevent"
	"eventix/pkg/postgres"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		slog.Error("Notification stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	broker := os.Getenv("KAFKA_ADDR")
	apiKey := os.Getenv("RESEND_API_KEY")
	from := os.Getenv("RESEND_FROM")
	if broker == "" || apiKey == "" || from == "" {
		return errors.New("KAFKA_ADDR, RESEND_API_KEY and RESEND_FROM are required")
	}

	dsn := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		os.Getenv("DB_HOST"),
		os.Getenv("DB_PORT"),
		os.Getenv("DB_USER"),
		os.Getenv("DB_PASSWORD"),
		os.Getenv("DB_NAME"),
	)

	codec, err := emailverification.NewCodec(os.Getenv("EMAIL_DELIVERY_KEY"))
	if err != nil {
		return fmt.Errorf("load EMAIL_DELIVERY_KEY: %w", err)
	}
	tlsConfig, err := kafkaevent.LoadServiceClientTLS()
	if err != nil {
		return fmt.Errorf("configure Kafka TLS: %w", err)
	}

	db, err := postgres.NewPostgresDB(dsn)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	pingCtx, cancelPing := context.WithTimeout(ctx, 5*time.Second)
	err = db.PingContext(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("ping PostgreSQL: %w", err)
	}

	w := &worker{
		db:     db,
		codec:  codec,
		logger: slog.Default(),
		from:   from,
		apiKey: apiKey,
		client: &http.Client{
			Timeout: 8 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}

	w.run(ctx, broker, tlsConfig)

	return nil
}

func (w *worker) run(ctx context.Context, broker string, tlsConfig *tls.Config) {
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		w.runDelivery(workerCtx)
	}()

	kafkaevent.RunConsumer(
		workerCtx, w.db, w.logger, broker,
		kafkaevent.AuthEmailTopic,
		"notification-email",
		emailverification.MessageType,
		&kafka.Dialer{TLS: tlsConfig, Timeout: 5 * time.Second},
		w.enqueue,
	)

	cancel()
	<-done
}

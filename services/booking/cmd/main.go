package main

import (
	"context"
	"encoding/json"
	"errors"
	"eventix/pkg/eventlimits"
	kafkaevent "eventix/pkg/kafkaevent"
	"eventix/pkg/postgres"
	"eventix/pkg/servicehealth"
	"eventix/pkg/session"
	"eventix/proto/booking/pb"
	"eventix/services/booking/internal/interceptor"
	"eventix/services/booking/internal/repository"
	booking "eventix/services/booking/internal/service"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"gopkg.in/natefinch/lumberjack.v2"
)

func main() {
	if err := run(); err != nil {
		log.Printf("Booking service stopped: %v", err)
		os.Exit(1)
	}
}

func run() error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}

	grpcPort := os.Getenv("BOOKING_GRPC_PORT")
	jwtSecret := os.Getenv("JWT_SECRET")
	broker := os.Getenv("KAFKA_ADDR")

	if grpcPort == "" || jwtSecret == "" || broker == "" {
		return errors.New("BOOKING_GRPC_PORT, JWT_SECRET and KAFKA_ADDR are required")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if logPath := os.Getenv("LOG_FILE_PATH_BOOKING"); logPath != "" {
		logWriter := &lumberjack.Logger{
			Filename:   logPath,
			MaxSize:    100,
			MaxBackups: 3,
			MaxAge:     28,
			Compress:   true,
		}
		defer func() { _ = logWriter.Close() }()

		logger = slog.New(slog.NewJSONHandler(logWriter, nil))
	}

	serviceCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		os.Getenv("DB_HOST"),
		os.Getenv("DB_PORT"),
		os.Getenv("DB_USER"),
		os.Getenv("DB_PASSWORD"),
		os.Getenv("DB_NAME"),
	)

	db, err := postgres.NewPostgresDB(dsn)
	if err != nil {
		return fmt.Errorf("open PostgreSQL: %w", err)
	}
	defer func() { _ = db.Close() }()

	pingCtx, cancelPing := context.WithTimeout(serviceCtx, 5*time.Second)
	err = db.PingContext(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("ping PostgreSQL: %w", err)
	}

	redisClient, err := session.OpenRedis(serviceCtx, os.Getenv("REDIS_URL"))
	if err != nil {
		return fmt.Errorf("initialize session storage: %w", err)
	}
	defer func() { _ = redisClient.Close() }()

	listener, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		return fmt.Errorf("listen on Booking gRPC port %s: %w", grpcPort, err)
	}

	sessions := session.NewStore(redisClient)
	repo := repository.NewPostgresStorage(db)
	bookingManager := booking.NewBookingManager(repo, logger)

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(interceptor.AuthInterceptor(jwtSecret, sessions)),
	)
	pb.RegisterBookingServiceServer(grpcServer, bookingManager)

	healthServer := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)
	serviceName := pb.BookingService_ServiceDesc.ServiceName
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	healthServer.SetServingStatus(serviceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	healthCtx, cancelHealth := context.WithCancel(serviceCtx)
	healthDone := make(chan struct{})
	go func() {
		defer close(healthDone)
		servicehealth.Watch(healthCtx, healthServer, serviceName, db.PingContext,
			func(ctx context.Context) error {
				return redisClient.Ping(ctx).Err()
			},
		)
	}()

	defer func() {
		cancelHealth()
		<-healthDone
	}()

	reflection.Register(grpcServer)

	tlsConfig, err := kafkaevent.LoadServiceClientTLS()
	if err != nil {
		return fmt.Errorf("configure Kafka TLS: %w", err)
	}

	kafkaTransport := &kafka.Transport{TLS: tlsConfig}
	defer kafkaTransport.CloseIdleConnections()

	kafkaDialer := &kafka.Dialer{
		Timeout: 5 * time.Second,
		TLS:     tlsConfig,
	}

	relay := kafkaevent.NewBookingRelay(db, broker, logger, kafkaTransport)

	workersCtx, cancelWorkers := context.WithCancel(serviceCtx)
	relayDone := make(chan struct{})
	expirationDone := make(chan struct{})

	go func() {
		defer close(relayDone)
		relay.Run(workersCtx)
	}()

	go func() {
		defer close(expirationDone)
		bookingManager.RunBookingExpiration(workersCtx)
	}()

	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)

		kafkaevent.RunConsumer(
			workersCtx, db, logger, broker,
			kafkaevent.CatalogEventsTopic,
			"booking-event-created",
			"EventCreated.v1",
			kafkaDialer,
			func(ctx context.Context, messageID uuid.UUID, payload []byte) error {
				var event struct {
					EventID      uuid.UUID `json:"event_id"`
					InitialSeats *int64    `json:"initial_seats"`
				}
				if err := json.Unmarshal(payload, &event); err != nil {
					return fmt.Errorf("%w: decode EventCreated: %v", kafkaevent.ErrInvalidMessage, err)
				}
				if event.EventID == uuid.Nil || event.InitialSeats == nil || *event.InitialSeats < 0 || *event.InitialSeats > eventlimits.MaxSeatsPerEvent {
					return fmt.Errorf("%w: invalid EventCreated fields", kafkaevent.ErrInvalidMessage)
				}

				return repo.InitializeEventInventory(ctx, messageID, event.EventID, *event.InitialSeats)
			},
		)
	}()

	defer func() {
		cancelWorkers()

		<-expirationDone
		<-relayDone
		<-consumerDone

		if err := relay.Close(); err != nil {
			logger.Error("Failed to close Kafka writer", "error", err)
		}
	}()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- grpcServer.Serve(listener)
	}()

	logger.Info("Booking service started", "grpc_port", grpcPort, "kafka_addr", broker)

	select {
	case err := <-serveErr:
		if err != nil {
			return fmt.Errorf("serve Booking gRPC: %w", err)
		}
		return nil

	case <-serviceCtx.Done():
		logger.Info("Stopping Booking service")
		healthServer.Shutdown()

		forceStop := time.AfterFunc(5*time.Second, grpcServer.Stop)
		grpcServer.GracefulStop()
		forceStop.Stop()

		return nil
	}
}

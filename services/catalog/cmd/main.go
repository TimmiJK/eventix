package main

import (
	"context"
	"encoding/json"
	"errors"
	"eventix/pkg/kafkaevent"
	"eventix/pkg/postgres"
	"eventix/pkg/servicehealth"
	"eventix/pkg/session"
	"eventix/proto/catalog/pb"
	"eventix/services/catalog/internal/interceptor"
	"eventix/services/catalog/internal/models"
	"eventix/services/catalog/internal/repository"
	service "eventix/services/catalog/internal/service"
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
		log.Printf("Catalog service stopped: %v", err)
		os.Exit(1)
	}
}

func run() error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}

	grpcPort := os.Getenv("CATALOG_GRPC_PORT")
	jwtSecret := os.Getenv("JWT_SECRET")
	broker := os.Getenv("KAFKA_ADDR")

	if grpcPort == "" || jwtSecret == "" || broker == "" {
		return errors.New("BOOKING_GRPC_PORT, JWT_SECRET and KAFKA_ADDR are required")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if logPath := os.Getenv("LOG_FILE_PATH_CATALOG"); logPath != "" {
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
		return fmt.Errorf("listen on Catalog gRPC port %s: %w", grpcPort, err)
	}

	sessions := session.NewStore(redisClient)
	repo := repository.NewPostgresStorage(db)
	catalogManager := service.NewCatalogManager(repo, logger)

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(interceptor.AuthInterceptor(jwtSecret, sessions, repo.UserRole)),
	)
	pb.RegisterCatalogServiceServer(grpcServer, catalogManager)

	healthServer := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)
	serviceName := pb.CatalogService_ServiceDesc.ServiceName
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	healthServer.SetServingStatus(serviceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	healthCtx, cancelHealth := context.WithCancel(serviceCtx)
	healthDone := make(chan struct{})
	go func() {
		defer close(healthDone)
		servicehealth.Watch(healthCtx, healthServer, serviceName,
			db.PingContext,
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

	relay := kafkaevent.NewCatalogRelay(db, broker, logger, kafkaTransport)

	workersCtx, cancelWorkers := context.WithCancel(serviceCtx)
	relayDone := make(chan struct{})

	go func() {
		defer close(relayDone)
		relay.Run(workersCtx)
	}()

	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)

		kafkaevent.RunConsumer(
			workersCtx, db, logger, broker,
			kafkaevent.BookingInventoryTopic,
			"catalog-inventory",
			"EventInventoryChanged.v1",
			kafkaDialer,
			func(ctx context.Context, messageID uuid.UUID, payload []byte) error {
				var snapshot models.InventorySnapshot
				if err := json.Unmarshal(payload, &snapshot); err != nil {
					return fmt.Errorf("%w: decode inventory snapshot: %v", kafkaevent.ErrInvalidMessage, err)
				}

				total, available := snapshot.TotalSeats, snapshot.AvailableSeats
				held, sold := snapshot.HeldSeats, snapshot.SoldSeats

				if snapshot.EventID == uuid.Nil || snapshot.InventoryVersion <= 0 ||
					total < 0 || available < 0 || held < 0 || sold < 0 ||
					available > total || held > total-available ||
					sold != total-available-held {
					return fmt.Errorf("%w: invalid inventory snapshot", kafkaevent.ErrInvalidMessage)
				}

				return repo.ApplyInventorySnapshot(ctx, messageID, snapshot)
			},
		)
	}()

	defer func() {
		cancelWorkers()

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

	logger.Info("Catalog service started", "grpc_port", grpcPort, "kafka_addr", broker)

	select {
	case err := <-serveErr:
		if err != nil {
			return fmt.Errorf("serve Catalog gRPC: %w", err)
		}
		return nil

	case <-serviceCtx.Done():
		logger.Info("Stopping Catalog service")
		healthServer.Shutdown()

		forceStop := time.AfterFunc(5*time.Second, grpcServer.Stop)
		grpcServer.GracefulStop()
		forceStop.Stop()

		return nil
	}
}

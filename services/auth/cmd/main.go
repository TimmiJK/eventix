package main

import (
	"context"
	"errors"
	"eventix/pkg/emailverification"
	"eventix/pkg/kafkaevent"
	"eventix/pkg/postgres"
	"eventix/pkg/servicehealth"
	"eventix/pkg/session"
	"eventix/proto/auth/pb"
	intercaptor "eventix/services/auth/internal/interceptor"
	storage "eventix/services/auth/internal/repository"
	service "eventix/services/auth/internal/service"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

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
		log.Printf("Auth service stopped: %v", err)
		os.Exit(1)
	}
}

func run() error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}

	jwtSecret := os.Getenv("JWT_SECRET")
	grpcPort := os.Getenv("AUTH_GRPC_PORT")
	redisURL := os.Getenv("REDIS_URL")

	accessTokenExp := os.Getenv("JWT_ACCESS_TOKEN_EXPIRATION")
	refreshTokenExp := os.Getenv("JWT_REFRESH_TOKEN_EXPIRATION")

	if grpcPort == "" || jwtSecret == "" || accessTokenExp == "" || refreshTokenExp == "" || redisURL == "" {
		return errors.New("AUTH_GRPC_PORT, JWT_SECRET, JWT_ACCESS_TOKEN_EXPIRATION, JWT_REFRESH_TOKEN_EXPIRATION and REDIS_URL are required")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if logPath := os.Getenv("LOG_FILE_PATH_AUTH"); logPath != "" {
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
	defer db.Close()

	pingCtx, cancelPing := context.WithTimeout(serviceCtx, 5*time.Second)
	err = db.PingContext(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("ping PostgreSQL: %w", err)
	}

	accessExp, err := time.ParseDuration(accessTokenExp)
	if err != nil {
		return fmt.Errorf("Invalid ACCESS_TOKEN_EXPIRATION, parse error: %w", err)
	}

	refreshExp, err := time.ParseDuration(refreshTokenExp)
	if err != nil {
		return fmt.Errorf("Invalid REFRESH_TOKEN_EXPIRATION, parse error: %w", err)
	}

	if accessExp < time.Second || refreshExp <= accessExp {
		return errors.New("access token TTL must be at least one second and shorter than refresh token TTL")
	}

	redisClient, err := session.OpenRedis(serviceCtx, redisURL)
	if err != nil {
		return fmt.Errorf("initialize session storage: %w", err)
	}
	defer func() { _ = redisClient.Close() }()

	sessions := session.NewStore(redisClient)

	checkCtx, cancelCheck := context.WithTimeout(serviceCtx, 3*time.Second)
	err = sessions.Check(checkCtx)
	cancelCheck()
	if err != nil {
		return fmt.Errorf("check session storage: %w", err)
	}

	listener, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		return fmt.Errorf("listen on Authentication gRPC port %s: %w", grpcPort, err)
	}

	otpKey, err := emailverification.ParseKey(os.Getenv("EMAIL_OTP_HMAC_KEY"))
	if err != nil {
		return fmt.Errorf("load EMAIL_OTP_HMAC_KEY: %w", err)
	}
	emailCodec, err := emailverification.NewCodec(os.Getenv("EMAIL_DELIVERY_KEY"))
	if err != nil {
		return fmt.Errorf("load EMAIL_DELIVERY_KEY: %w", err)
	}

	userEmails, err := emailverification.NewUserEmailCodec(
		os.Getenv("EMAIL_ENCRYPTION_KEY"),
		os.Getenv("EMAIL_LOOKUP_KEY"),
	)
	if err != nil {
		return fmt.Errorf("configure user email storage: %w", err)
	}

	repo := storage.NewPostgresStorage(db, userEmails)
	authManager := service.NewAuthManager(repo, logger, jwtSecret, accessExp, refreshExp, sessions, otpKey, emailCodec)

	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			intercaptor.AuthInterceptor(jwtSecret, sessions),
			intercaptor.PasswordWorkLimit(4),
			intercaptor.AuthRateLimit(redisClient, userEmails.RateLimitDigest),
		),
	)
	pb.RegisterAuthServiceServer(grpcServer, authManager)

	healthServer := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)
	serviceName := pb.AuthService_ServiceDesc.ServiceName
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

	broker := os.Getenv("KAFKA_ADDR")
	if broker == "" {
		return errors.New("KAFKA_ADDR is required")
	}
	tlsConfig, err := kafkaevent.LoadServiceClientTLS()
	if err != nil {
		return fmt.Errorf("configure Kafka TLS: %w", err)
	}

	transport := &kafka.Transport{TLS: tlsConfig}
	defer transport.CloseIdleConnections()

	relay := kafkaevent.NewAuthEmailRelay(db, broker, logger, transport)
	relayCtx, cancelRelay := context.WithCancel(serviceCtx)
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		relay.Run(relayCtx)
	}()
	defer func() {
		cancelRelay()
		<-relayDone
		if err := relay.Close(); err != nil {
			logger.Error("Close Auth outbox relay failed", "error", err)
		}
	}()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- grpcServer.Serve(listener)
	}()

	logger.Info("Auth service started", "grpc_port", grpcPort)

	select {
	case err := <-serveErr:
		if err != nil {
			return fmt.Errorf("serve Auth gRPC: %w", err)
		}
		return nil

	case <-serviceCtx.Done():
		logger.Info("Stopping Auth service")
		healthServer.Shutdown()

		forceStop := time.AfterFunc(5*time.Second, grpcServer.Stop)
		grpcServer.GracefulStop()
		forceStop.Stop()

		return nil
	}
}

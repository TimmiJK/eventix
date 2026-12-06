package main

import (
	"context"
	"errors"
	"eventix/gateway/graph"
	grpcclients "eventix/gateway/internal/grpc_clients"
	"eventix/gateway/internal/middleware"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/joho/godotenv"
	"gopkg.in/natefinch/lumberjack.v2"
)

func main() {
	if err := run(); err != nil {
		log.Printf("Gateway stopped: %v", err)
		os.Exit(1)
	}
}

func run() error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if logPath := os.Getenv("LOG_FILE_PATH_GATEWAY"); logPath != "" {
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

	authAddr := os.Getenv("AUTH_SERVICE_ADDR")
	catalogAddr := os.Getenv("CATALOG_SERVICE_ADDR")
	bookingAddr := os.Getenv("BOOKING_SERVICE_ADDR")
	port := os.Getenv("GATEWAY_PORT")

	if authAddr == "" || catalogAddr == "" || bookingAddr == "" || port == "" {
		return errors.New("AUTH_SERVICE_ADDR, CATALOG_SERVICE_ADDR, BOOKING_SERVICE_ADDR, and GATEWAY_PORT are required")
	}

	clients, err := grpcclients.NewClients(authAddr, catalogAddr, bookingAddr)
	if err != nil {
		return fmt.Errorf("Create new clients: %w", err)
	}

	defer func() {
		if err := clients.Close(); err != nil {
			logger.Error("close gRPC connections", "error", err)
		}
	}()

	resolver := graph.NewResolver(clients)

	gql := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: resolver}))
	gql.AddTransport(transport.POST{})
	gql.Use(extension.FixedComplexityLimit(200))

	development := os.Getenv("APP_ENV") == "development"
	mux := http.NewServeMux()

	if development {
		gql.Use(extension.Introspection{})
		mux.Handle("GET /{$}", playground.Handler("GraphQL Playground", "/query"))
	}

	query := middleware.AuthMiddleware(logger)(gql)

	if os.Getenv("APP_ENV") == "production" {
		limits := &middleware.PublicLimits{}
		gql.AroundFields(limits.Field)
		query = limits.HTTP(query)
	}

	mux.Handle("POST /query",
		http.MaxBytesHandler(withRequestTimeout(8*time.Second, query), 64<<10))

	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()

		if err := clients.Ready(ctx); err != nil {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusNoContent)
	})

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      12 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	logger.Info("Gateway is running", "port", port)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			return errors.Join(err, server.Close())
		}

		err := <-serveErr
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	}
}

func withRequestTimeout(timeout time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

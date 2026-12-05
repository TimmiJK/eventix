package grpcclients

import (
	"context"
	"errors"
	authPb "eventix/proto/auth/pb"
	bookingPb "eventix/proto/booking/pb"
	catalogPb "eventix/proto/catalog/pb"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
)

type Clients struct {
	Auth          authPb.AuthServiceClient
	Catalog       catalogPb.CatalogServiceClient
	Booking       bookingPb.BookingServiceClient
	healthClients map[string]grpc_health_v1.HealthClient
	conns         []*grpc.ClientConn
}

func NewClients(authAddr, catalogAddr, bookingAddr string) (*Clients, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()

			return invoke(ctx, method, req, reply, cc, opts...)
		}),
	}

	authConn, err := grpc.NewClient(authAddr, opts...)
	if err != nil {
		return nil, err
	}

	catalogConn, err := grpc.NewClient(catalogAddr, opts...)
	if err != nil {
		return nil, err
	}

	bookingConn, err := grpc.NewClient(bookingAddr, opts...)
	if err != nil {
		return nil, err
	}

	return &Clients{
		Auth:    authPb.NewAuthServiceClient(authConn),
		Catalog: catalogPb.NewCatalogServiceClient(catalogConn),
		Booking: bookingPb.NewBookingServiceClient(bookingConn),
		healthClients: map[string]grpc_health_v1.HealthClient{
			"auth":    grpc_health_v1.NewHealthClient(authConn),
			"catalog": grpc_health_v1.NewHealthClient(catalogConn),
			"booking": grpc_health_v1.NewHealthClient(bookingConn),
		},
		conns: []*grpc.ClientConn{authConn, catalogConn, bookingConn},
	}, nil
}

func (c *Clients) Ready(ctx context.Context) error {
	for name, client := range c.healthClients {
		result, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		if err != nil {
			return fmt.Errorf("%s health check: %w", name, err)
		}
		if result.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			return fmt.Errorf("%s is not serving", name)
		}
	}
	return nil
}

func (c *Clients) Close() error {
	var closeErr error
	for _, conn := range c.conns {
		closeErr = errors.Join(closeErr, conn.Close())
	}
	return closeErr
}

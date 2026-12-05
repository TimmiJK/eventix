package servicehealth

import (
	"context"
	"time"

	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func Watch(ctx context.Context, server *health.Server, serviceName string, checks ...func(context.Context) error) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for ctx.Err() == nil {
		checkCtx, cancel := context.WithTimeout(ctx, time.Second)
		state := healthpb.HealthCheckResponse_SERVING
		for _, check := range checks {
			if err := check(checkCtx); err != nil {
				state = healthpb.HealthCheckResponse_NOT_SERVING
				break
			}
		}
		cancel()

		if ctx.Err() != nil {
			return
		}
		server.SetServingStatus("", state)
		server.SetServingStatus(serviceName, state)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

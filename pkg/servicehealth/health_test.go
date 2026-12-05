package servicehealth

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestWatchDependencyFailureAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const service = "booking.BookingService"
		server := health.NewServer()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var unavailable atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			Watch(ctx, server, service, func(context.Context) error {
				if unavailable.Load() {
					return errors.New("dependency unavailable")
				}
				return nil
			})
		}()
		assertStatus := func(want healthpb.HealthCheckResponse_ServingStatus) {
			t.Helper()
			for _, name := range []string{"", service} {
				got, err := server.Check(t.Context(), &healthpb.HealthCheckRequest{Service: name})
				if err != nil || got.GetStatus() != want {
					t.Fatalf("health %q = %s, %v; want %s", name, got.GetStatus(), err, want)
				}
			}
		}

		synctest.Wait()
		assertStatus(healthpb.HealthCheckResponse_SERVING)

		unavailable.Store(true)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		assertStatus(healthpb.HealthCheckResponse_NOT_SERVING)

		unavailable.Store(false)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		assertStatus(healthpb.HealthCheckResponse_SERVING)

		cancel()
		<-done
	})
}

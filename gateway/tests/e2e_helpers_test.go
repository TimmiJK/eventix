package tests

import (
	"database/sql"
	"eventix/pkg/helpers"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	e2eJWTSecret       = "test-secret"
	unavailableAddress = "127.0.0.1:1"
)

type e2eGateway struct {
	DB         *sql.DB
	GatewayURL string
}

func startAuthGateway(t *testing.T) e2eGateway {
	t.Helper()
	db, backendEnv := startE2EStorage(t)
	kafkaEnv := e2eKafkaEnv(unavailableAddress, helpers.NewTestKafkaTLS(t))
	authAddr := startE2EAuth(t, backendEnv, kafkaEnv)
	return e2eGateway{DB: db, GatewayURL: startE2EGateway(t, authAddr, unavailableAddress, unavailableAddress)}
}

func startCatalogGateway(t *testing.T) e2eGateway {
	t.Helper()
	db, backendEnv := startE2EStorage(t)
	kafkaEnv := e2eKafkaEnv(unavailableAddress, helpers.NewTestKafkaTLS(t))
	authAddr := startE2EAuth(t, backendEnv, kafkaEnv)
	catalogAddr := startE2ECatalog(t, backendEnv, kafkaEnv)
	return e2eGateway{DB: db, GatewayURL: startE2EGateway(t, authAddr, catalogAddr, unavailableAddress)}
}

func startE2EStorage(t *testing.T) (*sql.DB, []string) {
	t.Helper()
	db, env := helpers.StartTestPostgresWithEnv(t)
	return db, append(env, "REDIS_URL="+helpers.StartTestRedis(t))
}

func startE2EAuth(t *testing.T, backendEnv, kafkaEnv []string) string {
	t.Helper()
	env := slices.Concat(backendEnv, kafkaEnv, []string{
		"JWT_ACCESS_TOKEN_EXPIRATION=15m",
		"JWT_REFRESH_TOKEN_EXPIRATION=60m",
		"EMAIL_OTP_HMAC_KEY=" + helpers.TestEmailHMACKey,
		"EMAIL_DELIVERY_KEY=" + helpers.TestEmailDeliveryKey,
		"EMAIL_ENCRYPTION_KEY=" + helpers.TestEmailEncryptionKey,
		"EMAIL_LOOKUP_KEY=" + helpers.TestEmailLookupKey,
	})
	addr, _ := startE2EProcess(t, "auth", "services/auth/cmd", "AUTH_GRPC_PORT", env)
	return addr
}

func startE2ECatalog(t *testing.T, backendEnv, kafkaEnv []string) string {
	t.Helper()
	addr, _ := startE2EProcess(t, "catalog", "services/catalog/cmd", "CATALOG_GRPC_PORT", slices.Concat(backendEnv, kafkaEnv))
	return addr
}

func startE2EGateway(t *testing.T, authAddr, catalogAddr, bookingAddr string) string {
	t.Helper()
	addr, _ := startE2EProcess(t, "gateway", "gateway/cmd", "GATEWAY_PORT", []string{
		"AUTH_SERVICE_ADDR=" + authAddr,
		"CATALOG_SERVICE_ADDR=" + catalogAddr,
		"BOOKING_SERVICE_ADDR=" + bookingAddr,
	})
	return "http://" + addr
}

func e2eKafkaEnv(broker string, identity helpers.TestKafkaTLS) []string {
	return []string{
		"KAFKA_ADDR=" + broker,
		"KAFKA_TLS_DIR=" + identity.Dir,
		"KAFKA_TLS_SERVER_NAME=" + identity.Config.ServerName,
	}
}

func startE2EProcess(t *testing.T, name, sourceDir, portKey string, env []string) (string, func()) {
	t.Helper()
	runDir := t.TempDir()
	bin := filepath.Join(runDir, name)
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".")
	build.Dir = filepath.Join(helpers.RepoRoot(t), sourceDir)
	output, err := build.CombinedOutput()
	require.NoError(t, err, "build %s: %s", name, output)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, listener.Close())
	require.NoError(t, err)

	cmd := exec.Command(bin)
	cmd.Dir = runDir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = slices.Concat(os.Environ(), env, []string{
		"JWT_SECRET=" + e2eJWTSecret,
		portKey + "=" + port,
		"LOG_FILE_PATH_" + strings.ToUpper(name) + "=" + filepath.Join(runDir, name+".log"),
	})
	require.NoError(t, cmd.Start(), "start %s", name)

	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(done)
	}()
	stop := func() {
		select {
		case <-done:
		default:
			_ = cmd.Process.Kill()
			<-done
		}
	}
	t.Cleanup(stop)

	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-done:
			t.Fatalf("%s exited before listening on %s: %v", name, addr, exitErr)
		case <-timeout.C:
			t.Fatalf("%s did not start listening on %s", name, addr)
		case <-poll.C:
			conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
			if err == nil {
				require.NoError(t, conn.Close())
				return addr, stop
			}
		}
	}
}

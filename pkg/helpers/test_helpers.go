package helpers

import (
	"context"
	"database/sql"
	posgresPkg "eventix/pkg/postgres"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func RepoRoot(t *testing.T) string {
	t.Helper()

	dir, err := os.Getwd()
	require.NoError(t, err)

	for i := 0; i < 10; i++ {
		if _, err := os.Stat(filepath.Join(dir, ".gitignore")); err == nil {
			return dir
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}

	t.Fatal("repo root not found (.gitignore marker)")
	return ""
}

func freePort(t *testing.T) int {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close(), "release test port")
	return port
}

func StartTestPostgres(t *testing.T) *sql.DB {
	t.Helper()
	db, _ := startTestPostgres(t)
	return db
}

func StartTestPostgresWithEnv(t *testing.T) (*sql.DB, []string) {
	t.Helper()
	db, dsn := startTestPostgres(t)
	address, err := url.Parse(dsn)
	require.NoError(t, err)
	password, _ := address.User.Password()
	return db, []string{
		"DB_HOST=" + address.Hostname(),
		"DB_PORT=" + address.Port(),
		"DB_USER=" + address.User.Username(),
		"DB_PASSWORD=" + password,
		"DB_NAME=" + address.Path[1:],
	}
}

func startTestPostgres(t *testing.T) (*sql.DB, string) {
	t.Helper()
	migrations, err := filepath.Glob(filepath.Join(RepoRoot(t), "migrations", "*.up.sql"))
	require.NoError(t, err)
	require.NotEmpty(t, migrations)
	dbContainer, err := postgres.Run(t.Context(), "postgres:15-alpine",
		postgres.WithDatabase("eventix_test"),
		postgres.WithUsername("testuser"),
		postgres.WithPassword("test-password"),
		postgres.WithInitScripts(migrations...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			wait.ForListeningPort("5432/tcp"),
		),
	)
	if dbContainer != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := dbContainer.Terminate(ctx); err != nil {
				t.Errorf("terminate PostgreSQL container: %v", err)
			}
		})
	}
	require.NoError(t, err)

	dsn, err := dbContainer.ConnectionString(t.Context(), "sslmode=disable")
	require.NoError(t, err)
	db, err := posgresPkg.NewPostgresDB(dsn)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
	})
	require.NoError(t, db.PingContext(t.Context()))
	return db, dsn
}

func StartTestRedis(t *testing.T) string {
	t.Helper()

	container, err := testcontainers.GenericContainer(
		t.Context(),
		testcontainers.GenericContainerRequest{
			Started: true,
			ContainerRequest: testcontainers.ContainerRequest{
				Image:        "redis:8",
				ExposedPorts: []string{"6379/tcp"},
				WaitingFor:   wait.ForListeningPort("6379/tcp"),
			},
		},
	)
	if container != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			if err := container.Terminate(ctx); err != nil {
				t.Errorf("terminate Redis container: %v", err)
			}
		})
	}
	require.NoError(t, err)

	host, err := container.Host(t.Context())
	require.NoError(t, err)
	port, err := container.MappedPort(t.Context(), "6379/tcp")
	require.NoError(t, err)

	return "redis://" + net.JoinHostPort(host, port.Port()) + "/0"
}

func StartTestKafka(t *testing.T, identity TestKafkaTLS, topics ...string) string {
	t.Helper()

	hostPort := freePort(t)
	brokerAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(hostPort))

	broker, err := testcontainers.GenericContainer(
		t.Context(),
		testcontainers.GenericContainerRequest{
			Started: true,
			ContainerRequest: testcontainers.ContainerRequest{
				Image:        "apache/kafka:4.1.2",
				ExposedPorts: []string{"9092/tcp"},
				Files: []testcontainers.ContainerFile{
					{HostFilePath: filepath.Join(identity.Dir, "ca.crt"), ContainerFilePath: "/tmp/kafka-test-ca.pem", FileMode: 0444},
					{HostFilePath: filepath.Join(identity.Dir, "broker.pem"), ContainerFilePath: "/tmp/kafka-test-broker.pem", FileMode: 0444},
				},
				HostConfigModifier: func(config *container.HostConfig) {
					config.PortBindings = network.PortMap{
						network.MustParsePort("9092/tcp"): {{
							HostIP:   netip.MustParseAddr("127.0.0.1"),
							HostPort: strconv.Itoa(hostPort),
						}},
					}
				},
				Env: map[string]string{
					"CLUSTER_ID":                                       "4L6g3nShT-eMCtK--X86sw",
					"KAFKA_NODE_ID":                                    "1",
					"KAFKA_PROCESS_ROLES":                              "broker,controller",
					"KAFKA_CONTROLLER_QUORUM_VOTERS":                   "1@localhost:29093",
					"KAFKA_LISTENERS":                                  "HOST://:9092,INTERNAL://:29092,CONTROLLER://:29093",
					"KAFKA_ADVERTISED_LISTENERS":                       "HOST://" + brokerAddr + ",INTERNAL://localhost:29092",
					"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":             "HOST:SSL,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
					"KAFKA_LISTENER_NAME_HOST_SSL_CLIENT_AUTH":         "required",
					"KAFKA_LISTENER_NAME_HOST_SSL_KEYSTORE_TYPE":       "PEM",
					"KAFKA_LISTENER_NAME_HOST_SSL_KEYSTORE_LOCATION":   "/tmp/kafka-test-broker.pem",
					"KAFKA_LISTENER_NAME_HOST_SSL_TRUSTSTORE_TYPE":     "PEM",
					"KAFKA_LISTENER_NAME_HOST_SSL_TRUSTSTORE_LOCATION": "/tmp/kafka-test-ca.pem",
					"KAFKA_INTER_BROKER_LISTENER_NAME":                 "INTERNAL",
					"KAFKA_CONTROLLER_LISTENER_NAMES":                  "CONTROLLER",
					"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":           "1",
					"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":           "0",
					"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                  "false",
				},
				WaitingFor: wait.ForLog("Kafka Server started").
					WithStartupTimeout(90 * time.Second),
			},
		},
	)

	if broker != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			if err := broker.Terminate(ctx); err != nil {
				t.Errorf("terminate Kafka container: %v", err)
			}
		})
	}
	require.NoError(t, err, "start Kafka test container")

	for _, topic := range topics {
		createTestKafkaTopic(t, broker, topic)
	}

	return brokerAddr
}

func createTestKafkaTopic(t *testing.T, broker testcontainers.Container, topic string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	exitCode, output, err := broker.Exec(ctx, []string{
		"/opt/kafka/bin/kafka-topics.sh",
		"--bootstrap-server", "localhost:29092",
		"--create",
		"--if-not-exists",
		"--topic", topic,
		"--partitions", "1",
		"--replication-factor", "1",
	})
	require.NoError(t, err, "execute kafka-topics for %s", topic)

	body, err := io.ReadAll(output)
	require.NoError(t, err, "read kafka-topics output for %s", topic)
	require.Zero(t, exitCode, "create Kafka topic %s: %s", topic, body)
}

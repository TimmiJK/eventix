package kafkaevent

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
)

func LoadServiceClientTLS() (*tls.Config, error) {
	dir := cmp.Or(os.Getenv("KAFKA_TLS_DIR"), "/run/kafka-client")
	serverName := cmp.Or(os.Getenv("KAFKA_TLS_SERVER_NAME"), "kafka")
	return LoadClientTLS(
		filepath.Join(dir, "ca.crt"),
		filepath.Join(dir, "tls.crt"),
		filepath.Join(dir, "tls.key"),
		serverName,
	)
}

func LoadClientTLS(caFile, certFile, keyFile, serverName string) (*tls.Config, error) {
	if serverName == "" {
		return nil, fmt.Errorf("kafka TLS server name is required")
	}

	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read Kafka CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("kafka CA file contains no valid certificates")
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load Kafka client certificate: %w", err)
	}

	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      pool,
		Certificates: []tls.Certificate{cert},
		ServerName:   serverName,
	}, nil
}

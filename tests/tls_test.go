package tests

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func tcpAddress(endpoint string) string {
	if parsed, err := url.Parse(endpoint); err == nil && parsed.Host != "" {
		return parsed.Host
	}
	return endpoint
}
func TestTLSNegotiatesVerifiedHTTP2(t *testing.T) {
	if os.Getenv("ETCD_CA_FILE") == "" {
		t.Skip("requires TLS TCP profile")
	}
	config := clientConfiguration(t)
	config.TLS.NextProtos = []string{"h2"}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 4 * time.Second}, "tcp", tcpAddress(config.Endpoints[0]), config.TLS)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != "h2" || len(state.VerifiedChains) == 0 || state.Version < tls.VersionTLS12 {
		t.Fatalf("unverified or wrong protocol: %s TLS %x", state.NegotiatedProtocol, state.Version)
	}
}
func TestTLSRejectsUnauthenticatedClients(t *testing.T) {
	if os.Getenv("ETCD_CA_FILE") == "" {
		t.Skip("requires TLS TCP profile")
	}
	valid := clientConfiguration(t)
	cases := []struct {
		name string
		tls  *tls.Config
	}{
		{"no_client_certificate", func() *tls.Config { c := valid.TLS.Clone(); c.Certificates = nil; return c }()},
		{"untrusted_ca", func() *tls.Config { c := valid.TLS.Clone(); c.RootCAs = x509.NewCertPool(); return c }()},
		{"wrong_hostname", func() *tls.Config { c := valid.TLS.Clone(); c.ServerName = "not-the-etcd-server.invalid"; return c }()},
		{"plaintext", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var transport credentials.TransportCredentials = insecure.NewCredentials()
			if tc.tls != nil {
				transport = credentials.NewTLS(tc.tls)
			}
			conn, err := grpc.NewClient(tcpAddress(valid.Endpoints[0]), grpc.WithTransportCredentials(transport))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			if _, err = pb.NewKVClient(conn).Range(ctx, &pb.RangeRequest{Key: []byte("/tls/no-access")}); err == nil {
				t.Fatal("unauthenticated client read storage")
			}
		})
	}
}

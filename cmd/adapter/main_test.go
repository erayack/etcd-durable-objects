package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEndpointValidation(t *testing.T) {
	cases := []struct {
		name, listen, backend string
		tls, valid            bool
	}{
		{"loopback", "127.0.0.1:23790", "http://127.0.0.1:18787", false, true},
		{"ipv6", "[::1]:23790", "http://[::1]:18787", false, true},
		{"wildcard_without_tls", "0.0.0.0:23790", "http://127.0.0.1:18787", false, false},
		{"wildcard_with_tls", "0.0.0.0:23790", "http://store.internal", true, true},
		{"binding_without_tls", "127.0.0.1:23790", "http://store.internal", false, false},
		{"private_backend", "127.0.0.1:23790", "http://10.0.0.1", true, false},
		{"public_backend", "127.0.0.1:23790", "http://example.com", true, false},
		{"userinfo", "127.0.0.1:23790", "http://user:password@127.0.0.1:80", false, false},
		{"query", "127.0.0.1:23790", "http://127.0.0.1:80?x=y", false, false},
		{"fragment", "127.0.0.1:23790", "http://127.0.0.1:80#x", false, false},
		{"path", "127.0.0.1:23790", "http://127.0.0.1:80/rpc", false, false},
		{"https_backend", "127.0.0.1:23790", "https://127.0.0.1:80", true, false},
		{"hostname_listener", "localhost:23790", "http://127.0.0.1:80", false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := validateEndpoints(c.listen, c.backend, c.tls); (err == nil) != c.valid {
				t.Fatalf("valid=%t error=%v", c.valid, err)
			}
		})
	}
}
func certificate(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encoded}))
}
func TestTLSConfiguration(t *testing.T) {
	cert, key := certificate(t)
	for _, c := range []struct {
		name, cert, key, ca string
		valid               bool
	}{
		{"plaintext", "", "", "", true}, {"tls", cert, key, "", true}, {"mtls", cert, key, cert, true},
		{"missing_key", cert, "", "", false}, {"missing_cert", "", key, "", false},
		{"bad_pair", "invalid", key, "", false}, {"bad_ca", cert, key, "invalid", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := transportOptions(c.cert, c.key, c.ca)
			if (err == nil) != c.valid {
				t.Fatalf("valid=%t error=%v", c.valid, err)
			}
		})
	}
}
func TestBackendResponseValidation(t *testing.T) {
	for _, c := range []struct {
		name, body string
		httpStatus int
		want       codes.Code
	}{
		{"success", `{"revision":1}`, 200, codes.OK},
		{"missing_revision", `{}`, 200, codes.Unavailable},
		{"negative_revision", `{"revision":-1}`, 200, codes.Unavailable},
		{"bad_json", `not json`, 200, codes.Unavailable},
		{"trailing_json", `{"revision":1}{"revision":2}`, 200, codes.Unavailable},
		{"http_failure", `{"revision":1}`, 503, codes.Unavailable},
		{"unknown_error", `{"error":{"code":"unknown","message":"failure"}}`, 400, codes.Internal},
		{"invalid", `{"error":{"code":"invalid_argument","message":"bad input"}}`, 400, codes.InvalidArgument},
		{"limit", `{"error":{"code":"resource_exhausted","message":"limit"}}`, 413, codes.ResourceExhausted},
		{"missing", `{"error":{"code":"not_found","message":"missing"}}`, 400, codes.NotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(c.httpStatus); w.Write([]byte(c.body)) }))
			defer backend.Close()
			s := server{backend: backend.URL, http: backend.Client()}
			_, err := s.call(context.Background(), map[string]any{"op": "current"})
			if status.Code(err) != c.want {
				t.Fatalf("wanted %v got %v", c.want, err)
			}
		})
	}
}
func TestBackendCancellation(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer backend.Close()
	s := server{backend: backend.URL, http: backend.Client()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.call(ctx, map[string]any{"op": "current"})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("canceled request returned %v", err)
	}
}
func TestConcurrentBackendReads(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"revision":7}`)) }))
	defer backend.Close()
	s := server{backend: backend.URL, http: backend.Client()}
	var group sync.WaitGroup
	for i := 0; i < 40; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			r, err := s.call(context.Background(), map[string]any{"op": "current"})
			if err != nil || r.Revision != 7 {
				t.Errorf("concurrent read: %#v %v", r, err)
			}
		}()
	}
	group.Wait()
}

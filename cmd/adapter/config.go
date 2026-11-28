package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"net"
	"net/http"
	"net/url"
	"time"
)

func backendHTTPClient() *http.Client {
	return &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func transportOptions(certPEM, keyPEM, clientCA string) ([]grpc.ServerOption, error) {
	if certPEM == "" && keyPEM == "" && clientCA == "" {
		return nil, nil
	}
	if certPEM == "" || keyPEM == "" {
		return nil, errors.New("both TLS certificate and key are required")
	}
	certificate, err := tls.X509KeyPair([]byte(certPEM), []byte(keyPEM))
	if err != nil {
		return nil, errors.New("invalid TLS certificate or key")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}}
	if clientCA != "" {
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM([]byte(clientCA)) {
			return nil, errors.New("invalid client CA")
		}
		config.ClientCAs = roots
		config.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return []grpc.ServerOption{grpc.Creds(credentials.NewTLS(config))}, nil
}
func validateEndpoints(listen, backend string, tlsEnabled bool) error {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return errors.New("listener must be an IP address and port")
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return errors.New("listener must use an IP address")
	}
	if !ip.IsLoopback() && !tlsEnabled {
		return errors.New("non-loopback listeners require TLS")
	}
	u, err := url.Parse(backend)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("backend must be an HTTP origin without credentials, path, query or fragment")
	}
	if u.Hostname() == "store.internal" && tlsEnabled {
		return nil
	}
	backendIP := net.ParseIP(u.Hostname())
	if backendIP == nil || !backendIP.IsLoopback() {
		return errors.New("backend must use a loopback IP or the TLS container's store.internal binding")
	}
	return nil
}

package main

import (
	"net"
	"testing"
)

func FuzzEndpointValidation(f *testing.F) {
	f.Add("127.0.0.1:23790", "http://127.0.0.1:18787", false)
	f.Add("0.0.0.0:23790", "http://store.internal", true)
	f.Add("[::1]:23790", "http://[::1]:18787", false)
	f.Fuzz(func(t *testing.T, listen, backend string, tlsEnabled bool) {
		if len(listen) > 2048 || len(backend) > 2048 {
			return
		}
		err := validateEndpoints(listen, backend, tlsEnabled)
		if err == nil && !tlsEnabled {
			host, _, err := net.SplitHostPort(listen)
			if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
				t.Fatal("plaintext listener escaped loopback")
			}
		}
	})
}

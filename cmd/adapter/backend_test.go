package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBackendRedirectIsNotFollowed(t *testing.T) {
	var escaped atomic.Int64
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { escaped.Add(1); w.Write([]byte(`{"revision":1}`)) }))
	defer destination.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", destination.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
		w.Write([]byte(`{"revision":1}`))
	}))
	defer redirect.Close()
	s := server{backend: redirect.URL, http: backendHTTPClient()}
	if _, err := s.call(context.Background(), map[string]any{"op": "current"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("redirect returned %v", err)
	}
	if escaped.Load() != 0 {
		t.Fatal("backend request escaped through a redirect")
	}
}
func TestBackendResponseSizeLimit(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"revision":1,"padding":"`))
		w.Write([]byte(strings.Repeat("x", 8<<20)))
		w.Write([]byte(`"}`))
	}))
	defer backend.Close()
	s := server{backend: backend.URL, http: backendHTTPClient()}
	if _, err := s.call(context.Background(), map[string]any{"op": "current"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("oversized response returned %v", err)
	}
}

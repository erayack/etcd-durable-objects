package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestBackendFailureEndsHalfClosedWatch(t *testing.T) {
	release := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if string(payload) == `{"op":"current"}` {
			w.Write([]byte(`{"revision":1}`))
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"revision":1}`))
	}))
	defer backend.Close()
	listener := bufconn.Listen(1 << 20)
	rpc := grpc.NewServer()
	pb.RegisterWatchServer(rpc, &server{backend: backend.URL, http: backend.Client()})
	go rpc.Serve(listener)
	defer rpc.Stop()
	conn, err := grpc.NewClient("passthrough:///watch", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := pb.NewWatchClient(conn).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("/watch")}}}); err != nil {
		t.Fatal(err)
	}
	created, err := stream.Recv()
	if err != nil || !created.Created {
		t.Fatalf("create: %#v %v", created, err)
	}
	if err = stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	canceled, err := stream.Recv()
	if err != nil || !canceled.Canceled {
		t.Fatalf("backend cancellation: %#v %v", canceled, err)
	}
	if _, err = stream.Recv(); err != io.EOF {
		t.Fatalf("half-closed stream remained open after its last watch failed: %v", err)
	}
}

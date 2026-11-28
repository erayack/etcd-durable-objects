package tests

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

func storageURL(t *testing.T) string {
	t.Helper()
	value := os.Getenv("STORE_RPC_URL")
	if value == "" {
		value = "http://127.0.0.1:18787/rpc"
	}
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "http" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() || u.Path != "/rpc" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		t.Fatal("storage tests require a loopback HTTP /rpc endpoint")
	}
	return value
}
func TestWatchContinuesAfterClientHalfClose(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte(k)}}}); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || !r.Created {
		t.Fatalf("create: %#v %v", r, err)
	}
	if err = stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, k, "after-half-close"); err != nil {
		t.Fatal(err)
	}
	r, err = stream.Recv()
	if err != nil {
		t.Fatalf("response stream closed with client request stream: %v", err)
	}
	if len(r.Events) != 1 || r.Events[0].Type != mvccpb.PUT || string(r.Events[0].Kv.Value) != "after-half-close" {
		t.Fatalf("missing event after half-close: %#v", r)
	}
}
func TestInvalidWatchFilterRejected(t *testing.T) {
	c, ctx := connection(t)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte(key(t)), Filters: []pb.WatchCreateRequest_FilterType{99}}}}); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Canceled || r.CancelReason == "" {
		t.Fatalf("unknown filter was silently accepted: %#v", r)
	}
}
func TestStorageRequestLimitCountsBytes(t *testing.T) {
	if os.Getenv("DEMO_ENDPOINT") == "" {
		t.Skip("requires local storage runtime")
	}
	body := append([]byte(`{"op":"current","padding":"`), bytes.Repeat([]byte("é"), 9000)...)
	body = append(body, []byte(`"}`)...)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, storageURL(t), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	io.Copy(io.Discard, response.Body)
	if response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("byte limit accepted %d bytes with HTTP %d", len(body), response.StatusCode)
	}
}

package tests

import (
	"bytes"
	"context"
	"io"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func sendWatch(t *testing.T, stream pb.Watch_WatchClient, request *pb.WatchCreateRequest) *pb.WatchResponse {
	t.Helper()
	if err := stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: request}}); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestWatchHalfClosePreservesRequestOrder(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte(k)}}}); err != nil {
		t.Fatal(err)
	}
	if err = stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || !r.Created {
		t.Fatalf("half-close overtook create: %#v %v", r, err)
	}
	if _, err = c.Put(ctx, k, "ordered"); err != nil {
		t.Fatal(err)
	}
	r, err = stream.Recv()
	if err != nil || len(r.Events) != 1 {
		t.Fatalf("event after half-close: %#v %v", r, err)
	}
}
func TestEmptyWatchHalfCloseEndsCleanly(t *testing.T) {
	c, ctx := connection(t)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Recv(); err != io.EOF {
		t.Fatalf("empty stream returned %v", err)
	}
}
func TestWatchFilters(t *testing.T) {
	for _, filter := range []pb.WatchCreateRequest_FilterType{pb.WatchCreateRequest_NOPUT, pb.WatchCreateRequest_NODELETE} {
		t.Run(filter.String(), func(t *testing.T) {
			c, ctx := connection(t)
			k := key(t)
			stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if r := sendWatch(t, stream, &pb.WatchCreateRequest{Key: []byte(k), Filters: []pb.WatchCreateRequest_FilterType{filter}}); !r.Created {
				t.Fatal("watch not created")
			}
			if _, err = c.Put(ctx, k, "first"); err != nil {
				t.Fatal(err)
			}
			if _, err = c.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
			r, err := stream.Recv()
			if err != nil || len(r.Events) != 1 {
				t.Fatalf("filtered watch: %#v %v", r, err)
			}
			want := mvccpb.PUT
			if filter == pb.WatchCreateRequest_NOPUT {
				want = mvccpb.DELETE
			}
			if r.Events[0].Type != want {
				t.Fatalf("unexpected filtered event: %#v", r)
			}
		})
	}
}
func TestWatchMultiplexCancelAndProgress(t *testing.T) {
	c, ctx := connection(t)
	prefix := key(t)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{11, 12} {
		r := sendWatch(t, stream, &pb.WatchCreateRequest{Key: []byte(prefix + string(rune(id))), WatchId: id})
		if !r.Created || r.WatchId != id {
			t.Fatalf("create ID: %#v", r)
		}
	}
	if err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{CancelRequest: &pb.WatchCancelRequest{WatchId: 11}}}); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || !r.Canceled || r.WatchId != 11 {
		t.Fatalf("cancel: %#v %v", r, err)
	}
	if _, err = c.Put(ctx, prefix+string(rune(11)), "canceled"); err != nil {
		t.Fatal(err)
	}
	written, err := c.Put(ctx, prefix+string(rune(12)), "active")
	if err != nil {
		t.Fatal(err)
	}
	r, err = stream.Recv()
	if err != nil || r.WatchId != 12 || len(r.Events) != 1 || string(r.Events[0].Kv.Value) != "active" {
		t.Fatalf("multiplex: %#v %v", r, err)
	}
	if err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_ProgressRequest{ProgressRequest: &pb.WatchProgressRequest{}}}); err != nil {
		t.Fatal(err)
	}
	r, err = stream.Recv()
	if err != nil || r.WatchId != 12 || len(r.Events) != 0 || r.Header.Revision < written.Header.Revision {
		t.Fatalf("progress: %#v %v", r, err)
	}
}
func TestInvalidWatchRequests(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	current, err := c.Get(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name    string
		request *pb.WatchCreateRequest
	}{
		{"empty_key", &pb.WatchCreateRequest{}},
		{"negative_revision", &pb.WatchCreateRequest{Key: []byte(k), StartRevision: -1}},
		{"future_revision", &pb.WatchCreateRequest{Key: []byte(k), StartRevision: current.Header.Revision + 100}},
		{"fragmentation", &pb.WatchCreateRequest{Key: []byte(k), Fragment: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
			if err != nil {
				t.Fatal(err)
			}
			r := sendWatch(t, stream, tc.request)
			if !r.Canceled || r.CancelReason == "" {
				t.Fatalf("invalid watch accepted: %#v", r)
			}
			stream.CloseSend()
		})
	}
}
func TestWatchContextCancellation(t *testing.T) {
	c, ctx := connection(t)
	ctx, cancel := context.WithCancel(ctx)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sendWatch(t, stream, &pb.WatchCreateRequest{Key: []byte(key(t))}).Created {
		t.Fatal("watch not created")
	}
	cancel()
	if _, err = stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("cancellation: %v", err)
	}
}
func TestWatchLargeValueReplay(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	value := string(bytes.Repeat([]byte("v"), 4096))
	var first int64
	for i := 0; i < 520; i++ {
		r, err := c.Put(ctx, k, value)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = r.Header.Revision
		}
	}
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx, grpc.MaxCallRecvMsgSize(4<<20))
	if err != nil {
		t.Fatal(err)
	}
	created := sendWatch(t, stream, &pb.WatchCreateRequest{Key: []byte(k), StartRevision: first, PrevKv: true})
	if !created.Created {
		t.Fatal("watch not created")
	}
	received := 0
	last := first - 1
	for received < 520 {
		r, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range r.Events {
			if e.Kv.ModRevision != last+1 || len(e.Kv.Value) != 4096 {
				t.Fatalf("replay gap or truncated value: %#v", e.Kv)
			}
			last = e.Kv.ModRevision
			received++
		}
	}
	if received != 520 {
		t.Fatalf("replayed %d events", received)
	}
}

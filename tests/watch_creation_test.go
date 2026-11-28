package tests

import (
	"context"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	client "go.etcd.io/etcd/client/v3"
)

func returnedWatch(t *testing.T, c *client.Client, ctx context.Context, k string, options ...client.OpOption) client.WatchChan {
	t.Helper()
	returned := make(chan client.WatchChan, 1)
	go func() { returned <- c.Watch(ctx, k, options...) }()
	select {
	case ch := <-returned:
		return ch
	case <-time.After(time.Second):
		t.Fatal("official client blocked waiting for the watch creation response")
	}
	return nil
}

func TestOfficialClientReceivesRejectedWatchCreation(t *testing.T) {
	c, parent := connection(t)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	k := key(t)
	rejected := returnedWatch(t, c, ctx, k, client.WithRev(-1))
	select {
	case response, ok := <-rejected:
		if !ok || !response.Canceled || response.Err() == nil {
			t.Fatalf("missing rejected-creation error: %#v open=%t", response, ok)
		}
	case <-time.After(time.Second):
		t.Fatal("rejected watch did not deliver its error")
	}
	valid := returnedWatch(t, c, ctx, k, client.WithCreatedNotify())
	created(t, valid)
	if _, err := c.Put(ctx, k, "valid after rejection"); err != nil {
		t.Fatal(err)
	}
	if got := event(t, valid); string(got.Kv.Value) != "valid after rejection" {
		t.Fatalf("valid watch stalled after rejection: %#v", got)
	}
}

func TestDuplicateWatchIDDoesNotCancelExistingWatch(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	stream, err := pb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if response := sendWatch(t, stream, &pb.WatchCreateRequest{Key: []byte(k), WatchId: 11}); !response.Created || response.Canceled || response.WatchId != 11 {
		t.Fatalf("initial watch: %#v", response)
	}
	rejected := sendWatch(t, stream, &pb.WatchCreateRequest{Key: []byte(k), WatchId: 11})
	if !rejected.Created || !rejected.Canceled || rejected.WatchId != -1 || rejected.CancelReason == "" {
		t.Fatalf("duplicate must reject creation without canceling ID 11: %#v", rejected)
	}
	if _, err = c.Put(ctx, k, "still active"); err != nil {
		t.Fatal(err)
	}
	response, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if response.WatchId != 11 || response.Canceled || len(response.Events) != 1 || string(response.Events[0].Kv.Value) != "still active" {
		t.Fatalf("original watch lost: %#v", response)
	}
}

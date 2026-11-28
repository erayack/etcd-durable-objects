package tests

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	client "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMissingAndEmptyValues(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	r, err := c.Get(ctx, k)
	if err != nil || r.Count != 0 {
		t.Fatalf("missing key: %#v %v", r, err)
	}
	if _, err = c.Put(ctx, k, ""); err != nil {
		t.Fatal(err)
	}
	r, err = c.Get(ctx, k)
	if err != nil || r.Count != 1 || len(r.Kvs[0].Value) != 0 {
		t.Fatalf("empty value: %#v %v", r, err)
	}
}
func TestMissingDeletePreservesRevision(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	before, err := c.Get(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := c.Delete(ctx, k)
	if err != nil || deleted.Deleted != 0 || deleted.Header.Revision != before.Header.Revision {
		t.Fatalf("missing delete: %#v %v", deleted, err)
	}
}
func TestRecreatedKeyStartsNewVersion(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	if _, err := c.Put(ctx, k, "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Delete(ctx, k); err != nil {
		t.Fatal(err)
	}
	created, err := c.Put(ctx, k, "second", client.WithPrevKV())
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Get(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if created.PrevKv != nil || r.Kvs[0].Version != 1 || r.Kvs[0].CreateRevision != created.Header.Revision {
		t.Fatalf("incorrect recreated version: %#v", r)
	}
}
func TestRangeModes(t *testing.T) {
	c, ctx := connection(t)
	prefix := key(t) + "/"
	for _, k := range []string{"a", "b", "c"} {
		if _, err := c.Put(ctx, prefix+k, "value-"+k); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("exclusive_end", func(t *testing.T) {
		r, err := c.Get(ctx, prefix+"a", client.WithRange(prefix+"c"))
		if err != nil || len(r.Kvs) != 2 {
			t.Fatalf("range: %#v %v", r, err)
		}
	})
	t.Run("count_only", func(t *testing.T) {
		r, err := c.Get(ctx, prefix, client.WithPrefix(), client.WithCountOnly())
		if err != nil || r.Count != 3 || len(r.Kvs) != 0 {
			t.Fatalf("count: %#v %v", r, err)
		}
	})
	t.Run("keys_only", func(t *testing.T) {
		r, err := c.Get(ctx, prefix, client.WithPrefix(), client.WithKeysOnly())
		if err != nil || len(r.Kvs) != 3 {
			t.Fatalf("keys: %#v %v", r, err)
		}
		for _, kv := range r.Kvs {
			if len(kv.Value) != 0 {
				t.Fatal("keys-only returned a value")
			}
		}
	})
	t.Run("equal_end", func(t *testing.T) {
		r, err := c.Get(ctx, prefix+"a", client.WithRange(prefix+"a"))
		if err != nil || r.Count != 0 {
			t.Fatalf("equal bounds: %#v %v", r, err)
		}
	})
	t.Run("limit", func(t *testing.T) {
		r, err := c.Get(ctx, prefix, client.WithPrefix(), client.WithLimit(1))
		if err != nil || r.Count != 3 || len(r.Kvs) != 1 || !r.More {
			t.Fatalf("limit: %#v %v", r, err)
		}
	})
}
func TestPutBoundariesAndFailureAtomicity(t *testing.T) {
	c, ctx := connection(t)
	prefix := key(t)
	k := prefix + strings.Repeat("k", 1024-len(prefix))
	value := string(bytes.Repeat([]byte{0xff}, 4096))
	r, err := c.Put(ctx, k, value)
	if err != nil {
		t.Fatal(err)
	}
	raw := pb.NewKVClient(c.ActiveConnection())
	cases := []struct {
		name    string
		request *pb.PutRequest
		want    codes.Code
	}{
		{"key_limit", &pb.PutRequest{Key: []byte(k + "x"), Value: []byte("x")}, codes.ResourceExhausted},
		{"value_limit", &pb.PutRequest{Key: []byte(k), Value: make([]byte, 4097)}, codes.ResourceExhausted},
		{"empty_key", &pb.PutRequest{Value: []byte("x")}, codes.InvalidArgument},
		{"grpc_message_limit", &pb.PutRequest{Key: []byte(k), Value: make([]byte, (1<<20)+1)}, codes.ResourceExhausted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := raw.Put(ctx, tc.request, grpc.MaxCallSendMsgSize(2<<20))
			if status.Code(err) != tc.want {
				t.Fatalf("want %v got %v", tc.want, err)
			}
			after, err := c.Get(ctx, k)
			if err != nil || len(after.Kvs) != 1 || string(after.Kvs[0].Value) != value || after.Header.Revision != r.Header.Revision {
				t.Fatalf("failed write mutated state: %#v %v", after, err)
			}
		})
	}
}
func TestConcurrentWritesSerializeVersions(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	const writes = 64
	revisions := make(chan int64, writes)
	failures := make(chan error, writes)
	var group sync.WaitGroup
	for i := 0; i < writes; i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			r, err := c.Put(ctx, k, fmt.Sprint(i))
			if err != nil {
				failures <- err
				return
			}
			revisions <- r.Header.Revision
		}(i)
	}
	group.Wait()
	close(revisions)
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	ordered := make([]int64, 0, writes)
	for revision := range revisions {
		ordered = append(ordered, revision)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	for i := 1; i < len(ordered); i++ {
		if ordered[i] != ordered[i-1]+1 {
			t.Fatalf("non-contiguous revisions: %v", ordered)
		}
	}
	r, err := c.Get(ctx, k)
	if err != nil || len(r.Kvs) != 1 || r.Kvs[0].Version != writes || r.Kvs[0].ModRevision != ordered[writes-1] {
		t.Fatalf("lost write/version: %#v %v", r, err)
	}
}
func TestCapacityRejectsOnlyNewKeys(t *testing.T) {
	c, ctx := connection(t)
	prefix := key(t) + "/"
	existing, err := c.Get(ctx, "\x00", client.WithFromKey(), client.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	available := 128 - existing.Count
	if available < 1 {
		t.Fatal("capacity test requires at least one free slot")
	}
	for i := int64(0); i < available; i++ {
		if _, err = c.Put(ctx, fmt.Sprintf("%s%03d", prefix, i), "value"); err != nil {
			t.Fatal(err)
		}
	}
	before, err := c.Get(ctx, prefix, client.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	_, err = pb.NewKVClient(c.ActiveConnection()).Put(ctx, &pb.PutRequest{Key: []byte(prefix + "overflow"), Value: []byte("x")})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("capacity accepted new key: %v", err)
	}
	r, err := c.Get(ctx, prefix, client.WithPrefix())
	if err != nil || r.Header.Revision != before.Header.Revision || r.Count != available {
		t.Fatalf("capacity failure changed state: %#v %v", r, err)
	}
	if _, err = c.Put(ctx, prefix+"000", "update"); err != nil {
		t.Fatalf("updating existing key at capacity: %v", err)
	}
	if _, err = c.Delete(ctx, prefix+"000"); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, prefix+"overflow", "now fits"); err != nil {
		t.Fatal(err)
	}
}
func TestUnsupportedKVOptions(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	raw := pb.NewKVClient(c.ActiveConnection())
	for _, request := range []*pb.RangeRequest{
		{Key: []byte(k), SortOrder: pb.RangeRequest_ASCEND}, {Key: []byte(k), MinModRevision: 1}, {Key: []byte(k), MaxCreateRevision: 10},
	} {
		if _, err := raw.Range(ctx, request); status.Code(err) != codes.Unimplemented {
			t.Fatalf("unsupported range accepted: %v", err)
		}
	}
	for _, request := range []*pb.PutRequest{{Key: []byte(k), IgnoreValue: true}, {Key: []byte(k), IgnoreLease: true}} {
		if _, err := raw.Put(ctx, request); status.Code(err) != codes.Unimplemented {
			t.Fatalf("unsupported put accepted: %v", err)
		}
	}
	if _, err := raw.Compact(ctx, &pb.CompactionRequest{Revision: 1}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("compaction accepted: %v", err)
	}
}

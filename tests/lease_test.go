package tests

import (
	"math"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	client "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLeaseValidationAndInt64Precision(t *testing.T) {
	c, ctx := connection(t)
	raw := pb.NewLeaseClient(c.ActiveConnection())
	for _, ttl := range []int64{-1, 0, 3601, math.MaxInt64} {
		if _, err := raw.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: ttl}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("TTL %d returned %v", ttl, err)
		}
	}
	lease, err := raw.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 3600, ID: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Revoke(ctx, client.LeaseID(lease.ID)) })
	if lease.ID != math.MaxInt64 || lease.TTL != 3600 {
		t.Fatalf("lease precision: %#v", lease)
	}
	if _, err = raw.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 30, ID: lease.ID}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate lease: %v", err)
	}
	ttl, err := raw.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: lease.ID})
	if err != nil || ttl.ID != math.MaxInt64 || ttl.GrantedTTL != 3600 {
		t.Fatalf("TTL precision: %#v %v", ttl, err)
	}
}
func TestLeaseReassignmentAndDetach(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	first, err := c.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Revoke(ctx, first.ID); c.Revoke(ctx, second.ID) })
	if _, err = c.Put(ctx, k, "first", client.WithLease(first.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, k, "second", client.WithLease(second.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Revoke(ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	r, err := c.Get(ctx, k)
	if err != nil || r.Count != 1 || r.Kvs[0].Lease != int64(second.ID) {
		t.Fatalf("old lease removed reassigned key: %#v %v", r, err)
	}
	if _, err = c.Put(ctx, k, "detached"); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Revoke(ctx, second.ID); err != nil {
		t.Fatal(err)
	}
	r, err = c.Get(ctx, k)
	if err != nil || r.Count != 1 || r.Kvs[0].Lease != 0 {
		t.Fatalf("detached key removed: %#v %v", r, err)
	}
}
func TestKeepAliveMissingLeaseDoesNotCloseStream(t *testing.T) {
	c, ctx := connection(t)
	raw := pb.NewLeaseClient(c.ActiveConnection())
	lease, err := c.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Revoke(ctx, lease.ID); err != nil {
		t.Fatal(err)
	}
	stream, err := raw.LeaseKeepAlive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&pb.LeaseKeepAliveRequest{ID: int64(lease.ID)}); err != nil {
		t.Fatal(err)
	}
	reply, err := stream.Recv()
	if err != nil || reply.TTL != 0 {
		t.Fatalf("missing keepalive: %#v %v", reply, err)
	}
	next, err := c.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Revoke(ctx, next.ID) })
	if err = stream.Send(&pb.LeaseKeepAliveRequest{ID: int64(next.ID)}); err != nil {
		t.Fatal(err)
	}
	reply, err = stream.Recv()
	if err != nil || reply.ID != int64(next.ID) || reply.TTL != 30 {
		t.Fatalf("stream did not remain usable: %#v %v", reply, err)
	}
	stream.CloseSend()
}
func TestLeaseListAndEmptyLeaseRevocation(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	before, err := c.Get(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	l, err := c.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Revoke(ctx, l.ID) })
	listed, err := c.Leases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range listed.Leases {
		if item.ID == l.ID {
			found = true
		}
	}
	if !found {
		t.Fatal("granted lease not listed")
	}
	revoked, err := c.Revoke(ctx, l.ID)
	if err != nil || revoked.Header.Revision != before.Header.Revision {
		t.Fatalf("empty lease changed KV revision: %#v %v", revoked, err)
	}
	ttl, err := c.TimeToLive(ctx, l.ID)
	if err != nil || ttl.TTL != -1 {
		t.Fatalf("revoked TTL: %#v %v", ttl, err)
	}
}

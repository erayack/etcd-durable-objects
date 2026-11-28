package tests

import (
	"testing"
	"time"

	client "go.etcd.io/etcd/client/v3"
)

func TestLeaseAlarmReschedulesWithoutDelayingOtherLeases(t *testing.T) {
	c, ctx := connection(t)
	prefix := key(t)
	before := alarmRuns(t)
	short, err := c.Grant(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	long, err := c.Grant(ctx, 6)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Revoke(ctx, short.ID); c.Revoke(ctx, long.ID) })
	if _, err = c.Put(ctx, prefix+"/short", "short", client.WithLease(short.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, prefix+"/long", "long", client.WithLease(long.ID)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if _, err = c.KeepAliveOnce(ctx, short.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond)
	r, err := c.Get(ctx, prefix+"/short")
	if err != nil || r.Count != 1 {
		t.Fatalf("keepalive did not extend short lease: %#v %v", r, err)
	}
	time.Sleep(time.Second)
	r, err = c.Get(ctx, prefix+"/short")
	if err != nil || r.Count != 0 {
		t.Fatalf("short lease did not expire: %#v %v", r, err)
	}
	r, err = c.Get(ctx, prefix+"/long")
	if err != nil || r.Count != 1 {
		t.Fatalf("short expiry removed long lease: %#v %v", r, err)
	}
	time.Sleep(2 * time.Second)
	r, err = c.Get(ctx, prefix+"/long")
	if err != nil || r.Count != 0 {
		t.Fatalf("long lease alarm was lost: %#v %v", r, err)
	}
	if after := alarmRuns(t); after < before+2 {
		t.Fatalf("expected two independent alarm runs, before %d after %d", before, after)
	}
}

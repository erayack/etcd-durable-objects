package tests

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	client "go.etcd.io/etcd/client/v3"
)

func alarmRuns(t *testing.T) int64 {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:18787/rpc", bytes.NewBufferString(`{"op":"stats"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	c := http.Client{Timeout: 3 * time.Second}
	r, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	var out struct {
		AlarmRuns int64 `json:"alarm_runs"`
	}
	if err = json.NewDecoder(r.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != 200 {
		t.Fatalf("stats HTTP %d", r.StatusCode)
	}
	return out.AlarmRuns
}
func TestAlarmExpiresLeaseWithoutClientTraffic(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	before := alarmRuns(t)
	l, err := c.Grant(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, k, "idle", client.WithLease(l.ID)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3500 * time.Millisecond)
	if after := alarmRuns(t); after <= before {
		t.Fatalf("alarm handler was not executed: before %d after %d", before, after)
	}
	r, err := c.Get(ctx, k)
	if err != nil || r.Count != 0 {
		t.Fatalf("idle expiry failed: %#v %v", r, err)
	}
}
func TestBinaryKeyRoundTrip(t *testing.T) {
	c, ctx := connection(t)
	k := key(t) + string([]byte{0, 255, 128})
	value := string([]byte{0, 255, 128, 42})
	if _, err := c.Put(ctx, k, value); err != nil {
		t.Fatal(err)
	}
	r, err := c.Get(ctx, k)
	if err != nil || len(r.Kvs) != 1 || string(r.Kvs[0].Key) != k || string(r.Kvs[0].Value) != value {
		t.Fatalf("binary mismatch: %#v %v", r, err)
	}
}
func TestReplayDoesNotSplitOrDropAtomicDelete(t *testing.T) {
	c, ctx := connection(t)
	prefix := key(t) + "/"
	var first int64
	for i := 0; i < 90; i++ {
		k := prefix + string(rune('A'+i))
		r, err := c.Put(ctx, k, "v")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = r.Header.Revision
		}
	}
	for i := 0; i < 400; i++ {
		if _, err := c.Put(ctx, prefix+"A", "updated"); err != nil {
			t.Fatal(err)
		}
	}
	deleted, err := c.Delete(ctx, prefix, client.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if deleted.Deleted != 90 {
		t.Fatalf("deleted %d", deleted.Deleted)
	}
	ch := c.Watch(ctx, prefix, client.WithPrefix(), client.WithRev(first))
	count, deletes := 0, 0
	for count < 580 {
		select {
		case r := <-ch:
			if r.Err() != nil {
				t.Fatal(r.Err())
			}
			for _, e := range r.Events {
				count++
				if e.Type == mvccpb.DELETE {
					deletes++
					if e.Kv.ModRevision != deleted.Header.Revision {
						t.Fatalf("delete revisions differ: %d", e.Kv.ModRevision)
					}
				}
			}
		case <-ctx.Done():
			t.Fatalf("incomplete replay: %d events, %d deletes", count, deletes)
		}
	}
	if count != 580 || deletes != 90 {
		t.Fatalf("replay count %d, deletes %d", count, deletes)
	}
}

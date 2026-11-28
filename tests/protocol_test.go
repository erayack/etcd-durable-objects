package tests

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	client "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func clientConfiguration(t *testing.T) client.Config {
	t.Helper()
	endpoint := os.Getenv("DEMO_ENDPOINT")
	address := endpoint
	if parsed, err := url.Parse(endpoint); err == nil && parsed.Host != "" {
		address = parsed.Host
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil || (host != "localhost" && (net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback())) {
		t.Fatal("integration tests require a loopback endpoint")
	}
	config := client.Config{Endpoints: []string{endpoint}, DialTimeout: 3 * time.Second}
	if path := os.Getenv("ETCD_CA_FILE"); path != "" {
		pem, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			t.Fatal("invalid test CA")
		}
		config.TLS = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12, ServerName: os.Getenv("ETCD_SERVER_NAME")}
		certPath, keyPath := os.Getenv("ETCD_CLIENT_CERT"), os.Getenv("ETCD_CLIENT_KEY")
		if certPath != "" || keyPath != "" {
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				t.Fatal(err)
			}
			config.TLS.Certificates = []tls.Certificate{cert}
		}
	}
	return config
}
func connection(t *testing.T) (*client.Client, context.Context) {
	t.Helper()
	endpoint := os.Getenv("DEMO_ENDPOINT")
	if endpoint == "" {
		t.Skip("set DEMO_ENDPOINT to the isolated local adapter")
	}
	c, err := client.New(clientConfiguration(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	t.Cleanup(cancel)
	return c, ctx
}
func key(t *testing.T) string {
	prefix := fmt.Sprintf("/tests/%s/%d", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		c, err := client.New(clientConfiguration(t))
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err = c.Delete(ctx, prefix, client.WithPrefix()); err != nil {
			t.Error(err)
		}
	})
	return prefix
}
func event(t *testing.T, ch client.WatchChan) *client.Event {
	t.Helper()
	select {
	case r, ok := <-ch:
		if !ok {
			t.Fatal("watch closed")
		}
		if r.Err() != nil {
			t.Fatal(r.Err())
		}
		if len(r.Events) != 1 {
			t.Fatalf("wanted one event, got %#v", r)
		}
		return r.Events[0]
	case <-time.After(6 * time.Second):
		t.Fatal("watch event timed out")
	}
	return nil
}
func created(t *testing.T, ch client.WatchChan) {
	t.Helper()
	select {
	case r := <-ch:
		if !r.Created || r.Err() != nil {
			t.Fatalf("watch not created: %#v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch creation timed out")
	}
}
func TestPutGetVersions(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	a, err := c.Put(ctx, k, "one")
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Put(ctx, k, "two", client.WithPrevKV())
	if err != nil {
		t.Fatal(err)
	}
	if b.PrevKv == nil || string(b.PrevKv.Value) != "one" || b.Header.Revision != a.Header.Revision+1 {
		t.Fatalf("bad previous KV/revision: %#v", b)
	}
	r, err := c.Get(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Kvs) != 1 || string(r.Kvs[0].Value) != "two" || r.Kvs[0].Version != 2 || r.Kvs[0].CreateRevision != a.Header.Revision || r.Kvs[0].ModRevision != b.Header.Revision {
		t.Fatalf("bad current KV: %#v", r)
	}
}
func TestPrefixAndAtomicDeleteRevision(t *testing.T) {
	c, ctx := connection(t)
	p := key(t) + "/"
	for _, s := range []string{"b", "a", "c"} {
		if _, err := c.Put(ctx, p+s, s); err != nil {
			t.Fatal(err)
		}
	}
	r, err := c.Get(ctx, p, client.WithPrefix(), client.WithLimit(2))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Kvs) != 2 || string(r.Kvs[0].Key) != p+"a" || !r.More || r.Count != 3 {
		t.Fatalf("bad bounded prefix result: %#v", r)
	}
	d, err := c.Delete(ctx, p, client.WithPrefix(), client.WithPrevKV())
	if err != nil {
		t.Fatal(err)
	}
	if d.Deleted != 3 || len(d.PrevKvs) != 3 {
		t.Fatalf("bad delete: %#v", d)
	}
	r, err = c.Get(ctx, p, client.WithPrefix())
	if err != nil || r.Count != 0 {
		t.Fatalf("prefix not deleted: %#v %v", r, err)
	}
}
func TestLiveWatchAndRevisionResume(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	watchCtx, cancel := context.WithCancel(ctx)
	ch := c.Watch(watchCtx, k, client.WithCreatedNotify(), client.WithPrevKV())
	created(t, ch)
	a, err := c.Put(ctx, k, "one")
	if err != nil {
		t.Fatal(err)
	}
	e := event(t, ch)
	if e.Type != mvccpb.PUT || string(e.Kv.Value) != "one" || e.Kv.ModRevision != a.Header.Revision {
		t.Fatalf("bad PUT event: %#v", e)
	}
	cancel()
	b, err := c.Put(ctx, k, "two")
	if err != nil {
		t.Fatal(err)
	}
	resumed := c.Watch(ctx, k, client.WithRev(a.Header.Revision+1), client.WithPrevKV())
	e = event(t, resumed)
	if string(e.Kv.Value) != "two" || e.Kv.ModRevision != b.Header.Revision || e.PrevKv == nil || string(e.PrevKv.Value) != "one" {
		t.Fatalf("bad replay event: %#v", e)
	}
	if _, err = c.Delete(ctx, k); err != nil {
		t.Fatal(err)
	}
	e = event(t, resumed)
	if e.Type != mvccpb.DELETE || e.PrevKv == nil || string(e.PrevKv.Value) != "two" {
		t.Fatalf("bad DELETE event: %#v", e)
	}
}
func TestLeaseKeepaliveThenExpiration(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	lease, err := c.Grant(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, k, "temporary", client.WithLease(lease.ID)); err != nil {
		t.Fatal(err)
	}
	keepCtx, cancel := context.WithCancel(ctx)
	keep, err := c.KeepAlive(keepCtx, lease.ID)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-keep:
		if r == nil || r.TTL <= 0 {
			t.Fatal("no keepalive response")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("keepalive timed out")
	}
	time.Sleep(3 * time.Second)
	r, err := c.Get(ctx, k)
	if err != nil || r.Count != 1 {
		t.Fatalf("keepalive failed: %#v %v", r, err)
	}
	ch := c.Watch(ctx, k, client.WithCreatedNotify())
	created(t, ch)
	cancel()
	e := event(t, ch)
	if e.Type != mvccpb.DELETE {
		t.Fatalf("expiration not emitted as DELETE: %#v", e)
	}
	r, err = c.Get(ctx, k)
	if err != nil || r.Count != 0 {
		t.Fatalf("expired key still exists: %#v %v", r, err)
	}
	ttl, err := c.TimeToLive(ctx, lease.ID)
	if err != nil || ttl.TTL != -1 {
		t.Fatalf("expired TTL: %#v %v", ttl, err)
	}
}
func TestRevokeAndMissingLease(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	lease, err := c.Grant(ctx, 20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, k, "x", client.WithLease(lease.ID)); err != nil {
		t.Fatal(err)
	}
	ttl, err := c.TimeToLive(ctx, lease.ID, client.WithAttachedKeys())
	if err != nil || len(ttl.Keys) != 1 {
		t.Fatalf("attached keys: %#v %v", ttl, err)
	}
	if _, err = c.Revoke(ctx, lease.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, k, "bad", client.WithLease(lease.ID)); !errors.Is(err, rpctypes.ErrLeaseNotFound) && status.Code(err) != codes.NotFound {
		t.Fatalf("missing lease should fail explicitly, got %v", err)
	}
}
func TestUnsupportedFeaturesFailExplicitly(t *testing.T) {
	c, ctx := connection(t)
	k := key(t)
	_, err := c.Txn(ctx).If(client.Compare(client.Version(k), "=", 0)).Then(client.OpPut(k, "x")).Commit()
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("Txn must not silently pretend success: %v", err)
	}
	_, err = c.Get(ctx, k, client.WithRev(1))
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("historical reads must fail explicitly: %v", err)
	}
}

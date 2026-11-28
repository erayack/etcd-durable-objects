# DO-etcd

An etcd v3 API subset backed by Durable Object SQLite, exposed through a stateless Go gRPC adapter. Supports key/value operations, revision-based watches, leases, and bidirectional keepalive.

## Run locally

Requires Node.js 24+, Go 1.24+, and [etcdctl v3](https://github.com/etcd-io/etcd/releases/tag/v3.6.6).

Start the local DO runtime:

```sh
npm ci
mkdir -p .cache/wrangler-home .cache/wrangler-config
env -i PATH="$PATH" HOME="$PWD/.cache/wrangler-home" \
  XDG_CONFIG_HOME="$PWD/.cache/wrangler-config" WRANGLER_SEND_METRICS=false \
  ./node_modules/.bin/wrangler dev --local --ip 127.0.0.1 --port 18787 --inspector-port 19231
```

In another terminal:

```sh
go run ./cmd/adapter
```

Use an ordinary etcd client:

```sh
export ETCDCTL_ENDPOINTS=http://127.0.0.1:23790
etcdctl put /hello world
etcdctl get /hello
etcdctl watch /hello
```

Run the checks while both servers are running:

```sh
DEMO_ENDPOINT=127.0.0.1:23790 go test ./tests -count=1
npx tsc --noEmit
```

Stop both servers with Ctrl+C. Data remains in `.wrangler/state/`.

## Scope

Local transport only; Cloudflare's public TCP route is not configured. Raft, authentication, transactions, historical reads, compaction, and Kubernetes compatibility are not supported. Keep both endpoints private.

Limits: 128 live keys, 1 KiB keys, 4 KiB values, and lease TTLs of 1–3600 seconds.

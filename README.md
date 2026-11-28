# Durable Object–Backed etcd API

A subset of the etcd v3 API backed by Durable Object SQLite. A stateless Go adapter handles key/value operations, revision-based watches, leases, and bidirectional keepalive streams.

```text
etcdctl → Worker TCP → Durable Object TCP → Container → Durable Object SQLite

```

## Architecture & Cloudflare TCP Beta

This project relies on Cloudflare’s [November 19, 2026 inbound TCP and bidirectional gRPC beta](https://developers.cloudflare.com/changelog/post/2026-11-19-inbound-tcp/).

* **Transport:** Worker and Durable Object `connect()` handlers relay raw encrypted bytes to the Container via `getTcpPort(23790).connect()`.
* **Protocol & Storage:** The Go adapter terminates TLS, serves native etcd `Watch` and `LeaseKeepAlive` streams, and delegates all state persistence to Durable Object SQLite.

## Running Locally

No Cloudflare account or deployment is required.

**Prerequisites:** Node.js 24+, Go 1.24+, Docker, and [etcdctl v3](https://github.com/etcd-io/etcd/releases/tag/v3.6.6).

1. **Install dependencies and initialize environment variables:**
```sh
npm ci
cp .dev.vars.example .dev.vars

```


2. **Configure TLS credentials in `.dev.vars`:**
Add your PEM-encoded server credentials and a trusted client CA (keep these private).
* The server certificate must include SANs for `localhost` and `127.0.0.1`.
* The client certificate must be signed by the configured client CA.
* The `--cacert` flag used with `etcdctl` must trust the server certificate.


3. **Start the local Wrangler dev server:**
```sh
npx wrangler dev --config wrangler.tcp.toml --local --ip 127.0.0.1 \
  --port 18789 --inspector-port 19232 --persist-to .wrangler/tcp-state

```


4. **Test with `etcdctl` in a separate terminal:**
```sh
etcdctl --endpoints=https://127.0.0.1:23791 \
  --cacert=ca.pem --cert=client.pem --key=client.key put /hello world

```


You can also try `get /hello` or `watch /hello`.

Press `Ctrl+C` to stop Wrangler and its Containers; local SQLite state is preserved on disk.

## Testing

With Wrangler running locally, execute the full test suite:

```sh
DEMO_ENDPOINT=127.0.0.1:23791 STORE_RPC_URL=http://127.0.0.1:18789/rpc \
  ETCD_CA_FILE=ca.pem ETCD_CLIENT_CERT=client.pem ETCD_CLIENT_KEY=client.key \
  ETCD_SERVER_NAME=localhost go test ./... -count=1
npx tsc --noEmit
node --test tests/transport.test.ts

```

The test suite covers input validation, concurrency, watch replay, gRPC stream half-closes, lease alarms, TLS, and failure handling, alongside Go fuzz targets.

## Limits

* **Live keys:** 128 max
* **Key size:** 1 KiB max
* **Value size:** 4 KiB max
* **Lease TTL:** 1–3,600 seconds
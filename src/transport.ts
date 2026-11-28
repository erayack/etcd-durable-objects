import type { EtcdEnvironment } from "./index";

export const socketOptions: SocketOptions = {allowHalfOpen: true, secureTransport: "off"};

export async function relaySockets(client: Socket, upstream: Socket): Promise<void> {
  try {
    await upstream.opened;
    await Promise.all([
      client.readable.pipeTo(upstream.writable),
      upstream.readable.pipeTo(client.writable),
    ]);
  } finally {
    await Promise.allSettled([client.close(), upstream.close()]);
  }
}

export async function connectContainer(ctx: DurableObjectState, env: EtcdEnvironment, client: Socket): Promise<void> {
  const container = ctx.container;
  if (!container) throw new Error("Container binding is required");
  await ctx.blockConcurrencyWhile(async () => {
    await container.interceptOutboundHttp("store.internal", ctx.exports.StoreRpc({props: {objectId: ctx.id.toString()}}));
    if (container.running) return;
    if (!env.ETCD_TLS_CERT || !env.ETCD_TLS_KEY) throw new Error("TLS certificate and key are required");
    container.start({
      enableInternet: false,
      env: {
        ETCD_TLS_CERT: env.ETCD_TLS_CERT,
        ETCD_TLS_KEY: env.ETCD_TLS_KEY,
        ...(env.ETCD_TLS_CLIENT_CA ? {ETCD_TLS_CLIENT_CA: env.ETCD_TLS_CLIENT_CA} : {}),
      },
    });
  });
  let readySocket: Socket | undefined;
  for (let attempt = 0; attempt < 100; attempt++) {
    const upstream = container.getTcpPort(23790).connect("10.0.0.1:23790", socketOptions);
    try {
      await upstream.opened;
      const alreadyClosed = await Promise.race([
        upstream.closed.then(() => true, () => true),
        scheduler.wait(100).then(() => false),
      ]);
      if (!alreadyClosed) { readySocket = upstream; break; }
    } catch (error) {
      await Promise.allSettled([upstream.close()]);
      if (attempt === 99) throw error;
    }
    await Promise.allSettled([upstream.close()]);
    await scheduler.wait(100);
  }
  if (!readySocket) {
    await Promise.allSettled([client.close()]);
    throw new Error("Container gRPC port did not become ready");
  }
  await relaySockets(client, readySocket);
}

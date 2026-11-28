import test from "node:test";
import assert from "node:assert/strict";
import { scheduler } from "node:timers/promises";
import { connectContainer, relaySockets } from "../src/transport.ts";

function socketPair() {
  let input: ReadableStreamDefaultController<Uint8Array>;
  const output: Uint8Array[] = [];
  let closes = 0;
  const socket = {
    readable: new ReadableStream<Uint8Array>({start(controller) {input = controller;}}),
    writable: new WritableStream<Uint8Array>({write(chunk) {output.push(chunk);}}),
    opened: Promise.resolve({}),
    closed: new Promise<void>(() => {}),
    close: async () => {closes++;},
  };
  return {socket, output, input: () => input!, closes: () => closes};
}

test("relay preserves a response sent after the client finishes writing", async () => {
  const client = socketPair();
  const upstream = socketPair();
  const requests: Uint8Array[] = [];
  upstream.socket.writable = new WritableStream<Uint8Array>({
    write(chunk) {requests.push(chunk);},
    close() {
      upstream.input().enqueue(new TextEncoder().encode("response after EOF"));
      upstream.input().close();
    },
  });
  const completed = relaySockets(client.socket as unknown as Socket, upstream.socket as unknown as Socket);
  client.input().enqueue(new TextEncoder().encode("request"));
  client.input().close();
  await completed;
  assert.equal(new TextDecoder().decode(requests[0]), "request");
  assert.equal(new TextDecoder().decode(client.output[0]), "response after EOF");
  assert.equal(client.closes(), 1);
  assert.equal(upstream.closes(), 1);
});

test("relay waits for upstream backpressure", async () => {
  const client = socketPair();
  const upstream = socketPair();
  let release: () => void;
  let started: () => void;
  const blocked = new Promise<void>(resolve => {release = resolve;});
  const firstWrite = new Promise<void>(resolve => {started = resolve;});
  let writes = 0;
  upstream.socket.writable = new WritableStream<Uint8Array>({
    async write() {
      writes++;
      if (writes === 1) {started!();await blocked;}
    },
    close() {upstream.input().close();},
  });
  const completed = relaySockets(client.socket as unknown as Socket, upstream.socket as unknown as Socket);
  client.input().enqueue(new Uint8Array([1]));
  client.input().enqueue(new Uint8Array([2]));
  client.input().close();
  await firstWrite;
  assert.equal(writes, 1);
  release!();
  await completed;
  assert.equal(writes, 2);
});

test("running containers use the current storage handler after activation", async () => {
  Object.assign(globalThis, {scheduler});
  const client = socketPair();
  const upstream = socketPair();
  let storageHandler = async () => {throw new Error("stale storage handler");};
  upstream.socket.writable = new WritableStream<Uint8Array>({
    async close() {
      const payload = await storageHandler();
      upstream.input().enqueue(new TextEncoder().encode(payload));
      upstream.input().close();
    },
  });
  const ctx = {
    id: {toString: () => "owner"},
    exports: {StoreRpc: () => async () => "current storage handler"},
    blockConcurrencyWhile: async (callback: () => Promise<void>) => callback(),
    container: {
      running: true,
      interceptOutboundHttp: async (_host: string, handler: typeof storageHandler) => {storageHandler = handler;},
      start() {throw new Error("running container must not restart");},
      getTcpPort: () => ({connect: () => upstream.socket}),
    },
  };
  const completed = connectContainer(ctx as unknown as DurableObjectState, {} as never, client.socket as unknown as Socket);
  client.input().close();
  await completed;
  assert.equal(new TextDecoder().decode(client.output[0]), "current storage handler");
});

test("relay closes both sockets when opening the upstream fails", async () => {
  const client = socketPair();
  const upstream = socketPair();
  upstream.socket.opened = Promise.reject(new Error("upstream unavailable"));
  await assert.rejects(relaySockets(client.socket as unknown as Socket, upstream.socket as unknown as Socket), /upstream unavailable/);
  assert.equal(client.closes(), 1);
  assert.equal(upstream.closes(), 1);
});

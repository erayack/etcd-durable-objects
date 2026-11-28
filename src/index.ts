import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { connectContainer, relaySockets, socketOptions } from "./transport";

export type EtcdEnvironment = Env & {
  ETCD_TLS_CERT?: string;
  ETCD_TLS_KEY?: string;
  ETCD_TLS_CLIENT_CA?: string;
};

type KV = {key: string; value: string; create_revision: number; mod_revision: number; version: number; lease: string};
type Row = Record<string, any>;
class ProtocolError extends Error {
  constructor(public code: string, message: string) { super(message); }
}
const fail = (code: string, message: string): never => { throw new ProtocolError(code, message); };
function bytes(value: unknown, allowEmpty = false): ArrayBuffer {
  if (typeof value !== "string") fail("invalid_argument", "expected base64 bytes");
  let raw: string;
  try { raw = atob(value as string); } catch { return fail("invalid_argument", "invalid base64"); }
  if (!allowEmpty && raw!.length === 0) fail("invalid_argument", "etcdserver: key is not provided");
  return Uint8Array.from(raw!, c => c.charCodeAt(0)).buffer;
}
function base64(value: ArrayBuffer): string {
  return btoa(String.fromCharCode(...new Uint8Array(value)));
}
function leaseId(value: unknown, zero = false): string {
  if (zero && (value === undefined || value === "0" || value === "")) return "0";
  if (typeof value !== "string" || !/^[1-9][0-9]{0,18}$/.test(value) || BigInt(value) > 9223372036854775807n)
    fail("invalid_argument", "lease ID must be a positive signed int64 decimal string");
  return value as string;
}
function encoded(row: Row): KV {
  return {key: base64(row.key), value: base64(row.value), create_revision:row.create_revision,
    mod_revision:row.mod_revision, version:row.version, lease:row.lease};
}

export class EtcdStore extends DurableObject<EtcdEnvironment> {
  private sql: SqlStorage;
  constructor(ctx: DurableObjectState, env: EtcdEnvironment) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS meta (id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL);
      INSERT OR IGNORE INTO meta(id,revision) VALUES(1,1);
      CREATE TABLE IF NOT EXISTS diagnostics (id INTEGER PRIMARY KEY CHECK(id=1), alarm_runs INTEGER NOT NULL);
      INSERT OR IGNORE INTO diagnostics(id,alarm_runs) VALUES(1,0);
      CREATE TABLE IF NOT EXISTS kv (
        key BLOB PRIMARY KEY, value BLOB NOT NULL,
        create_revision INTEGER NOT NULL, mod_revision INTEGER NOT NULL,
        version INTEGER NOT NULL, lease TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS leases (id TEXT PRIMARY KEY, ttl INTEGER NOT NULL, expires INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS kv_lease ON kv(lease);
      CREATE TABLE IF NOT EXISTS events (
        revision INTEGER NOT NULL, seq INTEGER NOT NULL, key BLOB NOT NULL,
        payload TEXT NOT NULL, PRIMARY KEY(revision,seq));
    `);
  }
  private rows(query: string, ...args: any[]): Row[] {
    return this.sql.exec(query, ...args).toArray();
  }
  private revision(): number { return this.rows("SELECT revision FROM meta WHERE id=1")[0].revision; }
  private advance(): number {
    const revision = this.revision() + 1;
    if (!Number.isSafeInteger(revision)) fail("resource_exhausted", "revision exceeds JavaScript integer precision");
    this.sql.exec("UPDATE meta SET revision=? WHERE id=1", revision);
    return revision;
  }
  private select(key: ArrayBuffer, end: ArrayBuffer | null): Row[] {
    if (end === null) return this.rows("SELECT * FROM kv WHERE key=?", key);
    const unbounded = end.byteLength === 1 && new Uint8Array(end)[0] === 0;
    return unbounded ? this.rows("SELECT * FROM kv WHERE key>=? ORDER BY key", key)
      : this.rows("SELECT * FROM kv WHERE key>=? AND key<? ORDER BY key", key, end);
  }
  private record(revision: number, seq: number, event: {type: string; kv: KV; prev_kv?: KV}) {
    this.sql.exec("INSERT INTO events(revision,seq,key,payload) VALUES(?,?,?,?)",
      revision, seq, bytes(event.kv.key), JSON.stringify(event));
  }
  private remove(rows: Row[]): number {
    if (rows.length === 0) return 0;
    const revision = this.advance();
    rows.forEach((row, seq) => {
      this.sql.exec("DELETE FROM kv WHERE key=?", row.key);
      this.record(revision, seq, {type:"DELETE", kv:{key:base64(row.key),value:"",create_revision:0,
        mod_revision:revision,version:0,lease:"0"}, prev_kv:encoded(row)});
    });
    return revision;
  }
  private expire() {
    for (const row of this.rows("SELECT id FROM leases WHERE expires<=? ORDER BY expires,id", Date.now())) {
      this.remove(this.rows("SELECT * FROM kv WHERE lease=? ORDER BY key", row.id));
      this.sql.exec("DELETE FROM leases WHERE id=?", row.id);
    }
  }
  private async scheduleAlarm() {
    const next = this.rows("SELECT MIN(expires) AS next FROM leases")[0].next;
    if (next === null) await this.ctx.storage.deleteAlarm();
    else await this.ctx.storage.setAlarm(next);
  }
  async alarm() {
    await this.ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.transactionSync(() => {
        this.expire();
        this.sql.exec("UPDATE diagnostics SET alarm_runs=alarm_runs+1 WHERE id=1");
      });
      await this.scheduleAlarm();
    });
  }
  private operation(a: any): Row {
    this.expire();
    let result: Row = {};
    switch (a.op) {
      case "current": break;
      case "stats": result.alarm_runs=this.rows("SELECT alarm_runs FROM diagnostics WHERE id=1")[0].alarm_runs;break;
      case "put": {
        const key=bytes(a.key), value=bytes(a.value ?? "",true);
        if (key.byteLength > 1024 || value.byteLength > 4096) fail("resource_exhausted","maximum key/value sizes are 1 KiB / 4 KiB");
        const previous=this.select(key,null)[0];
        if (!previous && this.rows("SELECT COUNT(*) AS n FROM kv")[0].n >= 128) fail("resource_exhausted","maximum of 128 live keys exceeded");
        const lease=leaseId(a.lease,true);
        if (lease!=="0" && this.rows("SELECT id FROM leases WHERE id=?",lease).length===0)
          fail("not_found","etcdserver: requested lease not found");
        const revision=this.advance();
        this.sql.exec(`INSERT INTO kv(key,value,create_revision,mod_revision,version,lease) VALUES(?,?,?,?,?,?)
          ON CONFLICT(key) DO UPDATE SET value=excluded.value,mod_revision=excluded.mod_revision,
            version=excluded.version,lease=excluded.lease`,key,value,previous?.create_revision ?? revision,revision,(previous?.version ?? 0)+1,lease);
        const kv=encoded(this.select(key,null)[0]);
        this.record(revision,0,{type:"PUT",kv,...(previous ? {prev_kv:encoded(previous)} : {})});
        if (a.prev_kv && previous) result.prev_kv=encoded(previous);
        break;
      }
      case "range": {
        const key=bytes(a.key), end=a.range_end ? bytes(a.range_end) : null;
        const rows=this.select(key,end);
        const limit=a.limit ?? 0;
        if (!Number.isSafeInteger(limit) || limit<0) fail("invalid_argument","invalid limit");
        result.count=rows.length;
        result.more=!a.count_only && limit>0 && rows.length>limit;
        result.kvs=a.count_only ? [] : rows.slice(0,limit || rows.length).map(row => {
          const kv=encoded(row); if(a.keys_only) kv.value=""; return kv;
        });
        break;
      }
      case "delete": {
        const rows=this.select(bytes(a.key),a.range_end ? bytes(a.range_end) : null);
        this.remove(rows);
        result.deleted=rows.length;
        if(a.prev_kv) result.prev_kvs=rows.map(encoded);
        break;
      }
      case "events": {
        if (!Number.isSafeInteger(a.after_revision) || a.after_revision<0) fail("invalid_argument","invalid watch revision");
        const eventPage=this.rows("SELECT revision FROM events WHERE revision>? ORDER BY revision,seq LIMIT 128",a.after_revision);
        const completeRevisionBoundary=eventPage.length===128 ? eventPage[eventPage.length-1].revision : this.revision();
        const key=bytes(a.key), end=a.range_end ? bytes(a.range_end) : null;
        let query="SELECT payload FROM events WHERE revision>? AND revision<=? AND key";
        let args:any[]=[a.after_revision,completeRevisionBoundary,key];
        if(end===null) query+="=?";
        else if(end.byteLength===1 && new Uint8Array(end)[0]===0) query+=">=?";
        else { query+=">=? AND key<?";args.push(end); }
        query+=" ORDER BY revision,seq";
        return {revision:completeRevisionBoundary,events:this.rows(query,...args).map(row=>JSON.parse(row.payload))};
      }
      case "grant": {
        if (!Number.isSafeInteger(a.ttl) || a.ttl<1 || a.ttl>3600) fail("invalid_argument","lease TTL must be between 1 and 3600 seconds");
        let id=leaseId(a.id,true);
        if(id==="0") {
          do {
            const words=crypto.getRandomValues(new Uint32Array(2));
            id=((BigInt(words[0])<<32n | BigInt(words[1])) & 0x7fffffffffffffffn).toString();
          } while(id==="0" || this.rows("SELECT id FROM leases WHERE id=?",id).length);
        }
        if(this.rows("SELECT id FROM leases WHERE id=?",id).length) fail("already_exists","etcdserver: lease already exists");
        this.sql.exec("INSERT INTO leases(id,ttl,expires) VALUES(?,?,?)",id,a.ttl,Date.now()+a.ttl*1000);
        result={id,ttl:a.ttl};break;
      }
      case "keepalive": {
        const id=leaseId(a.id), row=this.rows("SELECT ttl FROM leases WHERE id=?",id)[0];
        if(row) this.sql.exec("UPDATE leases SET expires=? WHERE id=?",Date.now()+row.ttl*1000,id);
        result={id,ttl:row?.ttl ?? 0};break;
      }
      case "revoke": {
        const id=leaseId(a.id);
        if(this.rows("SELECT id FROM leases WHERE id=?",id).length===0) fail("not_found","etcdserver: requested lease not found");
        this.remove(this.rows("SELECT * FROM kv WHERE lease=? ORDER BY key",id));
        this.sql.exec("DELETE FROM leases WHERE id=?",id);break;
      }
      case "ttl": {
        const id=leaseId(a.id), row=this.rows("SELECT * FROM leases WHERE id=?",id)[0];
        result={id,ttl:row ? Math.max(0,Math.ceil((row.expires-Date.now())/1000)) : -1,granted_ttl:row?.ttl ?? 0};
        if(a.keys) result.keys=this.rows("SELECT key FROM kv WHERE lease=? ORDER BY key",id).map(row=>base64(row.key));
        break;
      }
      case "leases": result.leases=this.rows("SELECT id FROM leases ORDER BY id").map(row=>row.id);break;
      default: fail("unimplemented","operation is not supported");
    }
    return {revision:this.revision(),...result};
  }
  async connect(socket: Socket): Promise<void> {
    await connectContainer(this.ctx, this.env, socket);
  }
  async fetch(request: Request): Promise<Response> {
    if(request.method!=="POST") return Response.json({error:{code:"invalid_argument",message:"POST JSON only"}},{status:405,headers:{Allow:"POST"}});
    if (request.headers.has("Origin")) return Response.json({error:{code:"permission_denied",message:"browser-origin RPC is not allowed"}},{status:403});
    if (request.headers.get("Content-Type")?.split(";")[0].trim().toLowerCase() !== "application/json")
      return Response.json({error:{code:"invalid_argument",message:"application/json is required"}},{status:415});
    let body: any;
    const reader = request.body?.getReader();
    try {
      const chunks: Uint8Array[] = [];
      let totalBytes = 0;
      if (reader) {
        for (;;) {
          const {done, value} = await reader.read();
          if (done) break;
          totalBytes += value.byteLength;
          if (totalBytes > 16384) {
            await reader.cancel();
            return Response.json({error:{code:"resource_exhausted",message:"request too large"}},{status:413});
          }
          chunks.push(value);
        }
      }
      const payload = new Uint8Array(totalBytes);
      let offset = 0;
      for (const chunk of chunks) { payload.set(chunk, offset); offset += chunk.byteLength; }
      body = JSON.parse(new TextDecoder("utf-8", {fatal:true,ignoreBOM:false}).decode(payload));
    } catch { return Response.json({error:{code:"invalid_argument",message:"invalid JSON"}},{status:400}); }
    finally { reader?.releaseLock(); }
    return this.ctx.blockConcurrencyWhile(async () => {
      let response: Response;
      try {
        if(!body || typeof body!=="object" || Array.isArray(body)) fail("invalid_argument","expected operation object");
        const result=this.ctx.storage.transactionSync(()=>this.operation(body));
        response=Response.json(result);
      } catch(error) {
        if(!(error instanceof ProtocolError)) { console.error("storage operation failed",error);throw error; }
        response=Response.json({error:{code:error.code,message:error.message}},{status:400});
      }
      await this.scheduleAlarm();
      return response;
    });
  }
}
export class StoreRpc extends WorkerEntrypoint<EtcdEnvironment, {objectId: string}> {
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.protocol !== "http:" || url.hostname !== "store.internal" || url.pathname !== "/rpc" || request.method !== "POST")
      return new Response("Forbidden", {status:403});
    return this.env.STORE.get(this.env.STORE.idFromString(this.ctx.props.objectId)).fetch(request);
  }
}
export default {
  async connect(socket: Socket, env: EtcdEnvironment): Promise<void> {
    const upstream = env.STORE.getByName("local-demo").connect("etcd:23790", socketOptions);
    await relaySockets(socket, upstream);
  },
  async fetch(request: Request, env: {STORE: DurableObjectNamespace}): Promise<Response> {
    if(new URL(request.url).pathname!=="/rpc") return new Response("DO-etcd: use POST /rpc",{status:404});
    return env.STORE.getByName("local-demo").fetch(request);
  }
};

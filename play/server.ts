// Local play surface for agng2-worker. Drives the worker's real SyncEngine and
// LocalNormalizedStorage over localhost HTTP, with an in-memory Dropbox and
// repository standing in for the external services (mock mode, no keys).
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { sha256 } from "@agng/shared";

import { LocalNormalizedStorage } from "../src/normalized-storage.js";
import {
  CursorInvalidatedError,
  SyncEngine,
  type DropboxDelta,
  type SyncDropboxPort,
  type SyncPage,
  type SyncRepository,
} from "../src/sync-engine.js";

const PORT = Number(process.env.PLAY_PORT ?? 8781);
const TENANT = randomUUID();
const ROOT_ID = randomUUID();

interface FakeFile { fileId: string; revision: string; text: string; serverModified: string }
const files = new Map<string, FakeFile>();
const changes: DropboxDelta[] = [];
let invalidateNext = false;

function delta(path: string, f: FakeFile): DropboxDelta {
  return { tag: "file", fileId: f.fileId, revision: f.revision, path, contentHash: sha256(f.text),
    serverModified: f.serverModified, bytes: Buffer.byteLength(f.text) };
}

const PAGE = 2;
const dropbox: SyncDropboxPort = {
  async listInitial(): Promise<SyncPage> {
    const entries = [...files.entries()].map(([p, f]) => delta(p, f));
    return { entries, hasMore: false, cursor: `c:${changes.length}` };
  },
  async listContinue(cursor: string): Promise<SyncPage> {
    if (invalidateNext) { invalidateNext = false; throw new CursorInvalidatedError(); }
    const m = /^c:(\d+)$/u.exec(cursor);
    if (!m) throw new CursorInvalidatedError();
    const from = Number(m[1]);
    const entries = changes.slice(from, from + PAGE);
    const next = from + entries.length;
    return { entries, hasMore: next < changes.length, cursor: `c:${next}` };
  },
};

const cursors = new Map<string, string>();
const documents = new Map<string, { path: string; revision: string }>();
const repository: SyncRepository = {
  async getCursor(t, r) { return cursors.get(`${t}/${r}`) ?? null; },
  async applyPage(t, r, entries, cursor) {
    const ingestionRevisions: string[] = [];
    const deletedDocuments: string[] = [];
    for (const e of entries) {
      if (e.tag === "file") {
        const prev = documents.get(e.fileId);
        if (!prev || prev.revision !== e.revision) ingestionRevisions.push(`${e.fileId}@${e.revision}`);
        documents.set(e.fileId, { path: e.path, revision: e.revision });
      } else if (e.tag === "deleted") {
        for (const [id, d] of documents) if (d.path === e.path) { documents.delete(id); deletedDocuments.push(id); }
      }
    }
    cursors.set(`${t}/${r}`, cursor);
    return { ingestionRevisions, deletedDocuments };
  },
  async reconcileSnapshot(_t, _r, seen) {
    const keep = new Set(seen);
    const deletedDocuments: string[] = [];
    for (const id of [...documents.keys()]) if (!keep.has(id)) { documents.delete(id); deletedDocuments.push(id); }
    return { deletedDocuments };
  },
  async invalidateCursor(t, r) { cursors.delete(`${t}/${r}`); },
};

const engine = new SyncEngine(repository, dropbox);
const storageRoot = await mkdtemp(join(tmpdir(), "agng2-worker-play-"));
const storage = new LocalNormalizedStorage(storageRoot);
const syncs: unknown[] = [];

async function readBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  const raw = Buffer.concat(chunks).toString("utf8");
  return raw ? (JSON.parse(raw) as Record<string, unknown>) : {};
}

function send(res: ServerResponse, code: number, body: unknown, type = "application/json"): void {
  const data = type === "application/json" ? JSON.stringify(body) : String(body);
  res.writeHead(code, { "content-type": `${type}; charset=utf-8`, "cache-control": "no-store" });
  res.end(data);
}

const PAGE_HTML = `<!doctype html><html><head><title>agng2-worker play</title></head><body><main>
<h1>agng2-worker play surface</h1><p>Drives the worker's real SyncEngine and normalized storage locally.</p>
<form id="f"><input name="path" value="/corpus/note.md"><input name="text" value="hello"><button>Add file</button></form>
<button id="s">Sync</button><button id="v">State</button><pre id="o"></pre>
<script>
const o=document.getElementById('o');const j=async(p,b)=>{const r=await fetch(p,b?{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(b)}:{});o.textContent=JSON.stringify(await r.json(),null,1)};
document.getElementById('f').onsubmit=e=>{e.preventDefault();const d=new FormData(e.target);j('/api/files',{path:d.get('path'),text:d.get('text')})};
document.getElementById('s').onclick=()=>j('/api/sync',{});document.getElementById('v').onclick=()=>j('/api/state');
</script></main></body></html>`;

createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    if (req.method === "GET" && url.pathname === "/") return send(res, 200, PAGE_HTML, "text/html");
    if (req.method === "GET" && url.pathname === "/api/state") {
      return send(res, 200, { files: [...files.keys()].sort(), documents: documents.size,
        cursor: cursors.get(`${TENANT}/${ROOT_ID}`) ?? null, syncs: syncs.length, lastSync: syncs.at(-1) ?? null });
    }
    if (req.method !== "POST") return send(res, 404, { error: "not found" });
    const b = await readBody(req);
    if (url.pathname === "/api/files") {
      const path = String(b.path ?? ""); const text = String(b.text ?? "");
      if (!path.startsWith("/")) return send(res, 400, { error: "path must start with /" });
      const prev = files.get(path);
      const f = { fileId: prev?.fileId ?? `id:${randomUUID()}`, revision: randomUUID().slice(0, 12), text,
        serverModified: new Date().toISOString() };
      files.set(path, f); changes.push(delta(path, f));
      return send(res, 200, { ok: true, path, fileId: f.fileId, revision: f.revision, files: files.size });
    }
    if (url.pathname === "/api/files/delete") {
      const path = String(b.path ?? "");
      if (!files.delete(path)) return send(res, 404, { error: "no such file" });
      changes.push({ tag: "deleted", path });
      return send(res, 200, { ok: true, path, files: files.size });
    }
    if (url.pathname === "/api/cursor/invalidate") { invalidateNext = true; return send(res, 200, { ok: true }); }
    if (url.pathname === "/api/sync") {
      const out = await engine.synchronize({ tenantId: TENANT, corpusRootId: ROOT_ID, sourcePath: "/corpus",
        forceFull: Boolean(b.forceFull) });
      syncs.push(out);
      return send(res, 200, { ok: true, ...out, documents: documents.size });
    }
    if (url.pathname === "/api/normalize") {
      const path = String(b.path ?? ""); const f = files.get(path);
      if (!f) return send(res, 404, { error: "no such file" });
      const markdown = `# ${path}\n\n${f.text}\n`;
      const checksum = sha256(markdown); const documentVersionId = randomUUID();
      const storageLocator = await storage.write({ tenantId: TENANT, documentVersionId, checksum, markdown });
      const back = await storage.read({ tenantId: TENANT, documentVersionId, checksum, storageLocator });
      return send(res, 200, { ok: back === markdown, roundTrip: back === markdown, checksum });
    }
    return send(res, 404, { error: "not found" });
  } catch (error) {
    return send(res, 500, { error: error instanceof Error ? error.message : "error" });
  }
}).listen(PORT, "127.0.0.1", () => console.log(`agng2-worker play surface on http://127.0.0.1:${PORT}/`));

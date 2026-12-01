//from pathlib import Path
//import zipfile, textwrap

//out = Path("/mnt/data/friendcodeforum-node-fixed")
//out.mkdir(exist_ok=True)

server_js = r'''/**
 * FriendCodeForum Distributed Website Node 4.0
 * Static website snapshots + authenticated peer replication.
 *
 * Node.js 18+ | npm install express
 *
 * Each node is an independently deployed copy of this server.
 * Set PUBLIC_URL to this node's public HTTPS origin and set the same
 * strong NETWORK_SECRET on every trusted node.
 *
 * This mirrors authorized, publicly fetchable static website files.
 * It does not execute downloaded server code or replicate live databases,
 * logins, server-side functions, or private content.
 */
"use strict";

const express = require("express");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const app = express();
const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(__dirname, "data"));
const SITES_DIR = path.join(DATA_DIR, "sites");
const PEERS_FILE = path.join(DATA_DIR, "peers.json");
const NODE_ID_FILE = path.join(DATA_DIR, "node-id");
const NETWORK_SECRET = process.env.NETWORK_SECRET || "";
const PUBLIC_URL = normalizePublicUrl(process.env.PUBLIC_URL || "");
const REFRESH_MS = Math.max(60_000, Number(process.env.SITE_REFRESH_INTERVAL_MS || 30 * 60 * 1000));
const FETCH_TIMEOUT_MS = 12_000;
const PEER_TIMEOUT_MS = 20_000;
const MAX_FILES = 1200;
const MAX_FILE_BYTES = 5 * 1024 * 1024;
const MAX_SITE_BYTES = 50 * 1024 * 1024;
const SYNC_BATCH_BYTES = 1_500_000;
const MAX_PEERS = 100;

const SITES = [
  { id: "kyle-home", name: "Kyle Goertzen Website", source: "https://kylegoertzen242.github.io/", sourcePath: "/" },
  { id: "friendcodeforum", name: "FriendCodeForum", source: "https://www.friendcodeforum.com/", sourcePath: "/" },
  { id: "blockchain", name: "Kyle20000 Blockchain", source: "https://kylegoertzen242.github.io/blockchain/", sourcePath: "/blockchain/" },
  { id: "node-base", name: "Node Base", source: "https://node-base.base44.app/", sourcePath: "/" },
  { id: "friendcodeforum-node", name: "FriendCodeForum Node", source: "https://kylegoertzen242.github.io/friendcodeforum-node/", sourcePath: "/friendcodeforum-node/" },
  { id: "node-base-node", name: "Node Base Node", source: "https://kylegoertzen242.github.io/node-base-node/", sourcePath: "/node-base-node/" },
  { id: "page", name: "Kyle Goertzen Page", source: "https://kylegoertzen242.github.io/page/", sourcePath: "/page/" }
];

const SITE_ORIGINS = [...new Set(SITES.map(s => new URL(s.source).origin))];
const DASHBOARD_ORIGINS = (process.env.DASHBOARD_ORIGINS || "")
  .split(",").map(s => s.trim()).filter(Boolean);
const ALLOWED_ORIGINS = new Set([...SITE_ORIGINS, ...DASHBOARD_ORIGINS]);

fs.mkdirSync(SITES_DIR, { recursive: true });
if (!fs.existsSync(PEERS_FILE)) fs.writeFileSync(PEERS_FILE, "[]");
if (!fs.existsSync(NODE_ID_FILE)) fs.writeFileSync(NODE_ID_FILE, crypto.randomUUID());
const NODE_ID = fs.readFileSync(NODE_ID_FILE, "utf8").trim();
const startedAt = Date.now();
const captureLocks = new Map();
const forwardedSnapshots = new Set();
const peerHealth = new Map();

function normalizePublicUrl(value) {
  if (!value) return "";
  try {
    const u = new URL(value);
    if (u.protocol !== "https:" && !["localhost", "127.0.0.1"].includes(u.hostname)) return "";
    return u.origin;
  } catch { return ""; }
}
function jsonRead(file, fallback) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return fallback; }
}
function jsonWrite(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const temp = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(temp, JSON.stringify(value, null, 2));
  fs.renameSync(temp, file);
}
function getPeers() {
  const peers = jsonRead(PEERS_FILE, []);
  return Array.isArray(peers) ? peers.filter(p => p && typeof p.url === "string") : [];
}
function savePeers(peers) { jsonWrite(PEERS_FILE, peers.slice(0, MAX_PEERS)); }
function siteConfig(id) { return SITES.find(s => s.id === id) || null; }
function siteDir(id) {
  if (!siteConfig(id)) throw new Error("Unknown site");
  return path.join(SITES_DIR, id);
}
function activeSnapshot(id) {
  const active = jsonRead(path.join(siteDir(id), "active.json"), null);
  if (!active || typeof active.snapshotId !== "string") return null;
  const dir = path.join(siteDir(id), "snapshots", active.snapshotId);
  const manifest = jsonRead(path.join(dir, "manifest.json"), null);
  return manifest ? { active, dir, manifest } : null;
}
function sha256(buffer) { return crypto.createHash("sha256").update(buffer).digest("hex"); }
function safeRelativePath(input) {
  let value = String(input || "").replace(/\\/g, "/").replace(/^\/+/, "");
  if (!value) value = "index.html";
  const parts = value.split("/");
  if (parts.some(p => !p || p === "." || p === ".." || p.startsWith(".") || p.includes("\0"))) {
    throw new Error("Unsafe file path");
  }
  return parts.join("/");
}
function mimeFor(file) {
  const ext = path.extname(file).toLowerCase();
  return ({
    ".html": "text/html; charset=utf-8", ".htm": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8", ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8", ".json": "application/json; charset=utf-8",
    ".xml": "application/xml; charset=utf-8", ".txt": "text/plain; charset=utf-8",
    ".svg": "image/svg+xml", ".png": "image/png", ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp",
    ".ico": "image/x-icon", ".woff": "font/woff", ".woff2": "font/woff2",
    ".ttf": "font/ttf", ".otf": "font/otf", ".mp4": "video/mp4",
    ".webm": "video/webm", ".pdf": "application/pdf"
  })[ext] || "application/octet-stream";
}
function sourceRelative(site, url) {
  const base = new URL(site.source);
  if (url.origin !== base.origin || !url.pathname.startsWith(site.sourcePath)) return null;
  let rel;
  try { rel = decodeURIComponent(url.pathname.slice(site.sourcePath.length)).replace(/^\/+/, ""); }
  catch { return null; }
  if (!rel || url.pathname.endsWith("/")) rel += "index.html";
  try { return safeRelativePath(rel); } catch { return null; }
}
function localUrl(id, rel) {
  return `/sites/${encodeURIComponent(id)}/${rel.split("/").map(encodeURIComponent).join("/")}`;
}
function rewriteHtml(html, site, id, currentUrl) {
  return html.replace(/\b(href|src|poster|action|data-src)\s*=\s*(["'])(.*?)\2/gi, (all, attr, q, raw) => {
    if (!raw || /^(#|data:|javascript:|mailto:|tel:|blob:)/i.test(raw)) return all;
    try {
      const u = new URL(raw, currentUrl);
      const rel = sourceRelative(site, u);
      return rel ? `${attr}=${q}${localUrl(id, rel)}${u.search}${u.hash}${q}` : all;
    } catch { return all; }
  });
}
function rewriteCss(css, site, id, currentUrl) {
  return css.replace(/url\(\s*(["']?)(.*?)\1\s*\)/gi, (all, q, raw) => {
    if (!raw || /^(data:|javascript:|mailto:|tel:|blob:)/i.test(raw)) return all;
    try {
      const u = new URL(raw, currentUrl);
      const rel = sourceRelative(site, u);
      return rel ? `url("${localUrl(id, rel)}${u.search}${u.hash}")` : all;
    } catch { return all; }
  });
}
function extractRefs(buffer, mime) {
  const body = buffer.toString("utf8");
  const refs = [];
  if (/html/i.test(mime)) {
    const re = /\b(?:src|href|poster|data-src)\s*=\s*["']([^"'#]+)["']/gi;
    let m; while ((m = re.exec(body))) refs.push(m[1]);
  } else if (/css/i.test(mime)) {
    const re = /url\(\s*["']?([^"')]+)["']?\s*\)/gi;
    let m; while ((m = re.exec(body))) refs.push(m[1]);
    const imp = /@import\s+(?:url\()?["']([^"']+)["']/gi;
    while ((m = imp.exec(body))) refs.push(m[1]);
  }
  return refs;
}
async function fetchAllowed(site, initialUrl) {
  let current = new URL(initialUrl);
  for (let i = 0; i <= 4; i++) {
    if (!sourceRelative(site, current)) throw new Error("Redirect outside approved website path");
    const response = await fetch(current, {
      redirect: "manual",
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      headers: { "User-Agent": "FriendCodeForum-Replica/4.0" }
    });
    if ([301, 302, 303, 307, 308].includes(response.status)) {
      const loc = response.headers.get("location");
      if (!loc) throw new Error("Redirect without a location");
      current = new URL(loc, current);
      continue;
    }
    if (!response.ok) throw new Error(`Source returned HTTP ${response.status}`);
    const mime = response.headers.get("content-type") || "application/octet-stream";
    if (!/^(text\/|application\/(javascript|json|xml|wasm)|image\/|font\/|audio\/|video\/)/i.test(mime)) {
      throw new Error(`Unsupported content type: ${mime}`);
    }
    const declared = Number(response.headers.get("content-length") || 0);
    if (declared > MAX_FILE_BYTES) throw new Error("File exceeds size limit");
    const buffer = Buffer.from(await response.arrayBuffer());
    if (buffer.length > MAX_FILE_BYTES) throw new Error("File exceeds size limit");
    return { url: current, mime, buffer };
  }
  throw new Error("Too many redirects");
}

async function pushSnapshotToPeer(peer, siteId, manifest, snapshotDir) {
  if (!NETWORK_SECRET) throw new Error("NETWORK_SECRET is not configured");
  const fullManifest = { ...manifest, files: manifest.files };
  let batch = [], batchSize = 0;
  async function send(files) {
    if (!files.length) return;
    const response = await fetch(`${peer.url}/api/site-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Network-Secret": NETWORK_SECRET },
      body: JSON.stringify({ siteId, manifest: fullManifest, files, sourceUrl: PUBLIC_URL || null }),
      signal: AbortSignal.timeout(PEER_TIMEOUT_MS)
    });
    if (!response.ok) throw new Error(`${peer.url} returned HTTP ${response.status}: ${(await response.text()).slice(0, 200)}`);
  }
  for (const record of manifest.files) {
    const filePath = path.join(snapshotDir, record.path);
    const data = fs.readFileSync(filePath);
    const item = {
      path: record.path, mime: record.mime, sha256: record.sha256,
      contentBase64: data.toString("base64")
    };
    const size = Buffer.byteLength(item.contentBase64);
    if (batch.length && batchSize + size > SYNC_BATCH_BYTES) {
      await send(batch); batch = []; batchSize = 0;
    }
    batch.push(item); batchSize += size;
    if (size > SYNC_BATCH_BYTES) { await send(batch); batch = []; batchSize = 0; }
  }
  if (batch.length) await send(batch);
}
async function broadcastSnapshot(siteId, manifest, snapshotDir, excludedUrl = null) {
  const peers = getPeers().filter(p => p.url !== excludedUrl);
  const results = await Promise.allSettled(peers.map(p => pushSnapshotToPeer(p, siteId, manifest, snapshotDir)));
  results.forEach((r, i) => {
    if (r.status === "rejected") console.warn(`[peer:${peers[i].url}] replication failed: ${r.reason.message}`);
  });
}
async function pushAllActiveSnapshots(peer) {
  for (const site of SITES) {
    const current = activeSnapshot(site.id);
    if (!current) continue;
    try { await pushSnapshotToPeer(peer, site.id, current.manifest, current.dir); }
    catch (e) { console.warn(`[peer:${peer.url}] initial snapshot sync ${site.id} failed: ${e.message}`); }
  }
}
async function captureSite(id) {
  if (captureLocks.has(id)) return captureLocks.get(id);
  const job = (async () => {
    const site = siteConfig(id);
    if (!site) throw new Error("Unknown website");
    const snapshotId = crypto.randomUUID();
    const snapshotDir = path.join(siteDir(id), "snapshots", snapshotId);
    fs.mkdirSync(snapshotDir, { recursive: true });
    const queue = [new URL(site.source)];
    const visited = new Set(), records = [];
    let totalBytes = 0;
    while (queue.length && records.length < MAX_FILES) {
      const requested = queue.shift();
      const key = requested.href.split("#")[0];
      if (visited.has(key)) continue;
      visited.add(key);
      const relative = sourceRelative(site, requested);
      if (!relative) continue;
      try {
        const result = await fetchAllowed(site, requested);
        const mime = result.mime.split(";")[0].trim().toLowerCase();
        let buffer = result.buffer;
        if (mime === "text/html") buffer = Buffer.from(rewriteHtml(buffer.toString("utf8"), site, id, result.url));
        else if (mime === "text/css") buffer = Buffer.from(rewriteCss(buffer.toString("utf8"), site, id, result.url));
        totalBytes += buffer.length;
        if (totalBytes > MAX_SITE_BYTES) throw new Error("Website snapshot size limit reached");
        const destination = path.join(snapshotDir, relative);
        fs.mkdirSync(path.dirname(destination), { recursive: true });
        fs.writeFileSync(destination, buffer);
        records.push({ path: relative, mime, size: buffer.length, sha256: sha256(buffer) });
        for (const ref of extractRefs(result.buffer, result.mime)) {
          try {
            const next = new URL(ref, result.url); next.hash = "";
            if (sourceRelative(site, next) && !visited.has(next.href)) queue.push(next);
          } catch {}
        }
      } catch (e) { console.warn(`[capture:${id}] ${requested.href}: ${e.message}`); }
    }
    if (!records.some(r => r.path === "index.html")) {
      fs.rmSync(snapshotDir, { recursive: true, force: true });
      throw new Error("The website index could not be captured; previous replica retained");
    }
    const manifest = {
      siteId: id, siteName: site.name, source: site.source, snapshotId,
      nodeId: NODE_ID, createdAt: new Date().toISOString(),
      files: records, fileCount: records.length, totalBytes,
      crawlLimitReached: queue.length > 0
    };
    jsonWrite(path.join(snapshotDir, "manifest.json"), manifest);
    jsonWrite(path.join(siteDir(id), "active.json"), { snapshotId, updatedAt: manifest.createdAt });
    broadcastSnapshot(id, manifest, snapshotDir).catch(e => console.error("Snapshot broadcast:", e.message));
    return manifest;
  })();
  captureLocks.set(id, job);
  try { return await job; } finally { captureLocks.delete(id); }
}

function requireSecret(req, res, next) {
  if (!NETWORK_SECRET) return res.status(503).json({ error: "NETWORK_SECRET is not configured on this node" });
  const supplied = req.get("X-Network-Secret") || "";
  const a = Buffer.from(supplied), b = Buffer.from(NETWORK_SECRET);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
    return res.status(401).json({ error: "Invalid network secret" });
  }
  next();
}
function validatePeerUrl(value) {
  let u;
  try { u = new URL(value); } catch { throw new Error("Invalid peer URL"); }
  if (u.protocol !== "https:" || u.username || u.password || u.pathname !== "/" || u.search || u.hash) {
    throw new Error("Peer URL must be a clean HTTPS origin, such as https://node.example.com");
  }
  if (PUBLIC_URL && u.origin === PUBLIC_URL) throw new Error("A node cannot register itself as a peer");
  return u.origin;
}
function addPeer(name, url) {
  const peers = getPeers();
  const existing = peers.find(p => p.url === url);
  if (existing) return { peer: existing, added: false };
  if (peers.length >= MAX_PEERS) throw new Error("Peer limit reached");
  const peer = { id: crypto.randomUUID(), name: name.slice(0, 80), url, addedAt: new Date().toISOString() };
  peers.push(peer); savePeers(peers);
  return { peer, added: true };
}
async function checkPeer(peer) {
  const started = Date.now();
  try {
    const response = await fetch(`${peer.url}/api/health`, { signal: AbortSignal.timeout(8000) });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    peerHealth.set(peer.url, { online: true, latencyMs: Date.now() - started, nodeId: data.nodeId || null, checkedAt: new Date().toISOString() });
  } catch (e) {
    peerHealth.set(peer.url, { online: false, error: e.message, checkedAt: new Date().toISOString() });
  }
}

app.disable("x-powered-by");
app.set("trust proxy", 1);
app.use(express.json({ limit: "8mb" }));
app.use((req, res, next) => {
  const origin = req.headers.origin;
  if (origin && (ALLOWED_ORIGINS.has(origin) || (process.env.ALLOW_ANY_DASHBOARD_ORIGIN === "true"))) {
    res.setHeader("Access-Control-Allow-Origin", origin);
    res.setHeader("Vary", "Origin");
  }
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, X-Network-Secret");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

app.get("/", (req, res) => {
  const dashboard = path.join(__dirname, "index.html");
  if (fs.existsSync(dashboard)) return res.sendFile(dashboard);
  res.json({ service: "FriendCodeForum Distributed Website Node", dashboard: "Deploy index.html with this server or use the GitHub Pages dashboard." });
});
app.get("/api/health", (req, res) => res.json({
  status: "online", service: "FriendCodeForum Distributed Website Node",
  nodeId: NODE_ID, version: "4.0.0", timestamp: new Date().toISOString()
}));
app.get("/api/status", (req, res) => {
  const sites = SITES.map(site => {
    const current = activeSnapshot(site.id);
    return {
      id: site.id, name: site.name, source: site.source,
      hosted: Boolean(current), files: current?.manifest.fileCount || 0,
      snapshotId: current?.manifest.snapshotId || null,
      lastSnapshot: current?.manifest.createdAt || null,
      localUrl: `/sites/${site.id}/`
    };
  });
  res.json({
    name: "FriendCodeForum Distributed Website Node", id: NODE_ID, url: PUBLIC_URL || null,
    status: "online", version: "4.0.0", uptime: Math.floor((Date.now() - startedAt) / 1000),
    peers: getPeers().length, onlinePeers: [...peerHealth.values()].filter(p => p.online).length,
    sites, networkAuthenticated: Boolean(NETWORK_SECRET), websiteReplication: true,
    timestamp: new Date().toISOString()
  });
});
app.get("/api/sites", (req, res) => res.json({
  nodeId: NODE_ID, sites: SITES.map(site => {
    const current = activeSnapshot(site.id);
    return {
      id: site.id, name: site.name, source: site.source, hosted: Boolean(current),
      files: current?.manifest.fileCount || 0, totalBytes: current?.manifest.totalBytes || 0,
      snapshotId: current?.manifest.snapshotId || null, lastSnapshot: current?.manifest.createdAt || null,
      localUrl: `/sites/${site.id}/`
    };
  })
}));
app.get("/api/sites/:id/status", (req, res) => {
  const site = siteConfig(req.params.id);
  if (!site) return res.status(404).json({ error: "Unknown website" });
  const current = activeSnapshot(site.id);
  res.json({
    id: site.id, name: site.name, source: site.source,
    hosted: Boolean(current), manifest: current?.manifest || null,
    localUrl: `/sites/${site.id}/`
  });
});
app.post("/api/sites/:id/replicate", requireSecret, async (req, res) => {
  try {
    const manifest = await captureSite(req.params.id);
    res.status(201).json({ success: true, nodeId: NODE_ID, site: req.params.id, manifest });
  } catch (e) { res.status(502).json({ error: e.message }); }
});
app.get("/api/replication/status", (req, res) => res.json({
  nodeId: NODE_ID, refreshIntervalMs: REFRESH_MS,
  sites: SITES.map(site => {
    const current = activeSnapshot(site.id);
    return {
      id: site.id, source: site.source, hasReplica: Boolean(current),
      snapshotId: current?.manifest.snapshotId || null,
      lastSnapshot: current?.manifest.createdAt || null,
      files: current?.manifest.fileCount || 0, localUrl: `/sites/${site.id}/`
    };
  })
}));

app.get("/api/peers", (req, res) => res.json({
  nodeId: NODE_ID,
  peers: getPeers().map(p => ({ ...p, health: peerHealth.get(p.url) || { online: null, checkedAt: null } }))
}));
app.post("/api/peers", requireSecret, async (req, res) => {
  try {
    const name = typeof req.body?.name === "string" ? req.body.name.trim() : "";
    if (!name || name.length > 80) return res.status(400).json({ error: "A peer name (1–80 characters) is required" });
    const url = validatePeerUrl(req.body?.url || "");
    const result = addPeer(name, url);
    if (result.added) {
      // Establish the reverse connection and exchange existing snapshots.
      fetch(`${url}/api/peer-handshake`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Network-Secret": NETWORK_SECRET },
        body: JSON.stringify({ name: process.env.NODE_NAME || "FriendCodeForum Node", url: PUBLIC_URL }),
        signal: AbortSignal.timeout(PEER_TIMEOUT_MS)
      }).then(async r => {
        if (!r.ok) throw new Error(`Handshake HTTP ${r.status}`);
        await pushAllActiveSnapshots(result.peer);
      }).catch(e => console.warn(`[peer:${url}] handshake/snapshot exchange: ${e.message}`));
    }
    res.status(result.added ? 201 : 200).json({ success: true, added: result.added, peer: result.peer, message: result.added ? "Peer saved; connection and snapshot exchange started." : "Peer already registered." });
  } catch (e) { res.status(400).json({ error: e.message }); }
});
app.post("/api/peer-handshake", requireSecret, async (req, res) => {
  try {
    const name = typeof req.body?.name === "string" && req.body.name.trim() ? req.body.name.trim().slice(0, 80) : "FriendCodeForum peer";
    const url = validatePeerUrl(req.body?.url || "");
    const result = addPeer(name, url);
    res.json({ success: true, nodeId: NODE_ID, added: result.added });
    if (result.added) {
      const peer = result.peer;
      pushAllActiveSnapshots(peer).catch(e => console.warn("Peer initial sync:", e.message));
    }
  } catch (e) { res.status(400).json({ error: e.message }); }
});
app.delete("/api/peers/:id", requireSecret, (req, res) => {
  const peers = getPeers();
  const updated = peers.filter(p => p.id !== req.params.id);
  if (updated.length === peers.length) return res.status(404).json({ error: "Peer not found" });
  savePeers(updated);
  res.json({ success: true });
});
app.post("/api/peers/check", requireSecret, async (req, res) => {
  const peers = getPeers();
  await Promise.all(peers.map(checkPeer));
  res.json({ success: true, peers: peers.map(p => ({ ...p, health: peerHealth.get(p.url) })) });
});

// Trusted peers send snapshot batches here. A replica only becomes active after
// every file listed in the complete manifest has arrived and passed SHA-256.
app.post("/api/site-sync", requireSecret, async (req, res) => {
  try {
    const { siteId, manifest, files, sourceUrl = null } = req.body || {};
    const site = siteConfig(siteId);
    if (!site || !manifest || manifest.siteId !== siteId || manifest.source !== site.source ||
        typeof manifest.snapshotId !== "string" || !/^[a-zA-Z0-9-]{1,100}$/.test(manifest.snapshotId) ||
        !Array.isArray(manifest.files) || manifest.files.length < 1 || manifest.files.length > MAX_FILES ||
        !Array.isArray(files) || files.length > 100) {
      return res.status(400).json({ error: "Invalid snapshot synchronization manifest" });
    }
    const declared = new Map();
    let expectedBytes = 0;
    for (const f of manifest.files) {
      const rel = safeRelativePath(f.path);
      if (typeof f.sha256 !== "string" || !/^[a-f0-9]{64}$/i.test(f.sha256) ||
          !Number.isInteger(f.size) || f.size < 0 || f.size > MAX_FILE_BYTES) {
        return res.status(400).json({ error: "Invalid file metadata in manifest" });
      }
      expectedBytes += f.size;
      declared.set(rel, f);
    }
    if (expectedBytes > MAX_SITE_BYTES) return res.status(413).json({ error: "Snapshot exceeds site size limit" });
    const snapshotDir = path.join(siteDir(siteId), "snapshots", manifest.snapshotId);
    fs.mkdirSync(snapshotDir, { recursive: true });
    let received = 0;
    for (const file of files) {
      const rel = safeRelativePath(file?.path);
      const expected = declared.get(rel);
      if (!expected || typeof file.contentBase64 !== "string" ||
          file.contentBase64.length > Math.ceil(MAX_FILE_BYTES * 1.4)) {
        return res.status(400).json({ error: `Unexpected or invalid file: ${rel}` });
      }
      const buffer = Buffer.from(file.contentBase64, "base64");
      if (buffer.length !== expected.size || sha256(buffer) !== expected.sha256) {
        return res.status(400).json({ error: `File integrity check failed: ${rel}` });
      }
      const destination = path.join(snapshotDir, rel);
      fs.mkdirSync(path.dirname(destination), { recursive: true });
      fs.writeFileSync(destination, buffer);
      received++;
    }
    const complete = [...declared.entries()].every(([rel, meta]) => {
      const file = path.join(snapshotDir, rel);
      try {
        if (!fs.existsSync(file) || !fs.statSync(file).isFile()) return false;
        const data = fs.readFileSync(file);
        return data.length === meta.size && sha256(data) === meta.sha256;
      } catch { return false; }
    });
    if (complete) {
      const stored = {
        siteId, siteName: site.name, source: site.source,
        snapshotId: manifest.snapshotId, nodeId: manifest.nodeId || "peer",
        createdAt: manifest.createdAt || new Date().toISOString(),
        files: manifest.files, fileCount: manifest.files.length,
        totalBytes: expectedBytes, receivedAt: new Date().toISOString()
      };
      jsonWrite(path.join(snapshotDir, "manifest.json"), stored);
      const old = activeSnapshot(siteId);
      // Prefer the incoming snapshot only when it is newer than the current one.
      const incomingTime = Date.parse(stored.createdAt) || 0;
      const currentTime = old ? (Date.parse(old.manifest.createdAt) || 0) : -1;
      if (!old || incomingTime >= currentTime) {
        jsonWrite(path.join(siteDir(siteId), "active.json"), { snapshotId: stored.snapshotId, updatedAt: new Date().toISOString() });
      }
      if (!forwardedSnapshots.has(`${siteId}:${stored.snapshotId}`)) {
        forwardedSnapshots.add(`${siteId}:${stored.snapshotId}`);
        broadcastSnapshot(siteId, stored, snapshotDir, normalizePublicUrl(sourceUrl || "")).catch(e => console.warn("Forward replication:", e.message));
      }
    }
    res.json({ success: true, nodeId: NODE_ID, received, complete, snapshotId: manifest.snapshotId });
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Express 4 and 5 compatible route. Only files inside the selected snapshot
// directory can be served; no downloaded server-side code is executed.
app.get(/^\/sites\/([^/]+)\/?(.*)$/, (req, res) => {
  let id, relative;
  try {
    id = decodeURIComponent(req.params[0]);
    relative = safeRelativePath(decodeURIComponent(req.params[1] || "index.html"));
  } catch { return res.status(400).send("Invalid replica path"); }
  if (!siteConfig(id)) return res.status(404).send("Unknown replicated website");
  const current = activeSnapshot(id);
  if (!current) return res.status(503).send("No complete local snapshot is available yet.");
  const root = path.resolve(current.dir);
  let target = path.resolve(root, relative);
  if (!target.startsWith(root + path.sep)) return res.status(400).send("Invalid file path");
  if (!fs.existsSync(target) || !fs.statSync(target).isFile()) {
    const fallback = path.join(root, "index.html");
    if (!fs.existsSync(fallback)) return res.status(404).send("File not present in local snapshot.");
    target = fallback;
  }
  res.setHeader("X-Replica-Node", NODE_ID);
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Content-Type", mimeFor(target));
  res.setHeader("Cache-Control", "public, max-age=60");
  fs.createReadStream(target).pipe(res);
});

async function refreshAllSites() {
  for (const site of SITES) {
    try {
      console.log(`[replication] Refreshing ${site.id}`);
      await captureSite(site.id);
    } catch (e) {
      console.warn(`[replication] ${site.id}: ${e.message}; keeping previous snapshot`);
    }
  }
}
async function maintainPeers() {
  const peers = getPeers();
  await Promise.all(peers.map(checkPeer));
  // Retry missed snapshot delivery when peers return online.
  for (const peer of peers) {
    if (!peerHealth.get(peer.url)?.online) continue;
    await pushAllActiveSnapshots(peer);
  }
}

app.use((err, req, res, next) => {
  console.error("Request error:", err.stack || err.message);
  if (res.headersSent) return next(err);
  res.status(500).json({ error: "Internal server error" });
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("FriendCodeForum Distributed Website Node 4.0");
  console.log("Node ID:", NODE_ID);
  console.log("Port:", PORT);
  console.log("Public URL:", PUBLIC_URL || "NOT CONFIGURED - peer handshakes require PUBLIC_URL");
  console.log("Network authentication:", NETWORK_SECRET ? "enabled" : "NOT CONFIGURED");
  console.log("Website origins:", SITES.length);
  console.log("Forum posts system: removed");
  setTimeout(() => {
    refreshAllSites().catch(e => console.error("Initial replication:", e.message));
    maintainPeers().catch(e => console.error("Peer maintenance:", e.message));
    setInterval(() => refreshAllSites().catch(console.error), REFRESH_MS).unref();
    setInterval(() => maintainPeers().catch(console.error), 60_000).unref();
  }, 2500);
});

//(out/"server.js").write_text(server_js)
//(out/"index.html").write_text(index_html)
//(out/"package.json").write_text(package_json)
//(out/"README.md").write_text(readme)
///zip_path = Path("/mnt/data/friendcodeforum-node-4.0-fixed.zip")
//with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
//    for f in out.iterdir():
//        z.write(f, arcname=f.name)
//print("Created updated project files:")
//for f in out.iterdir():
//    print(f"{f.name}: {f.stat().st_size:,} bytes")
//print(f"ZIP: {zip_path} ({zip_path.stat().st_size:,} bytes)")

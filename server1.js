//from pathlib import Path

code = r'''/**
 * FriendCodeForum Node 3.0
 * Distributed website snapshots + peer replication + post synchronization.
 *
 * Requirements: Node.js 18+ and Express 4/5.
 * Install: npm install express
 *
 * IMPORTANT:
 * - This mirrors authorized, publicly fetchable website files.
 * - It does not execute downloaded server code.
 * - Dynamic application databases/authentication require an explicit export
 *   integration. Use /api/site-backups/:id for authenticated JSON backups.
 * - Each hosting node must run this server independently with the same
 *   NETWORK_SECRET. Website origins are NOT automatically peer nodes.
 */

"use strict";

const express = require("express");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const app = express();
const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = path.resolve(
  process.env.DATA_DIR || path.join(__dirname, "data")
);

const PEERS_FILE = path.join(DATA_DIR, "peers.json");
const POSTS_FILE = path.join(DATA_DIR, "posts.json");
const NODE_ID_FILE = path.join(DATA_DIR, "node-id");
const SITES_DIR = path.join(DATA_DIR, "sites");

const NETWORK_SECRET = process.env.NETWORK_SECRET || "";
const PUBLIC_URL = (process.env.PUBLIC_URL || "").replace(/\/+$/, "");

const MAX_POSTS = 10000;
const MAX_PEERS = 100;
const MAX_SYNC_HOPS = 3;
const MAX_SITE_FILES = 1200;
const MAX_SITE_BYTES = 50 * 1024 * 1024;
const MAX_FILE_BYTES = 5 * 1024 * 1024;
const SITE_SYNC_CHUNK_BYTES = 3 * 1024 * 1024;
const SITE_REFRESH_INTERVAL_MS = Number(
  process.env.SITE_REFRESH_INTERVAL_MS || 30 * 60 * 1000
);
const SITE_FETCH_TIMEOUT_MS = 12000;

// The seven requested website locations. GitHub Pages projects share an
// origin, so sourcePath distinguishes each project website.
const SITES = [
  {
    id: "kyle-home",
    name: "Kyle Goertzen Website",
    source: "https://kylegoertzen242.github.io/",
    sourcePath: "/"
  },
  {
    id: "friendcodeforum",
    name: "FriendCodeForum",
    source: "https://www.friendcodeforum.com/",
    sourcePath: "/"
  },
  {
    id: "blockchain",
    name: "Kyle20000 Blockchain",
    source: "https://kylegoertzen242.github.io/blockchain/",
    sourcePath: "/blockchain/"
  },
  {
    id: "node-base",
    name: "Node Base",
    source: "https://node-base.base44.app/",
    sourcePath: "/"
  },
  {
    id: "friendcodeforum-node",
    name: "FriendCodeForum Node",
    source: "https://kylegoertzen242.github.io/friendcodeforum-node/",
    sourcePath: "/friendcodeforum-node/"
  },
  {
    id: "node-base-node",
    name: "Node Base Node",
    source: "https://kylegoertzen242.github.io/node-base-node/",
    sourcePath: "/node-base-node/"
  },
  {
    id: "page",
    name: "Kyle Goertzen Page",
    source: "https://kylegoertzen242.github.io/page/",
    sourcePath: "/page/"
  }
];

const ALLOWED_ORIGINS = [...new Set(SITES.map(site => new URL(site.source).origin))];

fs.mkdirSync(DATA_DIR, { recursive: true });
fs.mkdirSync(SITES_DIR, { recursive: true });

function initializeFile(file, initialValue) {
  if (!fs.existsSync(file)) {
    fs.writeFileSync(file, JSON.stringify(initialValue, null, 2));
  }
}

initializeFile(PEERS_FILE, []);
initializeFile(POSTS_FILE, []);

if (!fs.existsSync(NODE_ID_FILE)) {
  fs.writeFileSync(NODE_ID_FILE, crypto.randomUUID());
}

const NODE_ID = fs.readFileSync(NODE_ID_FILE, "utf8").trim();
const startedAt = Date.now();

app.set("trust proxy", 1);
app.use(express.json({ limit: "8mb" }));

// ---------------------------------------------------------------------------
// CORS
// ---------------------------------------------------------------------------

app.use((req, res, next) => {
  const origin = req.headers.origin;
  if (origin && ALLOWED_ORIGINS.includes(origin)) {
    res.setHeader("Access-Control-Allow-Origin", origin);
    res.setHeader("Vary", "Origin");
  }

  res.setHeader(
    "Access-Control-Allow-Methods",
    "GET, POST, DELETE, OPTIONS"
  );
  res.setHeader(
    "Access-Control-Allow-Headers",
    "Content-Type, X-Network-Secret"
  );

  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

// ---------------------------------------------------------------------------
// Rate limiting
// ---------------------------------------------------------------------------

const requestCounts = new Map();

function rateLimit(req, res, next) {
  const key = req.ip || "unknown";
  const now = Date.now();
  let entry = requestCounts.get(key);

  if (!entry || now - entry.time > 60000) {
    entry = { time: now, count: 0 };
    requestCounts.set(key, entry);
  }

  entry.count += 1;
  if (entry.count > 30) {
    return res.status(429).json({ error: "Too many requests. Try again later." });
  }
  next();
}

setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of requestCounts) {
    if (now - entry.time > 120000) requestCounts.delete(ip);
  }
}, 60000).unref();

// ---------------------------------------------------------------------------
// Network authentication
// ---------------------------------------------------------------------------

function requireNetworkSecret(req, res, next) {
  if (!NETWORK_SECRET) {
    return res.status(503).json({
      error: "Network authentication is not configured on this node"
    });
  }

  const supplied = req.get("X-Network-Secret") || "";
  const a = Buffer.from(supplied);
  const b = Buffer.from(NETWORK_SECRET);

  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
    return res.status(401).json({ error: "Invalid network credentials" });
  }

  next();
}

// ---------------------------------------------------------------------------
// JSON and filesystem helpers
// ---------------------------------------------------------------------------

function readJSON(file, fallback) {
  try {
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {
    return fallback;
  }
}

function writeJSON(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const temp = file + ".tmp";
  fs.writeFileSync(temp, JSON.stringify(value, null, 2));
  fs.renameSync(temp, file);
}

function getPeers() {
  const value = readJSON(PEERS_FILE, []);
  return Array.isArray(value) ? value : [];
}

function getPosts() {
  const value = readJSON(POSTS_FILE, []);
  return Array.isArray(value) ? value : [];
}

function savePeers(peers) {
  writeJSON(PEERS_FILE, peers.slice(0, MAX_PEERS));
}

function savePosts(posts) {
  writeJSON(POSTS_FILE, posts.slice(-MAX_POSTS));
}

function siteConfig(siteId) {
  return SITES.find(site => site.id === siteId) || null;
}

function siteDirectory(siteId) {
  if (!siteConfig(siteId)) throw new Error("Unknown site");
  return path.join(SITES_DIR, siteId);
}

function safeRelativePath(input) {
  let value = String(input || "").replace(/\\/g, "/");
  value = value.replace(/^\/+/, "");
  if (!value) value = "index.html";

  const parts = value.split("/");
  if (
    parts.some(part =>
      !part || part === "." || part === ".." ||
      part.includes("\0") || part.startsWith(".")
    )
  ) {
    throw new Error("Unsafe file path");
  }

  return parts.join("/");
}

function sha256(buffer) {
  return crypto.createHash("sha256").update(buffer).digest("hex");
}

function readManifest(siteId) {
  return readJSON(
    path.join(siteDirectory(siteId), "manifest.json"),
    null
  );
}

function writeManifest(siteId, manifest) {
  writeJSON(path.join(siteDirectory(siteId), "manifest.json"), manifest);
}

function fileMime(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  const types = {
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".xml": "application/xml; charset=utf-8",
    ".txt": "text/plain; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".ico": "image/x-icon",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
    ".ttf": "font/ttf",
    ".otf": "font/otf",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
    ".pdf": "application/pdf"
  };
  return types[ext] || "application/octet-stream";
}

function isAllowedContentType(contentType) {
  return /^(text\/|application\/(javascript|json|xml|wasm)|image\/|font\/|audio\/|video\/)/i
    .test(contentType || "");
}

function sourcePathFor(site, url) {
  const base = new URL(site.source);
  if (url.origin !== base.origin) return null;

  const prefix = site.sourcePath;
  if (!url.pathname.startsWith(prefix)) return null;

  let relative = url.pathname.slice(prefix.length);
  relative = decodeURIComponent(relative).replace(/^\/+/, "");
  if (!relative || url.pathname.endsWith("/")) relative += "index.html";

  try {
    return safeRelativePath(relative);
  } catch {
    return null;
  }
}

function localSiteURL(siteId, relativePath) {
  return `/sites/${encodeURIComponent(siteId)}/${relativePath
    .split("/")
    .map(encodeURIComponent)
    .join("/")}`;
}

function rewriteHtml(html, site, siteId, currentUrl) {
  const rewrite = raw => {
    if (
      !raw ||
      raw.startsWith("#") ||
      /^(data:|javascript:|mailto:|tel:|blob:)/i.test(raw)
    ) return raw;

    try {
      const target = new URL(raw, currentUrl);
      const rel = sourcePathFor(site, target);
      if (!rel) return raw;
      return localSiteURL(siteId, rel) + target.search + target.hash;
    } catch {
      return raw;
    }
  };

  return html.replace(
    /\b(href|src|poster|action|data-src)\s*=\s*(["'])(.*?)\2/gi,
    (whole, attr, quote, value) =>
      `${attr}=${quote}${rewrite(value)}${quote}`
  );
}

function rewriteCss(css, site, siteId, currentUrl) {
  return css.replace(/url\(\s*(["']?)(.*?)\1\s*\)/gi, (whole, quote, value) => {
    if (/^(data:|https?:\/\/|\/\/|#)/i.test(value)) {
      try {
        const target = new URL(value, currentUrl);
        const rel = sourcePathFor(site, target);
        if (rel) return `url("${localSiteURL(siteId, rel)}")`;
      } catch {}
      return whole;
    }

    try {
      const target = new URL(value, currentUrl);
      const rel = sourcePathFor(site, target);
      return rel ? `url("${localSiteURL(siteId, rel)}")` : whole;
    } catch {
      return whole;
    }
  });
}

function extractReferences(content, mime, currentUrl) {
  const text = content.toString("utf8");
  const refs = [];

  if (/text\/html/i.test(mime)) {
    const re = /\b(?:src|href|poster|data-src)\s*=\s*["']([^"'#]+)["']/gi;
    let match;
    while ((match = re.exec(text)) !== null) refs.push(match[1]);
  } else if (/text\/css/i.test(mime)) {
    const re = /url\(\s*["']?([^"')]+)["']?\s*\)/gi;
    let match;
    while ((match = re.exec(text)) !== null) refs.push(match[1]);
    const imports = /@import\s+(?:url\()?["']([^"']+)["']/gi;
    while ((match = imports.exec(text)) !== null) refs.push(match[1]);
  }

  return refs;
}

// ---------------------------------------------------------------------------
// Fetch one resource safely. Redirects are followed only within the same
// allowlisted origin and the configured website path.
// ---------------------------------------------------------------------------

async function fetchAllowedResource(site, initialUrl) {
  let current = new URL(initialUrl);
  const base = new URL(site.source);

  for (let redirects = 0; redirects <= 4; redirects++) {
    if (current.origin !== base.origin || !sourcePathFor(site, current)) {
      throw new Error("URL is outside this site's approved source path");
    }

    const response = await fetch(current, {
      method: "GET",
      redirect: "manual",
      signal: AbortSignal.timeout(SITE_FETCH_TIMEOUT_MS),
      headers: { "User-Agent": "FriendCodeForum-Replica/3.0" }
    });

    if ([301, 302, 303, 307, 308].includes(response.status)) {
      const location = response.headers.get("location");
      if (!location) throw new Error("Redirect without location");
      current = new URL(location, current);
      continue;
    }

    if (!response.ok) {
      throw new Error(`Source returned HTTP ${response.status}`);
    }

    const mime = response.headers.get("content-type") || "application/octet-stream";
    if (!isAllowedContentType(mime)) {
      throw new Error(`Unsupported content type: ${mime}`);
    }

    const declaredLength = Number(response.headers.get("content-length") || 0);
    if (declaredLength > MAX_FILE_BYTES) throw new Error("File exceeds size limit");

    const buffer = Buffer.from(await response.arrayBuffer());
    if (buffer.length > MAX_FILE_BYTES) throw new Error("File exceeds size limit");

    return { url: current, mime, buffer };
  }

  throw new Error("Too many redirects");
}

// ---------------------------------------------------------------------------
// Website snapshot crawler
// ---------------------------------------------------------------------------

async function captureSite(siteId) {
  const site = siteConfig(siteId);
  if (!site) throw new Error("Unknown website");

  const snapshotId = crypto.randomUUID();
  const queue = [new URL(site.source)];
  const visited = new Set();
  const records = [];
  let totalBytes = 0;
  const siteDir = siteDirectory(siteId);
  const snapshotDir = path.join(siteDir, "snapshots", snapshotId);
  fs.mkdirSync(snapshotDir, { recursive: true });

  while (queue.length && records.length < MAX_SITE_FILES) {
    const requested = queue.shift();
    const normalized = requested.href.split("#")[0];
    if (visited.has(normalized)) continue;
    visited.add(normalized);

    const relative = sourcePathFor(site, requested);
    if (!relative) continue;

    try {
      const result = await fetchAllowedResource(site, requested);
      let buffer = result.buffer;
      const mime = result.mime.split(";")[0].trim().toLowerCase();

      if (/text\/html/i.test(mime)) {
        buffer = Buffer.from(
          rewriteHtml(buffer.toString("utf8"), site, siteId, result.url),
          "utf8"
        );
      } else if (/text\/css/i.test(mime)) {
        buffer = Buffer.from(
          rewriteCss(buffer.toString("utf8"), site, siteId, result.url),
          "utf8"
        );
      }

      totalBytes += buffer.length;
      if (totalBytes > MAX_SITE_BYTES) throw new Error("Site snapshot size limit reached");

      const destination = path.join(snapshotDir, relative);
      fs.mkdirSync(path.dirname(destination), { recursive: true });
      fs.writeFileSync(destination, buffer);

      records.push({
        path: relative,
        mime,
        size: buffer.length,
        sha256: sha256(buffer)
      });

      for (const ref of extractReferences(result.buffer, result.mime, result.url)) {
        try {
          const next = new URL(ref, result.url);
          next.hash = "";
          if (sourcePathFor(site, next) && !visited.has(next.href)) {
            queue.push(next);
          }
        } catch {}
      }
    } catch (error) {
      console.warn(`[replica:${siteId}] ${requested.href}: ${error.message}`);
    }
  }

  if (!records.length) {
    fs.rmSync(snapshotDir, { recursive: true, force: true });
    throw new Error("No website files could be captured");
  }

  const manifest = {
    siteId,
    siteName: site.name,
    source: site.source,
    snapshotId,
    nodeId: NODE_ID,
    createdAt: new Date().toISOString(),
    files: records,
    fileCount: records.length,
    totalBytes,
    complete: queue.length === 0
  };

  writeJSON(path.join(snapshotDir, "manifest.json"), manifest);
  writeManifest(siteId, manifest);

  // Publish the new snapshot as the active local copy.
  writeJSON(path.join(siteDir, "active.json"), {
    snapshotId,
    updatedAt: manifest.createdAt
  });

  broadcastSnapshot(siteId, manifest, snapshotDir).catch(console.error);
  return manifest;
}

// ---------------------------------------------------------------------------
// Snapshot replication. Files are sent in small authenticated batches.
// ---------------------------------------------------------------------------

async function broadcastSnapshot(siteId, manifest, snapshotDir) {
  if (!NETWORK_SECRET) return;

  const peers = getPeers();
  if (!peers.length) return;

  let batch = [];
  let batchBytes = 0;

  async function sendBatch(files) {
    if (!files.length) return;

    const payload = {
      siteId,
      manifest: {
        ...manifest,
        files: files.map(file => ({
          path: file.path,
          mime: file.mime,
          size: file.size,
          sha256: file.sha256
        }))
      },
      files
    };

    await Promise.allSettled(peers.map(async peer => {
      try {
        const response = await fetch(`${peer.url}/api/site-sync`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "X-Network-Secret": NETWORK_SECRET
          },
          body: JSON.stringify(payload),
          signal: AbortSignal.timeout(20000),
          redirect: "error"
        });
        if (!response.ok) {
          console.warn(`Site replication to ${peer.name} failed: HTTP ${response.status}`);
        }
      } catch (error) {
        console.warn(`Site replication to ${peer.name} failed: ${error.message}`);
      }
    }));
  }

  for (const record of manifest.files) {
    const fullPath = path.join(snapshotDir, record.path);
    const data = fs.readFileSync(fullPath);
    const item = {
      path: record.path,
      mime: record.mime,
      sha256: record.sha256,
      contentBase64: data.toString("base64")
    };
    const size = Buffer.byteLength(item.contentBase64, "utf8");

    if (batch.length && batchBytes + size > SITE_SYNC_CHUNK_BYTES) {
      await sendBatch(batch);
      batch = [];
      batchBytes = 0;
    }

    batch.push(item);
    batchBytes += size;
  }

  if (batch.length) await sendBatch(batch);
}

// ---------------------------------------------------------------------------
// Post validation and synchronization (preserved)
// ---------------------------------------------------------------------------

function validPost(post) {
  return Boolean(
    post &&
    typeof post.id === "string" && post.id.length <= 100 &&
    typeof post.content === "string" &&
    post.content.trim().length > 0 && post.content.length <= 5000 &&
    typeof post.author === "string" && post.author.length <= 100 &&
    typeof post.originNode === "string" && post.originNode.length <= 100 &&
    typeof post.createdAt === "string" &&
    Number.isFinite(Date.parse(post.createdAt))
  );
}

function mergePosts(incoming) {
  const existing = getPosts();
  const ids = new Set(existing.map(post => post.id));
  const added = [];

  for (const post of incoming) {
    if (!validPost(post) || ids.has(post.id)) continue;
    ids.add(post.id);
    added.push(post);
  }

  if (added.length) savePosts([...existing, ...added]);
  return added;
}

async function broadcastPosts(posts, hops = 0, excludedUrl = null) {
  if (!NETWORK_SECRET || hops >= MAX_SYNC_HOPS) return;

  await Promise.allSettled(
    getPeers()
      .filter(peer => peer.url !== excludedUrl)
      .map(async peer => {
        try {
          const response = await fetch(`${peer.url}/api/sync`, {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "X-Network-Secret": NETWORK_SECRET
            },
            body: JSON.stringify({
              posts,
              hops: hops + 1,
              sourceUrl: PUBLIC_URL || null
            }),
            signal: AbortSignal.timeout(7000),
            redirect: "error"
          });
          if (!response.ok) {
            console.warn(`Peer ${peer.name} returned ${response.status}`);
          }
        } catch (error) {
          console.warn(`Could not reach peer ${peer.name}: ${error.message}`);
        }
      })
  );
}

// ---------------------------------------------------------------------------
// Health and node status
// ---------------------------------------------------------------------------

app.get("/api/health", (req, res) => {
  res.json({
    status: "online",
    service: "FriendCodeForum Distributed Node",
    nodeId: NODE_ID,
    version: "3.0.0",
    timestamp: new Date().toISOString()
  });
});

app.get("/api/status", (req, res) => {
  const manifests = SITES.map(site => {
    const manifest = readManifest(site.id);
    return {
      id: site.id,
      name: site.name,
      source: site.source,
      hosted: Boolean(manifest),
      snapshotId: manifest?.snapshotId || null,
      files: manifest?.fileCount || 0,
      lastSnapshot: manifest?.createdAt || null
    };
  });

  res.json({
    name: "FriendCodeForum Distributed Website Node",
    id: NODE_ID,
    url: PUBLIC_URL || null,
    status: "online",
    version: "3.0.0",
    decentralized: true,
    websiteReplication: true,
    uptime: Math.floor((Date.now() - startedAt) / 1000),
    peers: getPeers().length,
    posts: getPosts().length,
    sites: manifests,
    networkAuthenticated: Boolean(NETWORK_SECRET),
    timestamp: new Date().toISOString()
  });
});

// ---------------------------------------------------------------------------
// Peer management (preserved)
// ---------------------------------------------------------------------------

app.get("/api/peers", (req, res) => {
  res.json({ nodeId: NODE_ID, peers: getPeers() });
});

app.post("/api/peers", requireNetworkSecret, (req, res) => {
  const { name, url } = req.body || {};

  if (
    typeof name !== "string" || !name.trim() || name.length > 80 ||
    typeof url !== "string" || url.length > 300
  ) {
    return res.status(400).json({ error: "Valid peer name and URL required" });
  }

  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    return res.status(400).json({ error: "Invalid peer URL" });
  }

  if (
    parsed.protocol !== "https:" ||
    parsed.username || parsed.password || parsed.search || parsed.hash ||
    parsed.pathname !== "/" ||
    parsed.port && !/^\d+$/.test(parsed.port)
  ) {
    return res.status(400).json({ error: "Peer must use a clean HTTPS origin" });
  }

  const peerURL = parsed.origin;
  if (peerURL === PUBLIC_URL) {
    return res.status(400).json({ error: "Cannot register this node as its own peer" });
  }

  const peers = getPeers();
  if (peers.some(peer => peer.url === peerURL)) {
    return res.status(409).json({ error: "Peer already registered" });
  }
  if (peers.length >= MAX_PEERS) {
    return res.status(400).json({ error: "Peer limit reached" });
  }

  const peer = {
    id: crypto.randomUUID(),
    name: name.trim(),
    url: peerURL,
    registeredAt: new Date().toISOString()
  };

  peers.push(peer);
  savePeers(peers);
  res.status(201).json({ success: true, peer });
});

app.delete("/api/peers/:id", requireNetworkSecret, (req, res) => {
  const peers = getPeers();
  const updated = peers.filter(peer => peer.id !== req.params.id);

  if (updated.length === peers.length) {
    return res.status(404).json({ error: "Peer not found" });
  }

  savePeers(updated);
  res.json({ success: true });
});

// ---------------------------------------------------------------------------
// Website registry, capture, and replica status
// ---------------------------------------------------------------------------

app.get("/api/sites", (req, res) => {
  res.json({
    nodeId: NODE_ID,
    sites: SITES.map(site => {
      const manifest = readManifest(site.id);
      const active = readJSON(path.join(siteDirectory(site.id), "active.json"), null);
      return {
        id: site.id,
        name: site.name,
        source: site.source,
        hosted: Boolean(manifest),
        snapshotId: active?.snapshotId || null,
        files: manifest?.fileCount || 0,
        totalBytes: manifest?.totalBytes || 0,
        lastSnapshot: manifest?.createdAt || null
      };
    })
  });
});

app.get("/api/sites/:id/status", (req, res) => {
  const site = siteConfig(req.params.id);
  if (!site) return res.status(404).json({ error: "Unknown website" });

  const manifest = readManifest(site.id);
  const active = readJSON(path.join(siteDirectory(site.id), "active.json"), null);

  res.json({
    id: site.id,
    name: site.name,
    source: site.source,
    hosted: Boolean(manifest),
    snapshotId: active?.snapshotId || null,
    manifest: manifest || null,
    localUrl: `/sites/${site.id}/`
  });
});

app.post(
  "/api/sites/:id/replicate",
  requireNetworkSecret,
  rateLimit,
  async (req, res) => {
    try {
      const manifest = await captureSite(req.params.id);
      res.status(201).json({
        success: true,
        nodeId: NODE_ID,
        site: req.params.id,
        manifest
      });
    } catch (error) {
      res.status(502).json({ error: error.message });
    }
  }
);

// ---------------------------------------------------------------------------
// Receive replicated website files from trusted peers.
// The sender's manifest file list is chunk-local; active snapshot metadata
// is updated after every valid chunk. Hashes are verified before writing.
// ---------------------------------------------------------------------------

app.post("/api/site-sync", requireNetworkSecret, async (req, res) => {
  try {
    const { siteId, manifest, files } = req.body || {};
    if (!siteConfig(siteId) || !manifest || !Array.isArray(files) || files.length > 100) {
      return res.status(400).json({ error: "Invalid site synchronization payload" });
    }

    if (
      typeof manifest.snapshotId !== "string" ||
      manifest.snapshotId.length > 100 ||
      manifest.siteId !== siteId
    ) {
      return res.status(400).json({ error: "Invalid snapshot metadata" });
    }

    const siteDir = siteDirectory(siteId);
    const snapshotDir = path.join(siteDir, "snapshots", manifest.snapshotId);
    fs.mkdirSync(snapshotDir, { recursive: true });

    let received = 0;
    for (const file of files) {
      if (
        !file || typeof file.path !== "string" ||
        typeof file.contentBase64 !== "string" ||
        typeof file.sha256 !== "string" ||
        file.contentBase64.length > Math.ceil(MAX_FILE_BYTES * 1.4)
      ) {
        return res.status(400).json({ error: "Invalid replicated file" });
      }

      const relative = safeRelativePath(file.path);
      const buffer = Buffer.from(file.contentBase64, "base64");

      if (buffer.length > MAX_FILE_BYTES || sha256(buffer) !== file.sha256) {
        return res.status(400).json({ error: `Hash or size verification failed: ${relative}` });
      }

      const destination = path.join(snapshotDir, relative);
      fs.mkdirSync(path.dirname(destination), { recursive: true });
      fs.writeFileSync(destination, buffer);
      received++;
    }

    const existingManifest = readJSON(path.join(snapshotDir, "manifest.json"), {
      siteId,
      siteName: siteConfig(siteId).name,
      source: siteConfig(siteId).source,
      snapshotId: manifest.snapshotId,
      nodeId: manifest.nodeId || "peer",
      createdAt: manifest.createdAt || new Date().toISOString(),
      files: [],
      fileCount: 0,
      totalBytes: 0
    });

    const byPath = new Map(existingManifest.files.map(item => [item.path, item]));
    for (const file of files) {
      byPath.set(file.path, {
        path: file.path,
        mime: file.mime || fileMime(file.path).split(";")[0],
        size: Buffer.from(file.contentBase64, "base64").length,
        sha256: file.sha256
      });
    }

    existingManifest.files = [...byPath.values()];
    existingManifest.fileCount = existingManifest.files.length;
    existingManifest.totalBytes = existingManifest.files.reduce((sum, f) => sum + f.size, 0);
    existingManifest.lastReceivedAt = new Date().toISOString();

    writeJSON(path.join(snapshotDir, "manifest.json"), existingManifest);
    writeManifest(siteId, existingManifest);
    writeJSON(path.join(siteDir, "active.json"), {
      snapshotId: manifest.snapshotId,
      updatedAt: new Date().toISOString()
    });

    res.json({ success: true, nodeId: NODE_ID, received });
  } catch (error) {
    res.status(400).json({ error: error.message });
  }
});

// ---------------------------------------------------------------------------
// Serve the most recently received snapshot.
// No downloaded server-side code is executed.
// ---------------------------------------------------------------------------

app.get("/sites/:id/*", (req, res) => {
  const site = siteConfig(req.params.id);
  if (!site) return res.status(404).send("Unknown replicated website");

  const siteDir = siteDirectory(site.id);
  const active = readJSON(path.join(siteDir, "active.json"), null);
  if (!active?.snapshotId) {
    return res.status(503).send("No local snapshot is available for this website yet.");
  }

  let relative;
  try {
    relative = safeRelativePath(req.params[0] || "index.html");
  } catch {
    return res.status(400).send("Invalid file path");
  }

  const snapshotDir = path.resolve(siteDir, "snapshots", active.snapshotId);
  let target = path.resolve(snapshotDir, relative);

  if (!target.startsWith(snapshotDir + path.sep) && target !== snapshotDir) {
    return res.status(400).send("Invalid file path");
  }

  if (!fs.existsSync(target) || !fs.statSync(target).isFile()) {
    // SPA fallback for client-side routes.
    const fallback = path.join(snapshotDir, "index.html");
    if (fs.existsSync(fallback)) target = fallback;
    else return res.status(404).send("This file is not present in the local snapshot.");
  }

  res.setHeader("X-Replica-Node", NODE_ID);
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Content-Type", fileMime(target));
  res.setHeader("Cache-Control", "public, max-age=60");
  fs.createReadStream(target).pipe(res);
});

// ---------------------------------------------------------------------------
// Dynamic application backup/export channel.
// This stores application-export JSON as data; it never executes it.
// Only authenticated network members can upload/download backups.
// ---------------------------------------------------------------------------

app.post("/api/site-backups/:id", requireNetworkSecret, (req, res) => {
  const site = siteConfig(req.params.id);
  if (!site) return res.status(404).json({ error: "Unknown website" });

  const body = req.body;
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    return res.status(400).json({ error: "A JSON object export is required" });
  }

  const serialized = JSON.stringify(body);
  if (Buffer.byteLength(serialized, "utf8") > 5 * 1024 * 1024) {
    return res.status(413).json({ error: "Backup exceeds 5 MB" });
  }

  const backup = {
    siteId: site.id,
    createdAt: new Date().toISOString(),
    createdByNode: NODE_ID,
    sha256: sha256(Buffer.from(serialized)),
    data: body
  };

  const backupFile = path.join(siteDirectory(site.id), "backups", "latest.json");
  writeJSON(backupFile, backup);

  res.status(201).json({
    success: true,
    siteId: site.id,
    sha256: backup.sha256,
    createdAt: backup.createdAt
  });
});

app.get("/api/site-backups/:id", requireNetworkSecret, (req, res) => {
  const site = siteConfig(req.params.id);
  if (!site) return res.status(404).json({ error: "Unknown website" });

  const backup = readJSON(
    path.join(siteDirectory(site.id), "backups", "latest.json"),
    null
  );

  if (!backup) return res.status(404).json({ error: "No application backup exists" });
  res.json(backup);
});

// ---------------------------------------------------------------------------
// Posts API (preserved)
// ---------------------------------------------------------------------------

app.get("/api/posts", (req, res) => {
  const posts = getPosts();
  const since = req.query.since ? Date.parse(req.query.since) : 0;

  if (req.query.since && !Number.isFinite(since)) {
    return res.status(400).json({ error: "Invalid since timestamp" });
  }

  res.json({
    nodeId: NODE_ID,
    count: posts.length,
    posts: posts.filter(post => Date.parse(post.createdAt) > since)
  });
});

app.post("/api/posts", rateLimit, async (req, res) => {
  const { author, content } = req.body || {};

  if (
    typeof author !== "string" || !author.trim() || author.length > 100 ||
    typeof content !== "string" || !content.trim() || content.length > 5000
  ) {
    return res.status(400).json({ error: "Valid author and post content required" });
  }

  const post = {
    id: crypto.randomUUID(),
    author: author.trim(),
    content: content.trim(),
    originNode: NODE_ID,
    createdAt: new Date().toISOString()
  };

  savePosts([...getPosts(), post]);
  broadcastPosts([post]).catch(console.error);
  res.status(201).json({ success: true, post });
});

app.post("/api/sync", requireNetworkSecret, async (req, res) => {
  const { posts, hops = 0, sourceUrl = null } = req.body || {};

  if (
    !Array.isArray(posts) || posts.length > 100 ||
    !Number.isInteger(hops) || hops < 0 || hops > MAX_SYNC_HOPS
  ) {
    return res.status(400).json({ error: "Invalid synchronization request" });
  }

  if (!posts.every(validPost)) {
    return res.status(400).json({ error: "Invalid post data" });
  }

  const added = mergePosts(posts);
  if (added.length && hops < MAX_SYNC_HOPS) {
    broadcastPosts(added, hops, sourceUrl).catch(console.error);
  }

  res.json({
    success: true,
    nodeId: NODE_ID,
    received: posts.length,
    added: added.length
  });
});

// ---------------------------------------------------------------------------
// Automatic refresh of configured websites
// ---------------------------------------------------------------------------

async function refreshAllSites() {
  for (const site of SITES) {
    try {
      console.log(`[replica] Refreshing ${site.id} from ${site.source}`);
      await captureSite(site.id);
    } catch (error) {
      // Crucially, a failed refresh does not delete the previous working copy.
      console.warn(`[replica] Keeping previous ${site.id} snapshot: ${error.message}`);
    }
  }
}

app.get("/api/replication/status", (req, res) => {
  res.json({
    nodeId: NODE_ID,
    refreshIntervalMs: SITE_REFRESH_INTERVAL_MS,
    sites: SITES.map(site => {
      const active = readJSON(path.join(siteDirectory(site.id), "active.json"), null);
      const manifest = readManifest(site.id);
      return {
        id: site.id,
        source: site.source,
        hasReplica: Boolean(active),
        snapshotId: active?.snapshotId || null,
        lastSnapshot: manifest?.createdAt || null,
        localUrl: `/sites/${site.id}/`
      };
    })
  });
});

// ---------------------------------------------------------------------------
// Error handling and startup
// ---------------------------------------------------------------------------

app.use((err, req, res, next) => {
  console.error("Server error:", err.message);
  if (res.headersSent) return next(err);
  res.status(500).json({ error: "Internal server error" });
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("------------------------------------------");
  console.log(" FriendCodeForum Distributed Node 3.0");
  console.log("------------------------------------------");
  console.log("Node ID:", NODE_ID);
  console.log("Port:", PORT);
  console.log("Public URL:", PUBLIC_URL || "Not configured");
  console.log("Network authentication:", NETWORK_SECRET ? "Enabled" : "NOT CONFIGURED");
  console.log("Peers:", getPeers().length);
  console.log("Posts:", getPosts().length);
  console.log("Replicated websites:", SITES.length);
  console.log("------------------------------------------");

  // Start after the HTTP listener is ready. Existing snapshots remain available
  // even when the original websites are offline.
  setTimeout(() => {
    refreshAllSites().catch(console.error);
    setInterval(() => refreshAllSites().catch(console.error), SITE_REFRESH_INTERVAL_MS)
      .unref();
  }, 3000);
});

//path = Path("/mnt/data/server.js")
//path.write_text(code, encoding="utf-8")
//print(f"Created {path} ({len(code.splitlines())} lines, {path.stat().st_size} bytes)")

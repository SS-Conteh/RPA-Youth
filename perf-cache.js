"use strict";
/**
 * perf-cache.js — makes the API fast without changing what it returns.
 *
 * Why it exists: the whole API runs on ONE Node process. A handful of heavy
 * endpoints (/attendance ships every session with every member's record,
 * /members ships the whole directory…) were rebuilt, JSON-serialised and
 * re-gzipped on every single call, and while that happened every other request
 * — even a 24-byte reply — waited in line behind it.
 *
 * What it does:
 *  1. RESPONSE CACHE   — GET responses are stored already gzipped and replayed
 *                        in microseconds. Each entry depends on named collections
 *                        (e.g. "Member"), so a change to Member refreshes the
 *                        member/group views but leaves the heavy attendance
 *                        cache alone.
 *  2. AUTOMATIC FRESHNESS — a Mongoose plugin bumps a collection's version after
 *                        ANY write to it (HTTP handlers, cron jobs, imports…).
 *                        Entries built before the write are never served.
 *  3. COALESCING       — N identical requests arriving together run the handler
 *                        once (the dashboard fires ~11 calls at the same time).
 *  4. WARM-UP          — after a write, the views people were just looking at are
 *                        rebuilt in the background, so the next reader gets a hit.
 *  5. AUTH CACHE       — the user document is no longer re-read from MongoDB on
 *                        every request.
 *
 * Kill switch: set RESPONSE_CACHE=off in the environment to bypass everything.
 */
const zlib = require("zlib");
const http = require("http");

const CACHE_DISABLED = String(process.env.RESPONSE_CACHE || "").toLowerCase() === "off";
const WARM_DISABLED = String(process.env.RESPONSE_CACHE_WARM || "").toLowerCase() === "off";
const MAX_BYTES = (Number(process.env.RESPONSE_CACHE_MB) || 120) * 1024 * 1024;
const MAX_ENTRY_BYTES = Math.floor(MAX_BYTES / 3);
// Safety net only: freshness comes from versions, not from time.
const TTL_MS = (Number(process.env.RESPONSE_CACHE_TTL_SEC) || 180) * 1000;
const USER_TTL_MS = 60 * 1000;
const WARM_DEBOUNCE_MS = 3000;
const HOT_WINDOW_MS = 20 * 60 * 1000; // only re-warm views used in the last 20 min
const MAX_WARM_KEYS = 12;
const WATCHDOG_MS = 90 * 1000;

/* ───────────────────────── versions (invalidation) ───────────────────────── */
const versions = Object.create(null);
let globalVersion = 0;
let lastBumpAt = 0;

function bump(model) {
  if (model) versions[model] = (versions[model] || 0) + 1;
  else globalVersion++; // unknown model → invalidate everything (always safe)
  lastBumpAt = Date.now();
  scheduleWarm();
}
const versionOf = (deps) =>
  globalVersion + "|" + deps.map((d) => versions[d] || 0).join(".");

/** Mongoose plugin: bump a model's version after every write to it. */
function mongoosePlugin(schema) {
  const nameOf = (ctx) =>
    (ctx && ctx.model && ctx.model.modelName) || // Query
    (ctx && ctx.constructor && ctx.constructor.modelName) || // Document
    (ctx && ctx.modelName) || // Model (insertMany)
    null;
  const after = function () {
    bump(nameOf(this));
  };
  schema.post("save", after);
  schema.post("insertMany", after);
  [
    "updateOne",
    "updateMany",
    "deleteOne",
    "deleteMany",
    "findOneAndUpdate",
    "findOneAndDelete",
    "findOneAndReplace",
    "replaceOne",
  ].forEach((op) => schema.post(op, { document: false, query: true }, after));
  schema.post("deleteOne", { document: true, query: false }, after);
  schema.post("updateOne", { document: true, query: false }, after);
}

/** Model statics that don't go through schema middleware. */
function wrapModelStatics(mongoose) {
  ["bulkWrite", "insertMany"].forEach((fn) => {
    const orig = mongoose.Model[fn];
    if (typeof orig !== "function" || orig.__perfWrapped) return;
    const wrapped = async function (...args) {
      try {
        return await orig.apply(this, args);
      } finally {
        bump(this && this.modelName);
      }
    };
    wrapped.__perfWrapped = true;
    mongoose.Model[fn] = wrapped;
  });
}

function install(mongoose) {
  if (CACHE_DISABLED) return;
  mongoose.plugin(mongoosePlugin); // must run BEFORE models are compiled
  wrapModelStatics(mongoose);
}

/* ─────────────────────────────── auth cache ──────────────────────────────── */
const userCache = new Map();
const userInflight = new Map();

/** Load a user once per minute (and once per burst) instead of once per request. */
async function loadUser(id, loader) {
  if (CACHE_DISABLED) return loader();
  const key = String(id);
  const ver = versionOf(["User"]);
  const hit = userCache.get(key);
  if (hit && hit.ver === ver && Date.now() - hit.t < USER_TTL_MS) {
    return Object.assign({}, hit.user); // copy: handlers may add fields
  }
  let p = userInflight.get(key);
  if (!p || p.ver !== ver) {
    p = {
      ver,
      promise: Promise.resolve()
        .then(loader)
        .then((user) => {
          if (user && versionOf(["User"]) === ver) {
            if (userCache.size > 2000) userCache.clear();
            userCache.set(key, { user, t: Date.now(), ver });
          }
          return user;
        })
        .finally(() => {
          if (userInflight.get(key) === p) userInflight.delete(key);
        }),
    };
    userInflight.set(key, p);
  }
  const user = await p.promise;
  return user ? Object.assign({}, user) : user;
}

/* ───────────────────────────── response cache ────────────────────────────── */
const store = new Map(); // key -> entry (Map order = LRU order)
const inflight = new Map(); // key -> { ver, waiters[] }
const hot = new Map(); // key -> { url, auth, at }  (views to keep warm)
let storeBytes = 0;
const stats = { hit: 0, miss: 0, coalesced: 0, warmed: 0 };

function normalizeUrl(u) {
  return String(u)
    .replace(/([?&])_ts=\d+(&|$)/g, (m, p1, p2) => (p2 ? p1 : ""))
    .replace(/[?&]$/, "");
}

function dropEntry(key) {
  const e = store.get(key);
  if (!e) return;
  storeBytes -= e.bytes;
  store.delete(key);
}

function putEntry(key, entry) {
  if (entry.bytes > MAX_ENTRY_BYTES) return;
  dropEntry(key);
  store.set(key, entry);
  storeBytes += entry.bytes;
  for (const k of store.keys()) {
    if (storeBytes <= MAX_BYTES) break;
    dropEntry(k); // least recently used first
  }
}

function sendEntry(req, res, entry, tag) {
  if (res.headersSent || res.writableEnded) return;
  res.status(200);
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Cache-Control", entry.cacheControl || "private, no-cache");
  res.setHeader("Vary", "Accept-Encoding, Authorization");
  res.setHeader("X-Cache", tag);
  if (/\bgzip\b/i.test(String(req.headers["accept-encoding"] || ""))) {
    res.setHeader("Content-Encoding", "gzip");
    res.setHeader("Content-Length", entry.gz.length);
    res.end(entry.gz);
    return;
  }
  zlib.gunzip(entry.gz, (err, raw) => {
    if (res.headersSent || res.writableEnded) return;
    if (err) return res.status(500).json({ error: "Server error" });
    res.setHeader("Content-Length", raw.length);
    res.end(raw);
  });
}

/**
 * cached(deps) — Express middleware for a GET route. Mount it AFTER auth so
 * req.user is set (entries are per user). deps = ["Member", ...] or
 * (req) => [...] : the collections whose changes must refresh this view.
 */
function cached(depsOrFn) {
  return function responseCache(req, res, next) {
    if (CACHE_DISABLED || req.method !== "GET") return next();

    const deps = typeof depsOrFn === "function" ? depsOrFn(req) : depsOrFn;
    const url = normalizeUrl(req.originalUrl);
    const scope = req.user && req.user._id ? String(req.user._id) : "anon";
    const key = scope + "|" + url;
    const ver = versionOf(deps);
    const isWarm = req.headers["x-perf-warm"] === "1";

    if (!isWarm && req.headers.authorization) {
      hot.set(key, { url, auth: req.headers.authorization, at: Date.now() });
    }

    // 1) fresh hit
    const hit = store.get(key);
    if (hit) {
      if (hit.ver === ver && Date.now() - hit.t < TTL_MS) {
        store.delete(key); // refresh LRU position
        store.set(key, hit);
        if (!isWarm) stats.hit++;
        return sendEntry(req, res, hit, "HIT");
      }
      dropEntry(key);
    }

    // 2) someone is already building exactly this → wait for them
    const running = inflight.get(key);
    if (running && running.ver === ver) {
      stats.coalesced++;
      running.waiters.push({ req, res, next });
      return;
    }

    // 3) we build it
    if (!isWarm) stats.miss++;
    const record = { ver, waiters: [], done: false };
    inflight.set(key, record);

    const release = () => {
      // handler finished without a cacheable JSON answer → let waiters run on their own
      if (record.done) return;
      record.done = true;
      clearTimeout(watchdog);
      if (inflight.get(key) === record) inflight.delete(key);
      record.waiters.forEach((w) => w.next());
    };
    const watchdog = setTimeout(release, WATCHDOG_MS);
    res.once("finish", release);

    const origJson = res.json.bind(res);
    res.json = function (body) {
      if (record.done || res.statusCode !== 200) return origJson(body);
      let text;
      try {
        text = JSON.stringify(body);
      } catch (_) {
        return origJson(body);
      }
      const cacheControl = res.getHeader("Cache-Control");
      zlib.gzip(text, { level: 5 }, (err, gz) => {
        if (record.done) return;
        record.done = true;
        clearTimeout(watchdog);
        if (inflight.get(key) === record) inflight.delete(key);
        if (err) {
          // could not compress: answer plainly, nothing cached
          if (!res.headersSent) {
            res.setHeader("Content-Type", "application/json; charset=utf-8");
            res.end(text);
          }
          record.waiters.forEach((w) => w.next());
          return;
        }
        const entry = {
          gz,
          ver,
          t: Date.now(),
          deps,
          bytes: gz.length,
          cacheControl: cacheControl ? String(cacheControl) : undefined,
        };
        // only keep it if nothing it depends on changed while we were building it
        if (versionOf(deps) === ver) putEntry(key, entry);
        sendEntry(req, res, entry, "MISS");
        record.waiters.forEach((w) => sendEntry(w.req, w.res, entry, "COALESCED"));
      });
      return res;
    };
    next();
  };
}

/* ───────────────────────────────── warm-up ───────────────────────────────── */
let serverPort = null;
let warmTimer = null;
let warming = false;

function setPort(port) {
  serverPort = port;
}

function scheduleWarm() {
  if (CACHE_DISABLED || WARM_DISABLED || !serverPort) return;
  clearTimeout(warmTimer);
  warmTimer = setTimeout(runWarm, WARM_DEBOUNCE_MS);
  if (warmTimer.unref) warmTimer.unref();
}

function loopbackGet(h) {
  return new Promise((resolve) => {
    const req = http.get(
      {
        host: "127.0.0.1",
        port: serverPort,
        path: h.url,
        headers: {
          authorization: h.auth,
          "accept-encoding": "gzip",
          "x-perf-warm": "1",
        },
        timeout: 60000,
      },
      (r) => {
        r.resume();
        r.on("end", () => resolve(r.statusCode));
        r.on("error", () => resolve(0));
      },
    );
    req.on("timeout", () => {
      req.destroy();
      resolve(0);
    });
    req.on("error", () => resolve(0));
  });
}

async function runWarm() {
  if (warming) return scheduleWarm();
  warming = true;
  try {
    const now = Date.now();
    for (const [k, h] of hot) if (now - h.at > HOT_WINDOW_MS) hot.delete(k);
    const keys = [...hot.entries()]
      .sort((a, b) => b[1].at - a[1].at)
      .slice(0, MAX_WARM_KEYS);
    const startedAt = lastBumpAt;
    for (const [key, h] of keys) {
      const e = store.get(key);
      if (e && e.ver === versionOf(e.deps) && Date.now() - e.t < TTL_MS * 0.8) continue;
      const status = await loopbackGet(h);
      if (status === 200) stats.warmed++;
      if (status === 401 || status === 403) hot.delete(key); // token expired
      if (lastBumpAt !== startedAt) break; // more writes arrived: start over later
      await new Promise((r) => setTimeout(r, 150));
    }
  } catch (_) {
    /* warming is best effort */
  } finally {
    warming = false;
    if (lastBumpAt !== 0 && Date.now() - lastBumpAt < WARM_DEBOUNCE_MS) scheduleWarm();
  }
}

/* ───────────────────────────────── upkeep ────────────────────────────────── */
const sweeper = setInterval(() => {
  const now = Date.now();
  for (const [k, e] of store) {
    if (e.ver !== versionOf(e.deps) || now - e.t > TTL_MS) dropEntry(k);
  }
  for (const [k, h] of hot) if (now - h.at > HOT_WINDOW_MS) hot.delete(k);
}, 60 * 1000);
if (sweeper.unref) sweeper.unref();

module.exports = {
  install,
  cached,
  loadUser,
  bump,
  setPort,
  stats: () => ({ ...stats, entries: store.size, bytes: storeBytes, hot: hot.size }),
  _internals: { store, versions, normalizeUrl, versionOf, runWarm, hot }, // for tests
};

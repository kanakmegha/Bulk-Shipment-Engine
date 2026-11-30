import http from 'node:http';
import {
  hash32, rng, shipment, event, validateAddress, normalizeAddress, TN_RE, tnFromShipmentId, generateCsv,
} from './data.mjs';
import { OPENAPI } from './openapi.mjs';

const API_KEY = 'candidate';
const PAGE_SIZE = 50;
const MAX_INFLIGHT = 16;
const CURSOR_TTL_MS = 60_000;
const LOCKOUT_MS = 30_000;
const LOCKOUT_429S = 10;
const BUCKETS = { core: { rate: 50, burst: 100 }, validate: { rate: 2, burst: 2 } };

export function startServer({ seed = 42, brownout = false, port = 4000 } = {}) {
  let S; // all mutable state, rebuilt on reset

  function reset(newSeed, newBrownout) {
    seed = newSeed; brownout = newBrownout;
    S = {
      started: Date.now(),
      firstApiCall: null,
      rand: rng(hash32(`${seed}|faults`)),
      buckets: Object.fromEntries(Object.entries(BUCKETS).map(([k, b]) => [k, { tokens: b.burst, last: Date.now() }])),
      inflight: 0, maxInflight: 0,
      recent429: [], lockedUntil: 0, lockouts: 0,
      calls: { lookup: 0, events: 0, validate: 0 },
      responses: {},
      work: { lookup_items: 0, event_pages: 0, validate_items: 0 },
      wasted: { lookup_items: 0, event_pages: 0, validate_items: 0 },
      seenTn: new Set(), seenPage: new Set(), seenAddr: new Set(), expiredShipments: new Set(),
      brownoutOffsetMs: (45 + (hash32(`${seed}|brownout`) % 76)) * 1000,
    };
  }
  reset(seed, brownout);

  const brownoutWindow = () => {
    if (!brownout || S.firstApiCall == null) return null;
    const start = S.firstApiCall + S.brownoutOffsetMs;
    return { start, end: start + 30_000 };
  };
  const inBrownout = (now) => { const w = brownoutWindow(); return !!w && now >= w.start && now < w.end; };

  function take(bucketName, now) {
    const cfg = BUCKETS[bucketName]; const b = S.buckets[bucketName];
    b.tokens = Math.min(cfg.burst, b.tokens + ((now - b.last) / 1000) * cfg.rate);
    b.last = now;
    const headers = {
      'X-RateLimit-Limit': String(cfg.rate),
      'X-RateLimit-Reset': String(Math.ceil(Math.max(0, cfg.burst - b.tokens) / cfg.rate)),
    };
    if (b.tokens >= 1) {
      b.tokens -= 1;
      headers['X-RateLimit-Remaining'] = String(Math.floor(b.tokens));
      return { ok: true, headers };
    }
    headers['X-RateLimit-Remaining'] = '0';
    return { ok: false, headers, retryAfter: Math.max(1, Math.ceil((1 - b.tokens) / cfg.rate)) };
  }

  function latency(now) {
    const u = S.rand();
    let ms = u < 0.5 ? 30 + S.rand() * 50 : u < 0.95 ? 80 + S.rand() * 320 : u < 0.99 ? 400 + S.rand() * 2100 : 2500 + S.rand() * 1500;
    if (inBrownout(now)) ms *= 10;
    return ms;
  }

  function send(res, code, body, headers = {}) {
    S.responses[code] = (S.responses[code] || 0) + 1;
    const text = typeof body === 'string' ? body : JSON.stringify(body);
    res.writeHead(code, { 'Content-Type': typeof body === 'string' ? 'text/plain' : 'application/json', ...headers });
    res.end(text);
  }
  const err = (res, code, error, extra = {}, headers = {}) => send(res, code, { error, ...extra }, headers);

  const readJson = (req) => new Promise((resolve) => {
    let data = '';
    req.on('data', (c) => { data += c; if (data.length > 1e6) req.destroy(); });
    req.on('end', () => { try { resolve(JSON.parse(data || '{}')); } catch { resolve(undefined); } });
    req.on('error', () => resolve(undefined));
  });

  const sign = (payload) => hash32(`${seed}|cursor|${payload}`).toString(36);
  const makeCursor = (sid, offset) => {
    const p = Buffer.from(JSON.stringify({ s: sid, o: offset, t: Date.now() })).toString('base64url');
    return `${p}.${sign(p)}`;
  };
  const readCursor = (c) => {
    const [p, sig] = String(c).split('.');
    if (!p || sig !== sign(p)) return null;
    try { return JSON.parse(Buffer.from(p, 'base64url').toString()); } catch { return null; }
  };

  // ---- endpoint handlers: return { code, body } ----
  function handleLookup(body) {
    const list = body?.tracking_numbers;
    if (!Array.isArray(list) || list.length === 0) return { code: 400, body: { error: 'tracking_numbers must be a non-empty array' } };
    if (list.length > 25) return { code: 400, body: { error: 'at most 25 tracking_numbers per call' } };
    const results = list.map((raw) => {
      const tn = String(raw);
      if (!TN_RE.test(tn)) return { tracking_number: tn, error: 'invalid_tracking_number' };
      if (S.rand() < 0.01) return { tracking_number: tn, error: 'temporarily_unavailable' };
      S.work.lookup_items++;
      if (S.seenTn.has(tn)) S.wasted.lookup_items++; else S.seenTn.add(tn);
      const s = shipment(seed, tn);
      if (!s) return { tracking_number: tn, found: false };
      const { event_count, ...pub } = s;
      return { tracking_number: tn, found: true, shipment: pub };
    });
    return { code: 200, body: { results } };
  }

  function handleEvents(sid, cursorParam) {
    const tn = tnFromShipmentId(sid);
    const s = tn && shipment(seed, tn);
    if (!s) return { code: 404, body: { error: 'shipment_not_found' } };
    let offset = 0;
    if (cursorParam) {
      const c = readCursor(cursorParam);
      if (!c || c.s !== sid) return { code: 400, body: { error: 'invalid_cursor' } };
      if (Date.now() - c.t > CURSOR_TTL_MS) { S.expiredShipments.add(sid); return { code: 410, body: { error: 'cursor_expired' } }; }
      offset = c.o;
    }
    const events = [];
    for (let i = offset; i < Math.min(offset + PAGE_SIZE, s.event_count); i++) events.push(event(seed, s, i));
    const key = `${sid}@${offset}`;
    S.work.event_pages++;
    if (S.seenPage.has(key) && !S.expiredShipments.has(sid)) S.wasted.event_pages++; else S.seenPage.add(key);
    const next = offset + PAGE_SIZE < s.event_count ? makeCursor(sid, offset + PAGE_SIZE) : null;
    return { code: 200, body: { shipment_id: sid, events, next_cursor: next } };
  }

  function handleValidate(body) {
    const list = body?.addresses;
    if (!Array.isArray(list) || list.length === 0) return { code: 400, body: { error: 'addresses must be a non-empty array' } };
    if (list.length > 10) return { code: 400, body: { error: 'at most 10 addresses per call' } };
    const results = list.map((a, index) => {
      S.work.validate_items++;
      const norm = normalizeAddress(a);
      if (S.seenAddr.has(norm)) S.wasted.validate_items++; else S.seenAddr.add(norm);
      return { index, ...validateAddress(seed, a) };
    });
    return { code: 200, body: { results } };
  }

  function stats() {
    const w = brownoutWindow();
    const work = S.work.lookup_items + S.work.event_pages + S.work.validate_items;
    const wasted = S.wasted.lookup_items + S.wasted.event_pages + S.wasted.validate_items;
    const totalCalls = S.calls.lookup + S.calls.events + S.calls.validate;
    return {
      seed, uptime_s: Math.round((Date.now() - S.started) / 1000),
      brownout: { enabled: brownout, starts_s_after_first_call: brownout ? S.brownoutOffsetMs / 1000 : null, active: inBrownout(Date.now()) },
      calls: { total: totalCalls, ...S.calls },
      responses: S.responses,
      rate_limited_429: S.responses[429] || 0,
      share_429: totalCalls ? +((S.responses[429] || 0) / totalCalls).toFixed(4) : 0,
      lockouts: S.lockouts,
      max_inflight: S.maxInflight,
      work: S.work,
      wasted: { ...S.wasted, total: wasted, share: work ? +(wasted / work).toFixed(4) : 0 },
      unique: { tracking_numbers: S.seenTn.size, event_pages: S.seenPage.size, addresses: S.seenAddr.size },
      brownout_window: w ? { start: new Date(w.start).toISOString(), end: new Date(w.end).toISOString() } : null,
    };
  }

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://x');
    const path = url.pathname;

    // ---- admin / helper routes: no auth, no limits ----
    if (req.method === 'GET' && path === '/health') return send(res, 200, { ok: true });
    if (req.method === 'GET' && path === '/openapi.yaml') { res.writeHead(200, { 'Content-Type': 'application/yaml' }); return res.end(OPENAPI); }
    if (req.method === 'GET' && path === '/__stats') { res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify(stats(), null, 2)); }
    if (req.method === 'POST' && path === '/__reset') {
      const b = (await readJson(req)) || {};
      reset(Number.isInteger(b.seed) ? b.seed : seed, typeof b.brownout === 'boolean' ? b.brownout : brownout);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, seed, brownout }));
    }
    const ds = path.match(/^\/__datasets\/(load|small)\.csv$/);
    if (req.method === 'GET' && ds) { res.writeHead(200, { 'Content-Type': 'text/csv' }); return res.end(generateCsv(seed, { file: ds[1] })); }

    // ---- API routes ----
    let kind, bucket;
    let m;
    if (req.method === 'POST' && path === '/v1/shipments:batchLookup') { kind = 'lookup'; bucket = 'core'; }
    else if (req.method === 'GET' && (m = path.match(/^\/v1\/shipments\/([^/]+)\/events$/))) { kind = 'events'; bucket = 'core'; }
    else if (req.method === 'POST' && path === '/v1/addresses:validate') { kind = 'validate'; bucket = 'validate'; }
    else return err(res, 404, 'not_found');

    if (req.headers['x-api-key'] !== API_KEY) return err(res, 401, 'invalid_api_key');
    const now = Date.now();
    if (S.firstApiCall == null) S.firstApiCall = now;
    S.calls[kind]++;

    if (now < S.lockedUntil) return err(res, 403, 'key_locked', {}, { 'Retry-After': String(Math.ceil((S.lockedUntil - now) / 1000)) });
    // The bucket is checked first, so requests rejected for concurrency still spend a token.
    const t = take(bucket, now);
    if (!t.ok) {
      S.recent429 = S.recent429.filter((x) => now - x < 10_000);
      S.recent429.push(now);
      if (S.recent429.length > LOCKOUT_429S) { S.lockedUntil = now + LOCKOUT_MS; S.lockouts++; S.recent429 = []; }
      return err(res, 429, 'rate_limited', { bucket }, { ...t.headers, 'Retry-After': String(t.retryAfter) });
    }
    if (S.inflight >= MAX_INFLIGHT) return err(res, 503, 'too_many_concurrent', {}, t.headers);

    // Request is admitted: it holds a concurrency slot until it finishes or the client goes away.
    S.inflight++; S.maxInflight = Math.max(S.maxInflight, S.inflight);
    let released = false;
    const release = () => { if (!released) { released = true; S.inflight--; } };
    res.on('close', release);

    const body = kind === 'events' ? null : await readJson(req);
    if (kind !== 'events' && body === undefined) { release(); return err(res, 400, 'invalid_json', {}, t.headers); }

    const r = S.rand();
    const brown = inBrownout(Date.now());
    if (!brown && r < 0.003) { // hang: never respond, drop after 30 s
      setTimeout(() => { release(); res.destroy(); }, 30_000);
      return;
    }
    setTimeout(() => {
      if (res.destroyed) return release();
      if (brown && S.rand() < 0.25) { release(); return err(res, 503, 'service_unavailable', {}, t.headers); }
      if (!brown && r < 0.023) { release(); return err(res, 500, 'internal_error', {}, t.headers); }
      if (!brown && r < 0.025) { // corrupt body: a 200 with truncated JSON; nothing counts as delivered
        release();
        S.responses[200] = (S.responses[200] || 0) + 1;
        res.writeHead(200, { 'Content-Type': 'application/json', ...t.headers });
        return res.end(kind === 'events' ? '{"shipment_id":"' + m[1] + '","events":[{"event_id":"' : '{"results":[{"index":0,"tracking_n');
      }
      const out = kind === 'lookup' ? handleLookup(body)
        : kind === 'events' ? handleEvents(decodeURIComponent(m[1]), url.searchParams.get('cursor'))
        : handleValidate(body);
      release();
      send(res, out.code, out.body, t.headers);
    }, latency(now));
  });

  server.keepAliveTimeout = 65_000;
  server.listen(port, () => console.log(`parcelo-mock listening on :${port} (seed=${seed}, brownout=${brownout})`));
  return server;
}

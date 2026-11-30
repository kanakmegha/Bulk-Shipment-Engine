// Deterministic Parcelo dataset. Everything is derived from (seed, key) hashes,
// so the mock never needs to store shipments.

export function hash32(str) {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  h ^= h >>> 16; h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13; h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

export function rng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const H = (seed, ...parts) => hash32(String(seed) + '|' + parts.join('|'));

const CARRIERS = ['UPS', 'FedEx', 'USPS', 'DHL', 'OnTrac', 'LaserShip'];
const CITIES = [
  ['New York', 'NY'], ['Los Angeles', 'CA'], ['Chicago', 'IL'], ['Houston', 'TX'], ['Phoenix', 'AZ'],
  ['Philadelphia', 'PA'], ['San Antonio', 'TX'], ['San Diego', 'CA'], ['Dallas', 'TX'], ['Austin', 'TX'],
  ['Jacksonville', 'FL'], ['Columbus', 'OH'], ['Charlotte', 'NC'], ['Indianapolis', 'IN'], ['Seattle', 'WA'],
  ['Denver', 'CO'], ['Nashville', 'TN'], ['Portland', 'OR'], ['Memphis', 'TN'], ['Louisville', 'KY'],
  ['Atlanta', 'GA'], ['Miami', 'FL'], ['Minneapolis', 'MN'], ['Kansas City', 'MO'], ['Salt Lake City', 'UT'],
];
const STREETS = ['Oak', 'Maple', 'Cedar', 'Pine', 'Elm', 'Washington', 'Lake', 'Hill', 'Park', 'Main',
  'Sunset', 'River', 'Highland', 'Spring', 'Church', 'Franklin', 'Jackson', 'Lincoln', 'Madison', 'Union'];
const SUFFIX = ['St', 'Ave', 'Blvd', 'Rd', 'Ln', 'Dr', 'Ct', 'Way'];
const MID_EVENTS = ['Arrived at facility', 'Departed facility', 'In transit', 'Arrived at hub', 'Processed at sort center'];
const ADDRESS_POOL = 7200;
const BASE_TIME = Date.UTC(2026, 10, 1, 8, 0, 0); // 2026-11-01T08:00:00Z

export const TN_RE = /^PX\d{10}$/;
export const normalizeTracking = (raw) => String(raw ?? '').trim().toUpperCase().replace(/[\s-]+/g, '');
export const normalizeAddress = (a) =>
  [a?.line1, a?.city, a?.postal_code, a?.country].map((x) => String(x ?? '').trim().toLowerCase().replace(/\s+/g, ' ')).join('|');

export function trackingNumber(seed, i) {
  const a = H(seed, 'tn-a', i) % 100000;
  const b = H(seed, 'tn-b', i) % 100000;
  return 'PX' + String(a).padStart(5, '0') + String(b).padStart(5, '0');
}

export const shipmentId = (tn) => 'shp_' + tn.slice(2);
export const tnFromShipmentId = (id) => (/^shp_\d{10}$/.test(id) ? 'PX' + id.slice(4) : null);

function address(seed, k) {
  const [city, state] = CITIES[H(seed, 'acity', k) % CITIES.length];
  return {
    line1: `${100 + (H(seed, 'anum', k) % 9800)} ${STREETS[H(seed, 'ast', k) % STREETS.length]} ${SUFFIX[H(seed, 'asfx', k) % SUFFIX.length]}`,
    city,
    postal_code: String(10000 + (H(seed, 'azip', k) % 89999)),
    country: 'US',
    _state: state,
  };
}

// Returns null when Parcelo has no such shipment (about 1% of valid numbers).
export function shipment(seed, tn) {
  if (!TN_RE.test(tn)) return null;
  if (H(seed, 'exists', tn) % 100 === 7) return null;
  const roll = H(seed, 'status', tn) % 100;
  const status = roll < 40 ? 'delivered' : roll < 70 ? 'in_transit' : roll < 82 ? 'out_for_delivery' : roll < 92 ? 'label_created' : 'exception';
  const [ocity, ostate] = CITIES[H(seed, 'origin', tn) % CITIES.length];
  const addr = address(seed, H(seed, 'addr', tn) % ADDRESS_POOL);
  // Same address, different formatting: dedup needs normalisation.
  const v = H(seed, 'addrvar', tn) % 3;
  const fmt = (s) => (v === 1 ? s.toUpperCase() : v === 2 ? ' ' + s.replace(' ', '  ') + ' ' : s);
  return {
    id: shipmentId(tn),
    tracking_number: tn,
    carrier: CARRIERS[H(seed, 'carrier', tn) % CARRIERS.length],
    status,
    origin: { city: ocity, state: ostate, country: 'US' },
    destination: { line1: fmt(addr.line1), city: fmt(addr.city), postal_code: addr.postal_code, country: 'US' },
    event_count: status === 'label_created' ? 1 : 2 + (H(seed, 'evcount', tn) % 119),
  };
}

export function event(seed, s, idx) {
  const tn = s.tracking_number;
  const base = BASE_TIME + (H(seed, 'base', tn) % (20 * 86400)) * 1000;
  const t = base + idx * 3 * 3600 * 1000 + (H(seed, 'jit', tn, idx) % 3600) * 1000;
  const last = idx === s.event_count - 1;
  let description;
  if (idx === 0) description = 'Label created';
  else if (last && s.status === 'delivered') description = 'Delivered';
  else if (last && s.status === 'exception') description = 'Delivery exception';
  else if (last && s.status === 'out_for_delivery') description = 'Out for delivery';
  else description = MID_EVENTS[H(seed, 'evd', tn, idx) % MID_EVENTS.length];
  const [city, state] = CITIES[H(seed, 'loc', tn, idx) % CITIES.length];
  return {
    event_id: `${s.id}_e${idx}`,
    occurred_at: new Date(t).toISOString().replace('.000Z', 'Z'),
    description,
    location: `${city}, ${state}`,
  };
}

export function validateAddress(seed, a) {
  const norm = normalizeAddress(a);
  const roll = H(seed, 'valid', norm) % 100;
  const clean = {
    line1: String(a?.line1 ?? '').trim().replace(/\s+/g, ' '),
    city: String(a?.city ?? '').trim().replace(/\s+/g, ' '),
    postal_code: String(a?.postal_code ?? '').trim(),
    country: String(a?.country ?? '').trim().toUpperCase(),
  };
  if (roll < 80) return { status: 'valid', normalized: clean };
  if (roll < 93) return { status: 'corrected', normalized: { ...clean, postal_code: clean.postal_code + '-' + String(1000 + (H(seed, 'zip4', norm) % 8999)) } };
  return { status: 'invalid', normalized: null };
}

// ---------- CSV datasets ----------

function variant(r, tn) {
  const k = Math.floor(r() * 4);
  if (k === 0) return tn.toLowerCase();
  if (k === 1) return `${tn.slice(0, 2)} ${tn.slice(2, 7)} ${tn.slice(7)}`;
  if (k === 2) return `${tn.slice(0, 2)}-${tn.slice(2)}`;
  return ` ${tn} `;
}
const MALFORMED = (r, i) => {
  const k = Math.floor(r() * 4);
  const d = String(Math.floor(r() * 1e9)).padStart(9, '0');
  return [`PX${d.slice(0, 5)}`, `QX${d}0`, `PX${d}00`, `PX12345ABCDE`][k] + (k === 3 ? '' : '');
};

function buildRows({ seed, uniques, dupes, malformed, blanks, tag }) {
  const r = rng(hash32(`${seed}|shuffle|${tag}`));
  const rows = uniques.map((tn) => tn);
  for (let i = 0; i < dupes; i++) rows.push(variant(r, uniques[Math.floor(r() * uniques.length)]));
  for (let i = 0; i < malformed; i++) rows.push(MALFORMED(r, i));
  const withOrder = rows.map((tn) => [tn, r() < 0.2 ? '' : 'ORD-' + String(Math.floor(r() * 1e8)).padStart(8, '0')]);
  for (let i = withOrder.length - 1; i > 0; i--) {
    const j = Math.floor(r() * (i + 1));
    [withOrder[i], withOrder[j]] = [withOrder[j], withOrder[i]];
  }
  const lines = withOrder.map(([tn, o]) => `${tn},${o}`);
  for (let i = 0; i < blanks; i++) lines.splice(Math.floor(r() * lines.length), 0, '');
  return '﻿' + 'tracking_number,order_id\r\n' + lines.join('\r\n') + '\r\n';
}

const range = (from, n) => Array.from({ length: n }, (_, i) => from + i);

export function datasetUniques(seed, file, rows) {
  if (file === 'load') return range(0, 9000).map((i) => trackingNumber(seed, i));
  if (file === 'small') {
    const r = rng(hash32(`${seed}|small-overlap`));
    const overlap = new Set();
    while (overlap.size < 50) overlap.add(Math.floor(r() * 9000));
    return [...[...overlap].map((i) => trackingNumber(seed, i)), ...range(100000, 145).map((i) => trackingNumber(seed, i))];
  }
  const n = Math.max(1, Math.round(rows * 0.9));
  return range(200000, n).map((i) => trackingNumber(seed, i));
}

export function generateCsv(seed, { file, rows } = {}) {
  if (file === 'load') return buildRows({ seed, uniques: datasetUniques(seed, 'load'), dupes: 900, malformed: 100, blanks: 40, tag: 'load' });
  if (file === 'small') return buildRows({ seed, uniques: datasetUniques(seed, 'small'), dupes: 3, malformed: 2, blanks: 2, tag: 'small' });
  const n = Number(rows);
  if (!Number.isInteger(n) || n < 1) throw new Error('--rows must be a positive integer');
  const uniques = datasetUniques(seed, 'custom', n);
  const rest = n - uniques.length;
  const malformed = Math.min(rest, Math.round(n * 0.01));
  return buildRows({ seed, uniques, dupes: rest - malformed, malformed, blanks: Math.round(n * 0.004), tag: 'custom' + n });
}

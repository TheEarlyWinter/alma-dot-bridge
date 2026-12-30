// Small pure helpers. No I/O, no content handling.

export function fnv1aHex(input) {
  let hash = 0x811c9dc5;
  const s = String(input);
  for (let i = 0; i < s.length; i++) {
    hash ^= s.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, "0");
}

export function toMs(value, fallback = Date.now()) {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (value instanceof Date) return value.getTime();
  if (typeof value === "string") {
    const n = Date.parse(value);
    if (Number.isFinite(n)) return n;
  }
  return fallback;
}

export function toISO(value, fallback = Date.now()) {
  return new Date(toMs(value, fallback)).toISOString();
}

export function cleanId(value, field) {
  if (typeof value !== "string") throw new TypeError(`${field} must be a string`);
  const v = value.trim();
  if (!v) throw new TypeError(`${field} must not be empty`);
  if (v.length > 256) throw new TypeError(`${field} is too long`);
  if (/[\u0000-\u001f\u007f]/.test(v)) throw new TypeError(`${field} contains control characters`);
  return v;
}

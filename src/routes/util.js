/**
 * Shared helpers for the route modules.
 */

/**
 * Express middleware for routes that take a JSON object body.
 * Express 5 leaves req.body undefined when no body is sent (or it is not JSON),
 * so reject that here instead of letting the handler throw a 500.
 */
export function requireJsonBody(req, res, next) {
  const body = req.body;
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    return res.status(400).json({ error: "JSON object body required" });
  }
  next();
}

/**
 * Look up one document by key.
 * OrbitDB Documents `get(key)` resolves to a single `{ key, value, hash }`
 * entry, or undefined when the key does not exist.
 * @returns {Promise<object|undefined>} the stored document value
 */
export async function getValue(db, key) {
  const entry = await db.get(key);
  return entry ? entry.value : undefined;
}

/**
 * Registry heartbeats (the same station re-registering every minute) used to append a new
 * log entry each time. OrbitDB never deletes log entries, so that grew every node's
 * storage by about 80 MB a day and made every read replay a longer log. A registration
 * that changes nothing but `updated_at` is now skipped until the stored one is this old.
 * It must stay well under NODE_TTL_DAYS, which prunes entries by `updated_at`.
 */
const HEARTBEAT_COALESCE_MS = parseInt(process.env.HEARTBEAT_COALESCE_MINUTES || "60", 10) * 60 * 1000;

function sameContent(a, b) {
  const strip = ({ updated_at, ...rest }) => rest;
  const canon = (v) =>
    Array.isArray(v) ? v.map(canon)
    : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, canon(v[k])]))
    : v;
  return JSON.stringify(canon(strip(a))) === JSON.stringify(canon(strip(b)));
}

/**
 * Put a registry document unless it only repeats what is stored and the stored copy is
 * recent. @returns {Promise<boolean>} true if written, false if skipped as unchanged.
 */
export async function putUnlessUnchanged(db, doc) {
  const existing = await getValue(db, doc._id);
  if (existing && sameContent(existing, doc)) {
    const age = Date.now() - new Date(existing.updated_at).getTime();
    if (age >= 0 && age < HEARTBEAT_COALESCE_MS) return false;
  }
  await db.put(doc);
  return true;
}

const Fleet = require("../model/fleet");
const Onwing = require("../model/aircraftOnwing");
const Reset = require("../model/maintenanceReset");
const Movement = require("../model/rotableMovementSchema");
const norm = (value) => String(value ?? "").trim().toUpperCase().replace(/^0+(?=\d+$)/, "");
const day = (value) => new Date(value).toISOString().slice(0, 10);
const partKey = (pn, sn) => JSON.stringify([String(pn ?? "").trim().toUpperCase(), norm(sn)]);
const append = (map, key, value) => {
  if (!map.has(key)) map.set(key, []);
  map.get(key).push(value);
};
const validDate = value => value && Number.isFinite(new Date(value).getTime());
function latestOnDate(rows, target, key = "date") {
  let low = 0, high = rows?.length || 0;
  while (low < high) {
    const mid = Math.floor((low + high) / 2);
    if (rows[mid][key] <= target) low = mid + 1;
    else high = mid;
  }
  return rows?.[low - 1];
}
function buildOwnershipCache({ fleet = [], onwings = [], resets = [], movements = [] }) {
  const eventsBySn = new Map();
  const eventsByPart = new Map(), resetsBySn = new Map(), resetsByPart = new Map();
  const partNumbersBySn = new Map(), slots = new Map(), wingsByMsn = new Map(), hostsByWingSerial = new Map();
  const aircraftMsns = new Set(fleet.filter(row => !row.category || row.category === "Aircraft").map(row => norm(row.sn)).filter(Boolean));
  const identifyPart = (pn, sn) => {
    if (!String(pn ?? "").trim()) return;
    if (!partNumbersBySn.has(sn)) partNumbersBySn.set(sn, new Set());
    partNumbersBySn.get(sn).add(partKey(pn, sn));
  };
  const chronological = (a, b) => new Date(a.date) - new Date(b.date)
    || new Date(a.createdAt || 0) - new Date(b.createdAt || 0)
    || String(a._id || "").localeCompare(String(b._id || ""));
  for (const row of [...resets].filter(row => validDate(row.date)).sort(chronological)) {
    const sn = norm(row.snBn);
    if (!sn) continue;
    const reset = { ...row, date: day(row.date) };
    append(resetsBySn, sn, reset);
    append(resetsByPart, partKey(row.pn, sn), reset);
    identifyPart(row.pn, sn);
  }
  for (const row of [...onwings].filter(row => validDate(row.date)).sort(chronological)) {
    const msn = norm(row.msn);
    if (!msn) continue;
    aircraftMsns.add(msn);
    const serials = [row.pos1Esn || row.eng1Esn, row.pos2Esn || row.eng2Esn, row.apun].map(norm);
    append(wingsByMsn, msn, { date: day(row.date), serials });
    for (const sn of serials.filter(Boolean)) {
      if (!hostsByWingSerial.has(sn)) hostsByWingSerial.set(sn, new Set());
      hostsByWingSerial.get(sn).add(msn);
    }
  }
  for (const row of movements) {
    if (!validDate(row.date)) continue;
    const effective = new Date(`${day(row.date)}T00:00:00Z`);
    effective.setUTCDate(effective.getUTCDate() + 1);
    const effectiveDay = day(effective);
    const position = norm(row.position);
    if (["#1", "#2", "APU"].includes(position)) {
      append(slots, JSON.stringify([norm(row.msn), position]), { row, effective: effectiveDay });
    }
    for (const [field, type] of [["removedSN", "removed"], ["installedSN", "installed"]]) {
      const sn = norm(row[field]);
      if (!sn) continue;
      const event = { row, type, effective: effectiveDay };
      append(eventsBySn, sn, event);
      append(eventsByPart, partKey(row.pn, sn), event);
      identifyPart(row.pn, sn);
    }
  }
  for (const events of [...eventsBySn.values(), ...eventsByPart.values(), ...slots.values()]) events.sort((a, b) => a.effective.localeCompare(b.effective)
    || (a.type === b.type ? 0 : a.type === "removed" ? -1 : 1)
    || chronological(a.row, b.row));
  return { fleet, onwings, resets, movements, eventsBySn, resolved: new Map(),
    eventsByPart, resetsBySn, resetsByPart, partNumbersBySn, slots, aircraftMsns, wingsByMsn, hostsByWingSerial };
}
async function loadOwnershipCache(userId) {
  const [fleet, onwings, resets, movements] = await Promise.all([
    Fleet.find({ userId }).lean(), Onwing.find({ userId }).sort({ date: -1 }).lean(),
    Reset.find({ userId }).sort({ date: -1 }).lean(), Movement.find({ userId }).lean(),
  ]);
  return buildOwnershipCache({ fleet, onwings, resets, movements });
}
function resolveFromCache({ pn, sn, date, cache }) {
  const target = day(date), original = norm(sn), identity = partKey(pn, original);
  const memo = JSON.stringify([identity, target]);
  if (cache.resolved.has(memo)) return cache.resolved.get(memo);
  const chain = [], visited = new Set();
  let current = original, rootMsn = null, status = "unresolved";
  while (current) {
    if (visited.has(current) || chain.length >= 10) {
      console.warn(`Maintenance ownership cycle/depth limit: ${[...chain, current].join(" -> ")}`);
      break;
    }
    visited.add(current); chain.push(current);
    const scoped = current === original && String(pn ?? "").trim() && cache.partNumbersBySn.has(current);
    const events = scoped ? cache.eventsByPart.get(identity) : cache.eventsBySn.get(current);
    const resets = scoped ? cache.resetsByPart.get(identity) : cache.resetsBySn.get(current);
    const event = latestOnDate(events, target, "effective");
    if (event) {
      if (event.type === "removed") { status = "spare"; break; }
      const position = norm(event.row.position);
      if (["#1", "#2", "APU"].includes(position)) {
        const latestSlot = latestOnDate(cache.slots.get(JSON.stringify([norm(event.row.msn), position])), target, "effective");
        if (latestSlot && partKey(latestSlot.row.pn, latestSlot.row.installedSN) !== partKey(event.row.pn, current)) {
          status = "spare"; break;
        }
      }
      current = norm(event.row.msn); continue;
    }
    if (cache.aircraftMsns.has(current) && (!scoped || !events?.length
      && !resets?.some(row => norm(row.msnEsn) !== current))) {
      rootMsn = current; status = "installed"; break;
    }
    const wingHosts = Array.from(cache.hostsByWingSerial.get(current) || []);
    const canUseWing = !scoped || cache.partNumbersBySn.get(current).size === 1 && (events?.length || resets?.length);
    const matchingHosts = canUseWing ? wingHosts.map(msn => ({ msn, snapshot: latestOnDate(cache.wingsByMsn.get(msn), target) }))
      .filter(({ snapshot }) => snapshot?.serials.includes(current))
      .sort((a, b) => b.snapshot.date.localeCompare(a.snapshot.date)) : [];
    if (matchingHosts.length && matchingHosts[0].snapshot.date !== matchingHosts[1]?.snapshot.date) {
      current = matchingHosts[0].msn; continue;
    }
    if (matchingHosts.length > 1) break;
    const reset = latestOnDate(resets, target);
    if (reset && norm(reset.msnEsn) && norm(reset.msnEsn) !== current) { current = norm(reset.msnEsn); continue; }
    if (reset || events?.[0]?.type === "installed" || (wingHosts.length && canUseWing)) status = "spare";
    break;
  }
  const result = { rootMsn, chain, status };
  cache.resolved.set(memo, result);
  return result;
}
async function resolveUtilisationOwner({ userId, sn, date, cache }) {
  return resolveFromCache({ sn, date, cache: cache || await loadOwnershipCache(userId) });
}

async function validateOwnershipHistory({ userId, movements, resets, deleteMovementId }) {
  const cache = await loadOwnershipCache(userId);
  const incoming = movements || [];
  const movementKey = (row) => [norm(row.msn), norm(row.pn), norm(row.position), day(row.date)].join("|");
  const history = cache.movements.filter((row) => String(row._id) !== String(deleteMovementId)
    && !incoming.some((next) => (next.id && String(next.id) === String(row._id)) || (!next.id && movementKey(next) === movementKey(row))));
  const resetHistory = cache.resets.filter((row) => !(resets || []).some((next) =>
    partKey(next.pn, next.snBn) === partKey(row.pn, row.snBn)
    && norm(next.msnEsn) === norm(row.msnEsn) && day(next.date) === day(row.date)));
  const events = [];
  for (const [index, row] of [...resetHistory, ...(resets || [])].entries()) {
    const child = norm(row.snBn), parent = norm(row.msnEsn);
    if (!child || !parent) continue;
    if (child === parent && (cache.fleet.some((asset) => norm(asset.sn) === child)
      || cache.resets.some(saved => norm(saved.snBn) === child && norm(saved.msnEsn) === child))) continue;
    events.push({ date: day(row.date), priority: -1, child, parent, type: "reset", label: `Set/Reset ${index + 1}` });
  }
  const earliestMovement = new Map();
  for (const row of [...history, ...incoming]) {
    const msn = norm(row.msn), date = day(row.date);
    if (!earliestMovement.has(msn) || date < earliestMovement.get(msn)) earliestMovement.set(msn, date);
  }
  const initialOnwings = new Map();
  for (const row of [...cache.onwings].sort((a, b) => new Date(a.date) - new Date(b.date))) {
    const msn = norm(row.msn);
    if (!initialOnwings.has(msn)) initialOnwings.set(msn, row);
  }
  for (const row of initialOnwings.values()) for (const child of [row.pos1Esn, row.pos2Esn, row.apun].map(norm).filter(Boolean)) {
    // A legacy first snapshot can be dated at the incoming engine change's
    // effective day while still containing its pre-change slot value.
    const snapshotDay = day(row.date), firstChange = earliestMovement.get(norm(row.msn));
    events.push({ date: firstChange && firstChange < snapshotDay ? firstChange : snapshotDay, priority: -2, child, parent: norm(row.msn), type: "baseline", label: "On-wing baseline" });
  }
  for (const [index, row] of [...history, ...incoming].entries()) {
    if (!row.date || Number.isNaN(new Date(row.date).getTime()) || !norm(row.msn) || !norm(row.pn) || (!norm(row.removedSN) && !norm(row.installedSN))) throw new Error(`Rotable row ${index + 1}: date, host, PN and an installed or removed SN are required.`);
    for (const [field, type, priority] of [["removedSN", "remove", 0], ["installedSN", "install", 1]]) if (norm(row[field])) {
      events.push({ date: day(row.date), priority, child: norm(row[field]), parent: norm(row.msn), type, label: `Rotable row ${index + 1}`,
        createdAt: row.createdAt, id: row._id || row.id || String(index).padStart(10, "0") });
    }
  }
  events.sort((a, b) => a.date.localeCompare(b.date) || a.priority - b.priority || new Date(a.createdAt || 0) - new Date(b.createdAt || 0) || String(a.id || "").localeCompare(String(b.id || "")));
  const parents = new Map();
  for (const event of events) {
    if (event.type === "remove") {
      if (parents.get(event.child) !== event.parent) throw new Error(`${event.label}: removed SN ${event.child} is not installed on ${event.parent}.`);
      parents.delete(event.child); continue;
    }
    if (parents.has(event.child) && parents.get(event.child) !== event.parent && event.type !== "baseline") throw new Error(`${event.label}: SN ${event.child} already has parent ${parents.get(event.child)}; remove it first.`);
    let parent = event.parent;
    const seen = new Set([event.child]);
    for (let depth = 0; parent; depth += 1) {
      if (seen.has(parent) || depth >= 10) throw new Error(`${event.label}: ownership cycle/depth limit for SN ${event.child}.`);
      seen.add(parent); parent = parents.get(parent);
    }
    parents.set(event.child, event.parent);
  }
}
module.exports = { buildOwnershipCache, loadOwnershipCache, resolveFromCache, resolveUtilisationOwner, validateOwnershipHistory, partKey };

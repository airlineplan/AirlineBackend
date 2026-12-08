const fs = require("node:fs");
const mongoose = require("mongoose");
const Data = require("../model/dataSchema");
const Sector = require("../model/sectorSchema");
const Flight = require("../model/flight");
const { loadStations, PLANNED_FILTER, prepareSchedule } = require("../services/plannedSchedule");
const { dateKey, formatMinutes, parseBlock, parseClock, scheduleTimingFields } = require("../utils/scheduleTimes");

const models = { network: Data, sector: Sector, flight: Flight };
const equivalent = (left, right) => JSON.stringify(left ?? null) === JSON.stringify(right ?? null);

function repairGroup(network, sectors, flights, stations) {
  const group = { networkId: String(network._id), flight: network.flight, status: "eligible", changes: [], warnings: [] };
  const warn = (message) => {
    group.status = "review-required";
    group.warnings.push(message);
  };
  let plan;
  try {
    plan = prepareSchedule(network, stations);
  } catch (error) {
    warn(error.message);
    return group;
  }
  const naive = formatMinutes((parseClock(network.std) + parseBlock(network.bt)) % 1440);
  if (network.sta !== plan.first.sta && network.sta !== naive) {
    warn("Saved network STA differs from both the corrected STA and the old unadjusted calculation.");
  }
  const dates = new Map(plan.occurrences.map((row) => [dateKey(row.date), row]));
  const covered = new Set();

  function compare(kind, row, fields) {
    if (row.staOverride || row.manualStaOverride ||
        (row.arrivalDayOffset != null && row.arrivalDayOffset !== fields.arrivalDayOffset)) {
      warn(`${kind} ${row._id} may have an explicit override or a different prior time-zone configuration.`);
    }
    const before = {};
    const after = {};
    for (const [key, value] of Object.entries(fields)) {
      if (equivalent(value, row[key])) continue;
      before[key] = row[key] ?? null;
      after[key] = value;
    }
    if (Object.keys(after).length) group.changes.push({ kind, id: String(row._id), before, after });
  }

  compare("network", network, scheduleTimingFields(plan.first));
  for (const sector of sectors) {
    if (![network.sta, plan.first.sta].includes(sector.sta)) warn(`Sector ${sector._id} has an independent STA.`);
    compare("sector", sector, { sta: plan.first.sta, arrivalDayOffset: plan.first.arrivalDayOffset });
  }
  for (const flight of flights) {
    const day = dateKey(flight.date);
    const occurrence = dates.get(day);
    if (!occurrence || covered.has(day) || ["flight", "depStn", "arrStn", "std", "bt"].some(
      (field) => flight[field] !== network[field]
    )) {
      warn(`Flight instance ${flight._id} does not uniquely match the network schedule.`);
      continue;
    }
    covered.add(day);
    if (![network.sta, naive, occurrence.sta].includes(flight.sta)) {
      warn(`Flight instance ${flight._id} has an independent STA.`);
    }
    compare("flight", flight, scheduleTimingFields(occurrence));
  }
  if (covered.size !== dates.size) warn(`${dates.size - covered.size} scheduled occurrences are missing or do not match.`);
  if (sectors.length !== 1) warn(`Expected one linked sector, found ${sectors.length}.`);
  if (group.status === "eligible" && !group.changes.length) group.status = "current";
  return group;
}

function groupByNetwork(rows) {
  const result = new Map();
  for (const row of rows) {
    const networkId = String(row.networkId);
    if (!result.has(networkId)) result.set(networkId, []);
    result.get(networkId).push(row);
  }
  return result;
}

async function audit(userId) {
  const [networks, sectors, flights, stations] = await Promise.all([
    Data.find({ userId }).lean(),
    Sector.find({ userId, networkId: { $type: "string" } }).lean(),
    Flight.find({ userId, networkId: { $type: "string" }, category: PLANNED_FILTER }).lean(),
    loadStations(userId),
  ]);
  const sectorsByNetwork = groupByNetwork(sectors);
  const flightsByNetwork = groupByNetwork(flights);
  const groups = networks.map((row) => repairGroup(
    row, sectorsByNetwork.get(String(row._id)) ?? [], flightsByNetwork.get(String(row._id)) ?? [], stations
  ));
  const knownNetworks = new Set(groups.map((group) => group.networkId));
  for (const [networkId, rows] of flightsByNetwork) {
    if (!knownNetworks.has(networkId)) {
      groups.push({ networkId, status: "review-required", changes: [], warnings: [`${rows.length} flights have no linked network record.`] });
    }
  }
  return groups;
}

async function applyChanges(userId, groups, reverse = false) {
  const session = await mongoose.startSession();
  try {
    await session.withTransaction(async () => {
      for (const group of groups) {
        for (const change of group.changes) {
          const model = models[change.kind];
          const before = reverse ? change.after : change.before;
          const after = reverse ? change.before : change.after;
          // Model casting restores ISO timestamps when replaying the JSON backup.
          const scope = { _id: change.id, userId, ...(change.kind === "flight" ? { category: PLANNED_FILTER } : {}) };
          if (await model.exists({ ...scope, ...after }).session(session)) continue;
          const set = Object.fromEntries(Object.entries(after).filter(([, value]) => value !== null));
          const unset = Object.fromEntries(Object.entries(after).filter(([, value]) => value === null).map(([key]) => [key, 1]));
          const result = await model.updateOne({ ...scope, ...before }, { $set: set, $unset: unset }, { session });
          if (result.matchedCount !== 1) throw new Error(`Concurrent change detected for ${change.kind} ${change.id}. No changes committed.`);
        }
      }
    });
  } finally {
    await session.endSession();
  }
}

async function main() {
  const { values: args } = require("node:util").parseArgs({ options: {
    "user-id": { type: "string" },
    "network-id": { type: "string", multiple: true },
    "dry-run": { type: "boolean" },
    apply: { type: "boolean" },
    backup: { type: "string" },
    rollback: { type: "string" },
  } });
  const userId = args["user-id"];
  if (!userId || !process.env.SCHEDULE_REPAIR_MONGO_URI) {
    throw new Error("Supply --user-id and set SCHEDULE_REPAIR_MONGO_URI to the explicitly selected database.");
  }
  if ([args.apply, Boolean(args.rollback), args["dry-run"]].filter(Boolean).length > 1) {
    throw new Error("Choose one of --dry-run, --apply or --rollback.");
  }
  if (args.apply && (!args["network-id"]?.length || !args.backup)) {
    throw new Error("--apply requires each reviewed --network-id and a new --backup file.");
  }
  await mongoose.connect(process.env.SCHEDULE_REPAIR_MONGO_URI, { autoIndex: false });
  try {
    if (args.rollback) {
      const backup = JSON.parse(fs.readFileSync(args.rollback, "utf8"));
      if (backup.version !== 1 || backup.userId !== userId || backup.database !== mongoose.connection.name) {
        throw new Error("Backup version, database or user scope does not match.");
      }
      await applyChanges(userId, backup.groups, true);
      return;
    }
    const groups = await audit(userId);
    const selected = args["network-id"]?.length
      ? groups.filter((group) => args["network-id"].includes(group.networkId))
      : groups;
    console.log(JSON.stringify(selected, null, 2));
    if (args.apply) {
      if (selected.length !== new Set(args["network-id"]).size || selected.some((group) => group.status === "review-required")) {
        throw new Error("Every selected network must exist and be eligible. Review flagged records individually.");
      }
      fs.writeFileSync(args.backup, JSON.stringify({
        version: 1, userId, database: mongoose.connection.name, groups: selected,
      }, null, 2), { flag: "wx" });
      await applyChanges(userId, selected);
    }
  } finally {
    await mongoose.disconnect();
  }
}

module.exports = { repairGroup, applyChanges };
if (require.main === module) {
  main().catch((error) => {
    // Driver errors can include the connection string. Keep credentials out of the terminal.
    const safeMessage = String(error.message).replace(/mongodb(?:\+srv)?:\/\/[^\s]+/gi, "[MongoDB URI]");
    console.error(safeMessage);
    process.exitCode = 1;
  });
}

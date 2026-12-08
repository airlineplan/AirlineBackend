const Station = require("../model/stationSchema");
const Flight = require("../model/flight");
const mongoose = require("mongoose");
const { CATEGORIES } = require("../utils/flightCategory");
const { timeStrToMinutes } = require("../utils/calculateFlightHours");
const { flightTrafficMetrics } = require("../utils/trafficMetrics");
const {
  ScheduleValidationError, dateKey, formatMinutes, normalizeStationCode, parseBlock, parseClock,
  planSchedule, scheduleTimingFields, stationZone,
} = require("../utils/scheduleTimes");

const PLANNED_FILTER = { $nin: [CATEGORIES.ACTUAL, CATEGORIES.INVOICED] };
const TIMING_INPUTS = ["depStn", "arrStn", "std", "bt", "effFromDt", "effToDt", "dow"];
const OCCURRENCE_LIMIT = Number(process.env.FLIGHT_LIMIT) || 100_000;

function scheduleIdentity(row) {
  return JSON.stringify([
    String(row.flight ?? "").trim().toUpperCase(),
    normalizeStationCode(row.depStn), normalizeStationCode(row.arrStn),
    parseClock(row.std), parseBlock(row.bt), String(row.variant ?? "").trim().toUpperCase(),
    dateKey(row.effFromDt), dateKey(row.effToDt),
    [...String(row.dow ?? "").trim()].sort().join(""),
  ]);
}

function indexStations(rows) {
  const stations = new Map();
  for (const row of rows) {
    const code = normalizeStationCode(row.stationName);
    const current = stations.get(code);
    if (!current) {
      stations.set(code, row);
    } else if (["ianaTimeZone", "stdtz", "dsttz", "nextDSTStart", "nextDSTEnd"].some(
      (field) => String(current[field] ?? "").trim().toUpperCase() !== String(row[field] ?? "").trim().toUpperCase()
    )) {
      stations.set(code, { stationName: code, conflictingTimeZones: true });
    }
  }
  return stations;
}

async function loadStations(userId, session) {
  return indexStations(await Station.find({ userId }).session(session || null).lean());
}

async function runPlannedWrites(callback) {
  const hello = await mongoose.connection.db.admin().command({ hello: 1 });
  if (!hello.setName && hello.msg !== "isdbgrid") return callback();
  const session = await mongoose.startSession();
  try {
    let result;
    await session.withTransaction(async () => { result = await callback(session); });
    return result;
  } finally {
    await session.endSession();
  }
}

function prepareSchedule(input, stations, submitted = {}, { timingOnly = false } = {}) {
  const schedule = {
    ...input,
    depStn: normalizeStationCode(input.depStn),
    arrStn: normalizeStationCode(input.arrStn),
    flight: String(input.flight ?? "").trim(),
    variant: String(input.variant ?? "").trim(),
    dow: String(input.dow ?? "").trim(),
  };
  if (!timingOnly && !/^[a-z0-9 ]{1,8}$/i.test(schedule.flight)) {
    throw new ScheduleValidationError("Enter a flight number of up to 8 alphanumeric characters.", "flight");
  }
  if (!timingOnly && !schedule.variant) {
    throw new ScheduleValidationError("Enter an aircraft variant.", "variant");
  }

  const getStation = (field) => {
    const code = schedule[field];
    if (!/^[A-Z0-9]{1,4}$/.test(code)) {
      throw new ScheduleValidationError(`Enter a valid ${field === "depStn" ? "departure" : "arrival"} station code.`, field);
    }
    const station = stations.get(code);
    if (station?.conflictingTimeZones) throw new ScheduleValidationError(`Station ${code} has conflicting time-zone configurations.`, field);
    return station;
  };
  const departure = getStation("depStn");
  const arrival = getStation("arrStn");
  const departureZone = stationZone(departure, schedule.depStn, "depStn");
  const arrivalZone = stationZone(arrival, schedule.arrStn, "arrStn");
  const plan = planSchedule(schedule, departureZone, arrivalZone, submitted, OCCURRENCE_LIMIT);
  const block = parseBlock(schedule.bt);
  const flying = Math.max(0, block - timeStrToMinutes(departure.avgTaxiOutTime) - timeStrToMinutes(arrival.avgTaxiInTime));
  return {
    ...plan,
    schedule,
    stations: [departure, arrival],
    fields: {
      depStn: schedule.depStn,
      arrStn: schedule.arrStn,
      std: formatMinutes(parseClock(schedule.std)),
      bt: formatMinutes(block),
      dow: schedule.dow,
      ...(!timingOnly ? { scheduleKey: scheduleIdentity(schedule) } : {}),
      ...scheduleTimingFields(plan.first),
    },
    hours: { bh: block / 60, fh: flying / 60, ft: formatMinutes(flying) },
  };
}

function buildPlannedFlight(doc, occurrence, hours) {
  const traffic = flightTrafficMetrics(doc);
  const cargoCap = Number(doc.CargoCapT) || 0;
  const cargo = cargoCap * (Number(doc.cargoLF) || 0) / 100;
  return {
    ...traffic,
    ...hours,
    ...occurrence,
    category: CATEGORIES.PLANNED,
    flight: doc.flight,
    depStn: doc.depStn,
    std: doc.std,
    bt: doc.bt,
    arrStn: doc.arrStn,
    sector: `${doc.depStn}-${doc.arrStn}`,
    variant: doc.variant,
    acftType: doc.acftType || doc.variant,
    paxLF: Number(doc.paxLF) || 0,
    CargoCapT: cargoCap,
    CargoT: cargo,
    cargoAtk: traffic.dist === null ? null : cargoCap * traffic.dist,
    cargoRtk: traffic.dist === null ? null : cargo * traffic.dist,
    domIntl: String(doc.domINTL ?? "").toLowerCase(),
    userId: doc.userId,
    networkId: String(doc.networkId ?? doc._id),
    sectorId: doc.sectorId,
    rotationNumber: doc.rotationNumber,
    addedByRotation: doc.addedByRotation,
    effFromDt: doc.effFromDt,
    effToDt: doc.effToDt,
    dow: doc.dow,
    isComplete: true,
    ...Object.fromEntries(["userTag1", "userTag2", "remarks1", "remarks2", "sourceSerialNo", "beyond1", "beyond2", "behind1", "behind2"]
      .map((field) => [field, doc[field]])),
  };
}

async function writePlannedFlights(rows, { session } = {}) {
  const options = { ordered: false, session };
  for (let index = 0; index < rows.length; index += 1000) {
    await Flight.bulkWrite(rows.slice(index, index + 1000).map((row) => ({
      updateOne: {
        filter: { userId: row.userId, networkId: row.networkId, date: row.date, flight: row.flight, category: PLANNED_FILTER },
        update: { $setOnInsert: row },
        upsert: true,
      },
    })), options);
  }
}

module.exports = { buildPlannedFlight, indexStations, loadStations, PLANNED_FILTER, prepareSchedule, runPlannedWrites, scheduleIdentity, TIMING_INPUTS, writePlannedFlights };

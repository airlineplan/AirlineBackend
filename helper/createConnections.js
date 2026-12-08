/**
 * createConnections.js — builds beyond/behind connections for a user's flights.
 *
 * Key features:
 * 1. Loads the user's flights once and evaluates each flight's connection
 *    window against UTC departures indexed by station and traffic type,
 *    instead of issuing one or two MongoDB queries per flight.
 * 2. Writes connections and flight flags in chunked bulk operations.
 * 3. A per-user ConnectionJob row acts as a lock, so repeated or concurrent
 *    requests (from any instance) join the running build instead of deleting
 *    its output midway.
 * 4. Requests wait up to CONNECTION_JOB_WAIT_MS for the build; longer builds
 *    return 202 and clients poll /createConnections/status, so large schedules
 *    no longer hit the load balancer's idle timeout.
 */

const mongoose = require('mongoose');

const { loadStations } = require('../services/plannedSchedule');
const { calculateOccurrence, normalizeStationCode, parseClock, stationZone } = require('../utils/scheduleTimes');
const Flights = require('../model/flight');
const Connections = require('../model/connectionSchema');
const ConnectionJob = require('../model/connectionJob');

/* ─────────────────────────────────────────────
   CONFIGURATION
──────────────────────────────────────────── */

const WRITE_CHUNK_SIZE = 5000;
const YIELD_EVERY_FLIGHTS = 1000;
const JOB_STALE_MS = 60 * 60 * 1000;
const STATUS_POLL_MS = 1000;

const getJobWaitMs = () => {
  const configured = Number(process.env.CONNECTION_JOB_WAIT_MS);
  return Number.isFinite(configured) && configured >= 0 ? configured : 45000;
};

const sleep = (ms) => new Promise((resolve) => {
  const timer = setTimeout(resolve, ms);
  if (typeof timer.unref === 'function') timer.unref();
});

const yieldToEventLoop = () => new Promise((resolve) => setImmediate(resolve));

/* ─────────────────────────────────────────────
   IN-MEMORY QUERY EVALUATION
──────────────────────────────────────────── */

const MINUTE = 60_000;
const trafficType = (value) => String(value ?? "").toLowerCase().includes("intl") ? "intl" : "dom";
const connectionRules = {
  "dom-dom": ["ddMinCT", "ddMaxCT"],
  "dom-intl": ["dInMinCT", "dInMaxCT"],
  "intl-dom": ["inDMinCT", "inDMaxCT"],
  "intl-intl": ["inInMinDT", "inInMaxDT"],
};

function firstDepartureAtOrAfter(rows, time) {
  let low = 0;
  let high = rows.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    if (rows[middle].departure < time) low = middle + 1;
    else high = middle;
  }
  return low;
}

function indexConnectionFlights(flights, stations) {
  const flightsByStation = new Map();
  const scheduledFlights = [];
  let skippedFlights = 0;
  for (const flight of flights) {
    const depStn = normalizeStationCode(flight.depStn);
    const arrStn = normalizeStationCode(flight.arrStn);
    try {
      const departureStation = stations.get(depStn);
      const arrivalStation = stations.get(arrStn);
      if (departureStation?.conflictingTimeZones || arrivalStation?.conflictingTimeZones) {
        skippedFlights++;
        continue;
      }
      const timing = flight.departureUtc && flight.arrivalUtc
        ? flight
        : calculateOccurrence(flight, stationZone(departureStation, depStn), stationZone(arrivalStation, arrStn));
      const item = {
        flight, depStn, arrStn, arrivalStation, type: trafficType(flight.domIntl),
        departure: timing.departureUtc.getTime(), arrival: timing.arrivalUtc.getTime(),
      };
      if (!Number.isFinite(item.departure) || !Number.isFinite(item.arrival) || !arrivalStation) {
        skippedFlights++;
        continue;
      }
      scheduledFlights.push(item);
      const key = `${depStn}:${item.type}`;
      if (!flightsByStation.has(key)) flightsByStation.set(key, []);
      flightsByStation.get(key).push(item);
    } catch (error) {
      if (error.name !== "ScheduleValidationError") throw error;
      skippedFlights++;
    }
  }
  for (const rows of flightsByStation.values()) rows.sort((left, right) => left.departure - right.departure);
  return { flightsByStation, scheduledFlights, skippedFlights };
}

function findConnectionsAtArrival(item, flightsByStation) {
  const matches = [];
  for (const type of ["dom", "intl"]) {
    const [minField, maxField] = connectionRules[`${item.type}-${type}`];
    const min = parseClock(item.arrivalStation[minField]);
    const max = parseClock(item.arrivalStation[maxField]);
    const rows = flightsByStation.get(`${item.arrStn}:${type}`) || [];
    if (min === null || max === null || min > max || !rows.length) continue;
    const end = item.arrival + max * MINUTE;
    for (let index = firstDepartureAtOrAfter(rows, item.arrival + min * MINUTE); index < rows.length; index++) {
      const candidate = rows[index];
      if (candidate.departure > end) break;
      if (candidate.arrStn !== item.depStn && String(candidate.flight._id) !== String(item.flight._id)) matches.push(candidate.flight._id);
    }
  }
  return matches;
}

async function insertConnectionsChunk(entries) {
  if (entries.length === 0) return;
  // Rows are plain strings built above, so skip Mongoose hydration/validation.
  await Connections.insertMany(entries, { ordered: false, lean: true });
}

async function setFlightFlag(ids, field) {
  for (let i = 0; i < ids.length; i += WRITE_CHUNK_SIZE) {
    await Flights.updateMany(
      { _id: { $in: ids.slice(i, i + WRITE_CHUNK_SIZE) } },
      { $set: { [field]: true } }
    );
  }
}

async function buildConnectionsForUser(userId) {
  const [stations, flights] = await Promise.all([
    loadStations(userId),
    Flights.find({ userId }, "depStn arrStn std bt date domIntl userId departureUtc arrivalUtc").lean(),
  ]);
  const { scheduledFlights, flightsByStation, skippedFlights } = indexConnectionFlights(flights, stations);

  await Promise.all([
    Connections.deleteMany({ userId }),
    Flights.updateMany({ userId }, { $set: { beyondODs: false, behindODs: false } }),
  ]);

  let connectionBuffer = [];
  let connectionCount = 0;
  const beyondFlightIds = [];
  const behindFlightIds = new Map();

  for (const [index, item] of scheduledFlights.entries()) {
    if (index > 0 && index % YIELD_EVERY_FLIGHTS === 0) await yieldToEventLoop();

    const { flight } = item;
    const beyondIds = findConnectionsAtArrival(item, flightsByStation);
    if (!beyondIds.length) continue;

    beyondFlightIds.push(flight._id);
    for (const beyondObjectId of beyondIds) {
      const beyondId = String(beyondObjectId);
      behindFlightIds.set(beyondId, beyondObjectId);
      connectionBuffer.push({
        flightID: flight._id.toString(),
        beyondOD: beyondId,
        userId: flight.userId
      });
    }

    if (connectionBuffer.length >= WRITE_CHUNK_SIZE) {
      await insertConnectionsChunk(connectionBuffer);
      connectionCount += connectionBuffer.length;
      connectionBuffer = [];
    }
  }

  await insertConnectionsChunk(connectionBuffer);
  connectionCount += connectionBuffer.length;

  await setFlightFlag(beyondFlightIds, 'beyondODs');
  await setFlightFlag([...behindFlightIds.values()], 'behindODs');

  console.log(
    `✅ Connections built: ${connectionCount} connections | ` +
    `${beyondFlightIds.length} beyond flights | ${flights.length} flights`
  );

  return { flightCount: flights.length, connectionCount, skippedFlights };
}

/* ─────────────────────────────────────────────
   JOB LOCK + STATUS
──────────────────────────────────────────── */

const localRuns = new Map();

const isStale = (job) => (
  job?.status === 'processing' && job.startedAt && Date.now() - new Date(job.startedAt).getTime() > JOB_STALE_MS
);

async function acquireJob(userId) {
  const runId = new mongoose.Types.ObjectId().toString();
  const now = new Date();
  try {
    const job = await ConnectionJob.findOneAndUpdate(
      {
        userId,
        $or: [
          { status: { $ne: 'processing' } },
          { startedAt: { $lt: new Date(now.getTime() - JOB_STALE_MS) } },
        ],
      },
      {
        $set: {
          runId,
          status: 'processing',
          startedAt: now,
          finishedAt: null,
          error: null,
          flightCount: 0,
          connectionCount: 0,
          skippedFlights: 0,
        },
      },
      { upsert: true, new: true, setDefaultsOnInsert: true }
    ).lean();
    return { job, acquired: job.runId === runId };
  } catch (error) {
    // A processing row already exists, so the upsert collided on the unique userId.
    if (error?.code === 11000) {
      return { job: await ConnectionJob.findOne({ userId }).lean(), acquired: false };
    }
    throw error;
  }
}

function startRun(userId, runId) {
  const run = (async () => {
    try {
      const result = await buildConnectionsForUser(userId);
      await ConnectionJob.updateOne(
        { userId, runId },
        { $set: { status: 'completed', finishedAt: new Date(), ...result } }
      );
    } catch (error) {
      console.error('Error in createConnections:', error.message);
      await ConnectionJob.updateOne(
        { userId, runId },
        { $set: { status: 'failed', finishedAt: new Date(), error: error.message } }
      ).catch(() => {});
    }
  })();
  localRuns.set(runId, run);
  run.then(() => localRuns.delete(runId));
  return run;
}

async function waitForJob(userId, runId, waitMs) {
  const deadline = Date.now() + waitMs;
  const localRun = localRuns.get(runId);
  if (localRun) {
    await Promise.race([localRun, sleep(waitMs)]);
  }

  for (;;) {
    const job = await ConnectionJob.findOne({ userId }).lean();
    if (!job || job.runId !== runId || job.status !== 'processing') return job;
    if (Date.now() >= deadline) return job;
    await sleep(Math.min(STATUS_POLL_MS, Math.max(0, deadline - Date.now())));
  }
}

const describeJob = (job) => {
  if (!job) return { status: 'idle' };
  if (isStale(job)) {
    return { status: 'failed', message: 'Connection processing was interrupted. Please run it again.' };
  }
  if (job.status === 'processing') {
    return { status: 'processing', message: 'Connection processing is still running.' };
  }
  if (job.status === 'failed') {
    return { status: 'failed', message: 'Connection processing failed.' };
  }
  return {
    status: 'completed',
    message: `Processed ${job.flightCount} flights and created ${job.connectionCount} connections.` +
      (job.skippedFlights ? ` Skipped ${job.skippedFlights} flights with incomplete station or timing data.` : ""),
  };
};

/* ─────────────────────────────────────────────
   CONTROLLERS
──────────────────────────────────────────── */

async function createConnections(req, res) {
  try {
    console.log('createConnections called');
    const userId = req.user.id;

    const { job, acquired } = await acquireJob(userId);
    if (acquired) startRun(userId, job.runId);

    // Wait for completion so downstream POO refreshes do not read partial connection data.
    // Builds that outlive the wait return 202 and the client polls /createConnections/status.
    const latest = await waitForJob(userId, job.runId, getJobWaitMs());
    const { status, message } = describeJob(latest);

    if (status === 'completed') {
      return res.status(200).json({ success: true, status, message });
    }
    if (status === 'failed') {
      return res.status(500).json({ error: 'Internal server error', status });
    }
    return res.status(202).json({ success: true, status: 'processing', message });
  } catch (error) {
    console.error('Error in createConnections:', error.message);
    if (!res.headersSent) {
      res.status(error.statusCode || 500).json({ error: 'Internal server error' });
    }
  }
}

async function getConnectionStatus(req, res) {
  try {
    const job = await ConnectionJob.findOne({ userId: req.user.id }).lean();
    res.status(200).json({
      ...describeJob(job),
      startedAt: job?.startedAt || null,
      finishedAt: job?.finishedAt || null,
    });
  } catch (error) {
    console.error('Error reading connection status:', error.message);
    res.status(500).json({ error: 'Internal server error' });
  }
}

// Builds run in-process; on shutdown, let any running build finish its writes.
const closeFlightQueue = async () => {
  await Promise.allSettled([...localRuns.values()]);
};

module.exports = createConnections;
module.exports.getConnectionStatus = getConnectionStatus;
module.exports.buildConnectionsForUser = buildConnectionsForUser;
module.exports.indexConnectionFlights = indexConnectionFlights;
module.exports.findConnectionsAtArrival = findConnectionsAtArrival;
module.exports.closeFlightQueue = closeFlightQueue;

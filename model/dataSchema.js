const mongoose = require("mongoose");
const Assignment = require("../model/assignment");
const FLIGHT = require("../model/flight");
const Sector = require("../model/sectorSchema");
const Stations = require("../model/stationSchema");
const StationsHistory = require("../model/stationHistorySchema");
const { buildPlannedFlight, loadStations, PLANNED_FILTER, prepareSchedule, TIMING_INPUTS, writePlannedFlights } = require("../services/plannedSchedule");
const { dateKey, ScheduleValidationError } = require("../utils/scheduleTimes");
const { purgeStaleAssignmentsForUser, revalidateAssignmentsForUser } = require("../utils/assignmentSync");
const moment = require("moment");
const Schema = mongoose.Schema;
// const createConnections = require('../helper/createConnections');

const dataSchema = new mongoose.Schema({
  flight: {
    type: String,
    required: true,
  },
  sourceSerialNo: {
    type: Number,
  },
  depStn: {
    type: String,
    required: true,
  },
  std: {
    type: String,
    required: true,
  },
  bt: {
    type: String,
    required: true,
  },
  sta: { type: String, required: true },
  arrivalDate: String,
  arrivalDayOffset: Number,
  departureUtc: Date,
  arrivalUtc: Date,
  scheduleKey: String,
  arrStn: {
    type: String,
    required: true,
  },
  variant: {
    type: String,
    required: true,
  },
  effFromDt: {
    type: Date,
    required: true,
  },
  effToDt: {
    type: Date,
    required: true,
  },
  dow: {
    type: String,
    required: true,
  },
  domINTL: {
    type: String,
  },
  userTag1: {
    type: String,
  },
  userTag2: {
    type: String,
  },
  remarks1: {
    type: String,
  },
  remarks2: {
    type: String,
  },
  timeZone: {
    type: String,
  },
  userId: {
    type: String,
  },
  isScheduled: {
    type: Boolean,
    default: false, // Set a default value if needed
  },
  rotationNumber: {
    type: String
  },
  beyond1: {
    type: Number,
  },
  beyond2: {
    type: Number,
  },
  behind1: {
    type: Number,
  },
  behind2: {
    type: Number,
  },
  addedByRotation: {
    type: String
  },
  isLast: {
    type: Boolean
  }
});

function normalizeScheduleString(value) {
  return value === null || value === undefined ? "" : String(value).trim();
}

function normalizeScheduleFlight(value) {
  return normalizeScheduleString(value).toUpperCase();
}

function normalizeScheduleDate(value) {
  if (!value) return "";

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "";

  // Schedules are day-granular. The same day can be stored with different times
  // (05:30Z from older saves, 00:00Z from the update form); that is not a change.
  return date.toISOString().slice(0, 10);
}

function hasScheduleChange(originalDoc, updatedDoc) {
  return (
    normalizeScheduleDate(originalDoc.effFromDt) !== normalizeScheduleDate(updatedDoc.effFromDt) ||
    normalizeScheduleDate(originalDoc.effToDt) !== normalizeScheduleDate(updatedDoc.effToDt) ||
    normalizeScheduleString(originalDoc.dow) !== normalizeScheduleString(updatedDoc.dow)
  );
}

async function updateStationCounts(doc, plan, session) {
  const counts = new Map();
  for (const station of plan.stations) {
    const id = String(station._id);
    counts.set(id, { station, count: (counts.get(id)?.count || 0) + 1 });
  }
  for (const { station, count } of counts.values()) {
    const update = { $inc: { freq: count } };
    if (doc.addedByRotation) {
      const split = doc.addedByRotation.lastIndexOf("-");
      const previous = `${doc.addedByRotation.slice(0, split)}-${Number(doc.addedByRotation.slice(split + 1)) - 1}`;
      const { _id, ...snapshot } = station;
      await new StationsHistory({ ...snapshot, stationId: _id, addedByRotation: previous }).save({ session });
      update.$set = { addedByRotation: doc.addedByRotation };
    }
    await Stations.updateOne({ _id: station._id, userId: doc.userId }, update, { session });
  }
}

const DEFAULT_FLIGHT_LIMIT = 100000;

async function prepareDocument(doc, submitted, session) {
  const data = doc.toObject ? doc.toObject() : doc;
  return prepareSchedule(data, await loadStations(data.userId, session), submitted);
}

dataSchema.pre("validate", async function () {
  if (!this.isNew && !TIMING_INPUTS.some((field) => this.isModified(field)) && !this.isModified("sta") && !this.isModified("arrivalDayOffset")) return;
  const plan = await prepareDocument(this, {
    sta: this.isNew || this.isModified("sta") ? this.sta : undefined,
    arrivalDayOffset: this.isNew || this.isModified("arrivalDayOffset") ? this.arrivalDayOffset : undefined,
  }, this.$session());
  if (this.isNew) {
    const limit = Number(process.env.FLIGHT_LIMIT) || DEFAULT_FLIGHT_LIMIT;
    const existing = await FLIGHT.countDocuments({ userId: this.userId }).session(this.$session());
    if (existing + plan.occurrences.length > limit) {
      throw new ScheduleValidationError(`This schedule exceeds the flight limit of ${limit}.`, "effToDt");
    }
  }
  this.set({ ...plan.fields, flight: plan.schedule.flight, variant: plan.schedule.variant });
  this.$locals.schedulePlan = plan;
});

dataSchema.pre("findOneAndUpdate", async function () {
  const update = this.getUpdate();
  if (!update) return;
  const incoming = { ...update, ...update.$set };
  const planningFields = [...TIMING_INPUTS, "sta", "arrivalDayOffset", "flight", "variant"];
  if (!planningFields.some((field) => Object.hasOwn(incoming, field))) return;
  const existing = await this.model.findOne(this.getQuery()).lean();
  if (!existing) return;

  const sameValue = (field) => field === "effFromDt" || field === "effToDt"
    ? dateKey(incoming[field]) === dateKey(existing[field])
    : String(incoming[field] ?? "").trim() === String(existing[field] ?? "").trim();
  const changesPlanning = planningFields.some((field) => Object.hasOwn(incoming, field) && !sameValue(field));
  if (!changesPlanning && !this.schedulePlan) return;

  const plan = this.schedulePlan || await prepareDocument({ ...existing, ...incoming }, incoming);
  const normalized = { ...plan.fields, flight: plan.schedule.flight, variant: plan.schedule.variant };
  for (const field of Object.keys(normalized)) delete update[field];
  this.setUpdate({ ...update, $set: { ...update.$set, ...normalized } });
  this.schedulePlan = plan;
});

dataSchema.pre("save", function () {
  this.$locals.wasNewSchedule = this.isNew;
});

dataSchema.query.withSchedulePlan = function (plan) {
  this.schedulePlan = plan;
  return this;
};

dataSchema.post("save", async function (doc) {
  const plan = doc.$locals.schedulePlan;
  if (!doc.$locals.wasNewSchedule || !plan) return;
  const session = doc.$session();
  await writePlannedFlights(plan.occurrences.map((occurrence) => buildPlannedFlight(doc, occurrence, plan.hours)), { session });
  await updateStationCounts(doc, plan, session);
});

dataSchema.post("findOneAndUpdate", async function (doc) {
  if (!doc) return;
  const networkId = String(doc._id);
  const shouldSkipAssignmentResync = this.getOptions?.()?.skipAssignmentResync === true;
  const shouldDeferAssignmentSync = this.getOptions?.()?.deferAssignmentSync === true;
  try {
    const data = await Sector.findOne({ networkId, userId: doc.userId });
    if (!data) {
      console.log(`No sector entry found for networkId: ${networkId}`);
      if (this.schedulePlan) await updateFlightOccurrences({ doc, plan: this.schedulePlan, networkId });
      return;
    }

    const originalData = data.toObject ? data.toObject() : { ...data._doc };
    const oldArrStn = originalData.sector2;
    const oldDepStn = originalData.sector1;

    if (!data.fromDt || !data.toDt) {
      return;
    }

    const updatedFields = [];
    const assignIfChanged = (targetField, nextValue, label = targetField, options = {}) => {
      if (nextValue === undefined || nextValue === null) return;

      const currentComparable = options.date
        ? normalizeScheduleDate(data[targetField])
        : String(data[targetField] ?? "");
      const nextComparable = options.date
        ? normalizeScheduleDate(nextValue)
        : String(nextValue ?? "");

      if (currentComparable !== nextComparable) {
        data[targetField] = nextValue;
        updatedFields.push(label);
      }
    };

    assignIfChanged("fromDt", doc.effFromDt, "fromDt", { date: true });
    assignIfChanged("toDt", doc.effToDt, "toDt", { date: true });
    assignIfChanged("flight", doc.flight, "flight");
    ["sourceSerialNo", "beyond1", "beyond2", "behind1", "behind2"].forEach((field) => {
      assignIfChanged(field, doc[field], field);
    });
    assignIfChanged("dow", doc.dow, "dow");
    assignIfChanged("sector2", doc.arrStn, "arrStn");
    assignIfChanged("bt", doc.bt, "bt");
    assignIfChanged("sector1", doc.depStn, "depStn");
    assignIfChanged("sta", doc.sta, "sta");
    assignIfChanged("arrivalDayOffset", doc.arrivalDayOffset);
    assignIfChanged("std", doc.std, "std");
    assignIfChanged("variant", doc.variant, "variant");
    assignIfChanged("domINTL", doc.domINTL, "domINTL");
    assignIfChanged("userTag1", doc.userTag1, "userTag1");
    assignIfChanged("userTag2", doc.userTag2, "userTag2");
    assignIfChanged("remarks1", doc.remarks1, "remarks1");
    assignIfChanged("remarks2", doc.remarks2, "remarks2");

    if (updatedFields.length > 0) {
      await data.save();
      console.log(`Updated fields [${updatedFields.join(", ")}] for networkId: ${networkId}`);
    } else {
      if (!this.schedulePlan) return;
    }

    if (oldArrStn !== doc.arrStn) {
      await updateStationFrequency(doc.arrStn, 1, doc.userId);
      await updateStationFrequency(oldArrStn, -1, doc.userId);
    }

    if (oldDepStn !== doc.depStn) {
      await updateStationFrequency(doc.depStn, 1, doc.userId);
      await updateStationFrequency(oldDepStn, -1, doc.userId);
    }

    const originalScheduleDoc = {
      effFromDt: originalData.fromDt,
      effToDt: originalData.toDt,
      dow: originalData.dow,
    };

    const updatedScheduleDoc = {
      effFromDt: doc.effFromDt,
      effToDt: doc.effToDt,
      dow: doc.dow,
    };

    const scheduleChanged = hasScheduleChange(originalScheduleDoc, updatedScheduleDoc);

    if (scheduleChanged) {
      const existingFlights = await FLIGHT.find({ networkId: networkId })
        .select("date flight")
        .lean();

      const assignmentOccurrenceFilters = existingFlights
        .filter((flight) => flight.date && flight.flight)
        .map((flight) => ({
          date: moment.utc(flight.date).startOf("day").toDate(),
          flightNumber: normalizeScheduleFlight(flight.flight),
        }));

      if (assignmentOccurrenceFilters.length > 0) {
        const assignmentDeleteResult = await Assignment.deleteMany({
          userId: doc.userId,
          source: { $ne: "ACTUALS" },
          $or: assignmentOccurrenceFilters
        });

        console.log(
          `Deleted ${assignmentDeleteResult.deletedCount} assignment rows for schedule-changed networkId ${networkId}`
        );
      }

      await updateFlightOccurrences({ doc, sector: data, plan: this.schedulePlan, networkId });
      if (!(shouldDeferAssignmentSync && markDeferredAssignmentSync(doc, "purge"))) {
        await purgeStaleAssignmentsForUser({ userId: doc.userId });
      }
      return;
    }

    const hasNonScheduleChanges = updatedFields.some((field) => !["fromDt", "toDt", "dow"].includes(field));

    if (hasNonScheduleChanges || this.schedulePlan) {
      const flightUpdatePayload = {
        flight: data.flight,
        sourceSerialNo: data.sourceSerialNo,
        depStn: data.sector1,
        std: data.std,
        bt: data.bt,
        arrStn: data.sector2,
        sector: `${data.sector1}-${data.sector2}`,
        variant: data.variant,
        acftType: data.acftType || data.variant,
        domIntl: String(data.domINTL || "").toLowerCase(),
        userTag1: data.userTag1,
        userTag2: data.userTag2,
        remarks1: data.remarks1,
        remarks2: data.remarks2,
        sectorId: data._id,
        effFromDt: doc.effFromDt,
        effToDt: doc.effToDt,
        dow: doc.dow,
        beyond1: data.beyond1,
        beyond2: data.beyond2,
        behind1: data.behind1,
        behind2: data.behind2,
      };

      Object.keys(flightUpdatePayload).forEach((key) => {
        if (flightUpdatePayload[key] === undefined) delete flightUpdatePayload[key];
      });

      if (this.schedulePlan) {
        await updateFlightOccurrences({ doc, sector: data, plan: this.schedulePlan, networkId, flightUpdatePayload });
      } else {
        await FLIGHT.updateMany({ networkId, userId: doc.userId }, { $set: flightUpdatePayload });
      }

      if (!shouldSkipAssignmentResync && !(shouldDeferAssignmentSync && markDeferredAssignmentSync(doc, "revalidate"))) {
        await revalidateAssignmentsForUser({ userId: doc.userId });
      }
      return;
    }

    console.log(`Schedule fields unchanged for networkId ${networkId}; flights updated in place.`);
  } catch (error) {
    console.error("An error occurred:", error);
    throw error;
  }
});

async function updateFlightOccurrences({ doc, sector, plan, networkId, flightUpdatePayload = {} }) {
  if (!plan) return;
  const scope = { networkId, userId: doc.userId, category: PLANNED_FILTER };
  const existing = await FLIGHT.find(scope).select("_id date").lean();
  const byDate = new Map(existing.map((flight) => [dateKey(flight.date), flight]));
  const retained = new Set();
  const rows = plan.occurrences.map((occurrence) => buildPlannedFlight({
    ...sector?.toObject(),
    ...doc.toObject(),
    networkId,
    sectorId: sector?._id,
  }, occurrence, plan.hours));
  const newRows = [];
  const updates = [];
  for (const row of rows) {
    const existingFlight = byDate.get(dateKey(row.date));
    if (!existingFlight) {
      newRows.push(row);
      continue;
    }
    retained.add(String(existingFlight._id));
    const changes = sector ? { ...row, ...flightUpdatePayload } : {
      ...flightUpdatePayload, flight: row.flight, depStn: row.depStn, arrStn: row.arrStn,
      sector: row.sector, std: row.std, bt: row.bt, variant: row.variant,
      sta: row.sta, arrivalDate: row.arrivalDate, arrivalDayOffset: row.arrivalDayOffset,
      departureUtc: row.departureUtc, arrivalUtc: row.arrivalUtc, ...plan.hours,
    };
    // Keep assignment and cost data on dates that stay in the schedule.
    for (const field of ["rotationNumber", "addedByRotation"]) delete changes[field];
    updates.push({ updateOne: { filter: { ...scope, _id: existingFlight._id }, update: { $set: changes } } });
  }
  if (updates.length) await FLIGHT.bulkWrite(updates, { ordered: false });
  await writePlannedFlights(newRows);
  const removed = existing.filter((flight) => !retained.has(String(flight._id))).map((flight) => flight._id);
  if (removed.length) await FLIGHT.deleteMany({ ...scope, _id: { $in: removed } });
}

async function updateStationFrequency(stationName, change, userId) {
  await Stations.updateOne(
    { stationName: stationName, userId },
    { $inc: { freq: change } }
  );
}

// Callers that update many network rows pass { deferAssignmentSync: true } and run
// one purge/revalidate after the batch instead of one full-user pass per row.
function markDeferredAssignmentSync(doc, action) {
  if (!doc?.$locals) return false;
  doc.$locals.deferredAssignmentSync = {
    ...(doc.$locals.deferredAssignmentSync || {}),
    [action]: true,
  };
  return true;
}



dataSchema.index({ userId: 1 });
dataSchema.index({ addedByRotation: 1 });
dataSchema.index({ userId: 1, scheduleKey: 1 }, {
  name: "unique_user_schedule",
  unique: true,
  partialFilterExpression: { scheduleKey: { $type: "string" } },
});

module.exports = mongoose.model("Data", dataSchema);

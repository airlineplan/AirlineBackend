const User = require("../model/userSchema");
const Data = require("../model/dataSchema");
const Sector = require("../model/sectorSchema");
const DataHistory = require("../model/dataHistorySchema");
const SectorHistory = require("../model/sectorHistorySchema");
const Flights = require("../model/flight");
const FlightHistory = require("../model/flightHistory")
const RotationSummary = require("../model/rotationSummary");
const RotationDetails = require("../model/rotationDetails");
const Stations = require("../model/stationSchema");
const StationsHistory = require("../model/stationHistorySchema");
const xlsx = require("xlsx");
const exceljs = require("exceljs");
const { getJsDateFromExcel } = require("excel-date-to-js");
const jwt = require("jsonwebtoken");
const secretKey = "HelloCableBuddy";
const fs = require("fs");
const mongoose = require('mongoose');
const moment = require("moment-timezone");
require("dotenv").config();
const { isValidObjectId, Types } = require("mongoose");
const Connections = require("../model/connectionSchema");
const { syncAllPooForUser } = require("./pooController");
const { revalidateAssignmentsForUser } = require("../utils/assignmentSync");
const { indexStations, prepareSchedule } = require("../services/plannedSchedule");
const { normalizeStationCode, ScheduleValidationError, stationZone } = require("../utils/scheduleTimes");

const createConnections = require('../helper/createConnections');


moment.tz.setDefault("America/New_York");

async function syncPooAfterStationChange(userId) {
  try {
    await syncAllPooForUser({ userId });
  } catch (error) {
    console.error("Failed to sync POO after station update:", error);
  }
}



const {
  timeToMinutes,
  parseTimeString,
  isValidDow,
  compareTimes,
  isValidArrStn,
  sub24Hours,
  isValidVariant,
  generateLastDayOfMonths,
  generateAnnualDates,
  binarySearchByStd,
  calculateTimeDifference,
  generateWeeklyDates,
  isTimeInRange,
  generateDailyDates,
  processExcelRow,
  filterFlightsByTimeRange,
  normalizeDate,
  regexForFindingSuperset,
  convertTimeToTZ,
  isValidFlightNumber,
  addDays,
  timeZoneCorrectedDates,
  calculateTime,
  addTimeStrings,
  deleteConnections,
  convertTimeStringToMinutes,
  parseUTCOffsetToMinutes,
  generateQuarterlyDates,
  roundToLastDateOfPresentYear,
  roundToLastDateOfNextQuarter,
  isValidDepStn
} = require('./controllerUtils');

const normalizeHHMM = (value) => {
  if (value === undefined || value === null || value === "") return "00:00";
  const [hRaw, mRaw] = String(value).split(":");
  const hours = Number(hRaw);
  const minutes = Number(mRaw);
  if (!Number.isInteger(hours) || !Number.isInteger(minutes)) return "00:00";
  if (hours < 0 || hours > 23 || minutes < 0 || minutes > 59) return "00:00";
  return `${String(hours).padStart(2, "0")}:${String(minutes).padStart(2, "0")}`;
};

const normalizeCurrencyCode = (value) =>
  String(value ?? "")
    .trim()
    .toUpperCase()
    .replace(/[^A-Z]/g, "")
    .slice(0, 3);

const getStationsTableData = async (req, res) => {
  try {
    const userId = req.user.id;

    // Retrieve user information to get home timezone
    const user = await User.findById(userId);
    const hometimeZone = (user && user.hometimeZone) ? user.hometimeZone : 'UTC+5:30';

    // Retrieve station data
    const data = (await Stations.find({ userId }).lean()).map((station) => ({
      ...station,
      currencyCode: normalizeCurrencyCode(
        station.currencyCode || station.currency || station.ccy
      ) || "INR",
    }));

    // Return response with station data and home timezone
    res.json({ data, hometimeZone, homeTimeZone: hometimeZone });
  } catch (error) {
    console.error(error);
    res.status(500).json({ message: 'Internal Server Error' });
  }
};
const saveStation = async (req, res) => {
  try {
    const { stations, homeTimeZone } = req.body;
    const userId = req.user.id;
    let assignmentInputsChanged = false;
    const incoming = Array.isArray(stations) ? stations : [];
    const validationFields = ["stationName", "ianaTimeZone", "stdtz", "dsttz", "nextDSTStart", "nextDSTEnd"];
    const savedStations = await Stations.find({ userId }).lean();
    const prospective = new Map(savedStations.map((row) => [String(row._id), row]));
    const changedCodes = new Set();
    for (const [index, row] of incoming.entries()) {
      const saved = prospective.get(String(row._id));
      if (row._id && !saved) continue;
      const candidate = { ...saved, ...row, stationName: normalizeStationCode(row.stationName ?? saved?.stationName) };
      const changed = !saved || validationFields.some((field) => String(candidate[field] ?? "") !== String(saved[field] ?? ""));
      if (!changed) continue;
      if ((!saved || candidate.stationName !== normalizeStationCode(saved.stationName)) && !/^[A-Z0-9]{1,4}$/.test(candidate.stationName)) {
        throw new ScheduleValidationError("Enter a valid station code.", "stationName");
      }
      stationZone(candidate);
      if (!saved && [...prospective.values()].some((station) => normalizeStationCode(station.stationName) === candidate.stationName)) {
        throw new ScheduleValidationError(`Station ${candidate.stationName} already exists.`, "stationName");
      }
      prospective.set(saved ? String(saved._id) : `new:${index}`, candidate);
      changedCodes.add(candidate.stationName);
    }
    const stationMap = indexStations([...prospective.values()]);
    const codes = [...changedCodes];
    const schedulesToRefresh = codes.length ? await Data.find({
      userId,
      departureUtc: { $type: "date" },
      $or: [{ depStn: { $in: codes } }, { arrStn: { $in: codes } }],
    }).lean() : [];
    const refreshPlans = schedulesToRefresh.map((row) => [row, prepareSchedule(row, stationMap)]);

    // Update the home timezone of the user
    const user = await User.findById(userId);
    if (user && homeTimeZone) {
      assignmentInputsChanged = String(user.hometimeZone || "").trim() !== String(homeTimeZone || "").trim();
      user.hometimeZone = homeTimeZone;
      await user.save();
    }

    const updatedStations = [];

    // Iterate over stations array and update each station sequentially
    for (const stationData of incoming) {
      const { _id, ...updateFields } = stationData;
      delete updateFields.userId;
      delete updateFields.freq;
      if (updateFields.stationName != null) updateFields.stationName = normalizeStationCode(updateFields.stationName);
      if (!_id) {
        updatedStations.push(await Stations.create({ ...updateFields, userId, freq: 0 }));
        continue;
      }

      // Keep taxi times in canonical HH:MM format before persisting.
      if (Object.prototype.hasOwnProperty.call(updateFields, "avgTaxiOutTime")) {
        updateFields.avgTaxiOutTime = normalizeHHMM(updateFields.avgTaxiOutTime);
      }
      if (Object.prototype.hasOwnProperty.call(updateFields, "avgTaxiInTime")) {
        updateFields.avgTaxiInTime = normalizeHHMM(updateFields.avgTaxiInTime);
      }
      if (Object.prototype.hasOwnProperty.call(updateFields, "currencyCode")) {
        updateFields.currencyCode = normalizeCurrencyCode(updateFields.currencyCode) || "INR";
      } else {
        const legacyCurrencyCode = normalizeCurrencyCode(updateFields.currency || updateFields.ccy);
        if (legacyCurrencyCode) updateFields.currencyCode = legacyCurrencyCode;
      }

      const existingStation = await Stations.findOne({ _id, userId });

      if (!existingStation) {
        updatedStations.push(null);
        continue;
      }

      // 🔍 1. CHECK IF TAXI TIMES ACTUALLY CHANGED
      const taxiTimesChanged =
        (updateFields.avgTaxiOutTime !== undefined && updateFields.avgTaxiOutTime !== existingStation.avgTaxiOutTime) ||
        (updateFields.avgTaxiInTime !== undefined && updateFields.avgTaxiInTime !== existingStation.avgTaxiInTime);

      const stationValidationChanged = validationFields.some((field) => (
        Object.prototype.hasOwnProperty.call(updateFields, field) &&
        String(updateFields[field] ?? "").trim() !== String(existingStation[field] ?? "").trim()
      ));
      assignmentInputsChanged = assignmentInputsChanged || stationValidationChanged;

      // Update the existing document
      await existingStation.updateOne(updateFields);

      const updatedStation = await Stations.findById(_id);
      updatedStations.push(updatedStation);

      // 🚀 2. CASCADE THE UPDATE IF TAXI TIMES CHANGED
      if (taxiTimesChanged) {
        console.log(`🚕 Taxi times changed for ${updatedStation.stationName}. Recalculating Flight Hours...`);

        // Find all sectors where this station is either the Departure or Arrival
        const affectedSectors = await Sector.find({
          $or: [{ sector1: updatedStation.stationName }, { sector2: updatedStation.stationName }],
          userId: userId
        });

        // Loop through and save them. 
        // This automatically triggers your `sectorSchema.post("save")` hook, 
        // which fetches the fresh taxi times, does the math, and updates the FLIGHTs!
        for (const sector of affectedSectors) {
          // We use .save() so your Mongoose middleware fires
          await sector.save();
        }

        console.log(`✅ Updated FH for ${affectedSectors.length} sectors and their associated flights.`);
      }
    }

    for (const [row, plan] of refreshPlans) {
      await Data.findOneAndUpdate({ _id: row._id, userId }, { $set: { std: row.std } }, {
        new: true, skipAssignmentResync: true,
      }).withSchedulePlan(plan);
    }
    await syncPooAfterStationChange(userId);
    if (assignmentInputsChanged) {
      await revalidateAssignmentsForUser({ userId });
    }

    res.status(200).json(updatedStations);

  } catch (error) {
    if (error instanceof ScheduleValidationError) return res.status(400).json({ message: error.message, field: error.field });
    console.error('Error updating stations:', error);
    res.status(500).send('Internal Server Error');
  }
};

module.exports = {
  getStationsTableData,
  saveStation
};

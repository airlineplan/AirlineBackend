const User = require("../model/userSchema");
const Data = require("../model/dataSchema");
const Sector = require("../model/sectorSchema");
const DataHistory = require("../model/dataHistorySchema");
const SectorHistory = require("../model/sectorHistorySchema");
const Flights = require("../model/flight");
const FlightHistory = require("../model/flightHistory")
const RotationSummary = require("../model/rotationSummary");
const RotationDetails = require("../model/rotationDetails");
const RotationOccurrence = require("../model/rotationOccurence");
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
const { dayNamesForDow, occurrenceDates, utcDateOnly } = require("../utils/rotationDates");

const createConnections = require('../helper/createConnections');
const { scopedUserQuery } = require("./accessScope");
const { minMaxTime } = require("../utils/dateRangeIndex");


moment.tz.setDefault("America/New_York");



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

const { loadStations, prepareSchedule } = require("../services/plannedSchedule");
const { dateKey, formatMinutes, instantAtStation, normalizeStationCode, parseClock, ScheduleValidationError, stationLocalInstant, stationZone } = require("../utils/scheduleTimes");

function shiftRotationDays(schedule, days) {
  const shift = (value) => moment.utc(value).add(days, "days").format("YYYY-MM-DD");
  return {
    effFromDt: shift(schedule.effFromDt),
    effToDt: shift(schedule.effToDt),
    dow: [...String(schedule.dow)].map((value) => ((Number(value) - 1 + days) % 7 + 7) % 7 + 1).sort().join(""),
  };
}

async function prepareRotationLeg(body, userId) {
  const stations = await loadStations(userId);
  const schedule = {
    ...body, flight: body.flightNumber,
    effFromDt: body.effFromDate ?? body.effFromDt, effToDt: body.effToDate ?? body.effToDt,
  };
  const base = prepareSchedule(schedule, stations);
  let rotationDayOffset = 0;
  const prior = Number(body.depNumber) > 1
    ? await RotationDetails.findOne({ userId, rotationNumber: body.rotationNumber, depNumber: String(Number(body.depNumber) - 1) }).lean()
    : null;
  if (prior?.arrStn === normalizeStationCode(body.depStn)) {
    const priorDayOffset = prior.rotationDayOffset ?? 0;
    const previous = prepareSchedule({ ...prior, flight: prior.flightNumber, variant: prior.variant || body.variant,
      ...shiftRotationDays(schedule, priorDayOffset) }, stations);
    const station = stationZone(stations.get(normalizeStationCode(prior.arrStn)));
    const turnMinutes = parseClock(prior.gt || "00:00");
    if (turnMinutes === null) throw new ScheduleValidationError("The previous leg has an invalid ground time.", "gt");
    const offsets = new Set();
    for (let index = 0; index < previous.occurrences.length; index++) {
      const readyUtc = previous.occurrences[index].arrivalUtc.getTime() + turnMinutes * 60_000;
      const ready = instantAtStation(readyUtc, station);
      const clock = formatMinutes(parseClock(schedule.std));
      let day = ready.format("YYYY-MM-DD");
      const proposed = stationLocalInstant(day, clock, station);
      if (!proposed || proposed.valueOf() < readyUtc) {
        day = ready.clone().add(1, "day").format("YYYY-MM-DD");
      }
      offsets.add(moment.utc(day).diff(moment.utc(dateKey(base.occurrences[index].date)), "days"));
    }
    if (offsets.size !== 1) {
      throw new ScheduleValidationError("This rotation crosses a clock change that changes the departure day. Split the effective dates for this leg.", "effFromDate");
    }
    [rotationDayOffset] = offsets;
  }
  const shifted = shiftRotationDays(schedule, rotationDayOffset);
  const plan = prepareSchedule({ ...schedule, ...shifted }, stations, { sta: body.sta, arrivalDayOffset: body.arrivalDayOffset });
  const groundMinutes = parseClock(body.gt || "00:00");
  if (groundMinutes === null) throw new ScheduleValidationError("Enter ground time in HH:MM.", "gt");
  const ready = instantAtStation(plan.first.arrivalUtc.getTime() + groundMinutes * 60_000,
    stationZone(stations.get(plan.fields.arrStn)));
  return {
    ...body, ...plan.fields, ...shifted, rotationDayOffset, variant: plan.schedule.variant,
    effFromDate: shifted.effFromDt, effToDate: shifted.effToDt,
    nextDepartureLocal: ready.format("HH:mm"),
    operatingDate: dateKey(plan.first.date),
    varies: plan.occurrences.some((row) => row.sta !== plan.first.sta || row.arrivalDayOffset !== plan.first.arrivalDayOffset),
  };
}

const eraseAndRepopulateMasterTable = async (req, res, userId, arrStn, bt, depNumber, depStn, datesInRange, flightNumber, std, variant, rotationNumber, existingFlights) => {
  try {


    // Step 1: Delete flights entries alongwith creating copies in FlightHistory
    const flightsToDelete = await Flights.find({
      userId,
      arrStn,
      bt,
      depStn,
      date: { $in: datesInRange },
      flight: flightNumber,
      std,
      variant,
    });

    // Create FlightHistory documents for the flights being deleted
    const historyPromises = flightsToDelete.map(async (flight) => {
      // Create a copy of the flight for FlightsHistory
      const flightHistory = new FlightHistory({
        ...flight._doc, // Copy all properties from the original flight
        addedByRotation: `${rotationNumber}-${depNumber - 1}`,
      });

      // Save the flight history document
      await flightHistory.save();
    });

    // Wait for all history operations to complete
    await Promise.all(historyPromises);

    await Flights.deleteMany({
      userId,
      arrStn,
      bt,
      depStn,
      date: { $in: datesInRange },
      flight: flightNumber,
      std,
      variant,
    });

    // Step 2: Delete dataSchema entries (assuming networkId is the field to match)
    const networkIdsToDelete = existingFlights.map((flight) => flight.networkId);

    const dataToDelete = await Data.find({
      _id: { $in: networkIdsToDelete },
    });

    // Create DataHistory documents for the entries being deleted
    const dataHistoryPromises = dataToDelete.map(async (dataEntry) => {
      // Create a copy of the data entry for DataHistory
      const dataHistory = new DataHistory({
        ...dataEntry._doc, // Copy all properties from the original entry
        addedByRotation: `${rotationNumber}-${depNumber - 1}`,
      });

      // Save the data history document
      await dataHistory.save();
    });

    // Wait for all data history operations to complete
    await Promise.all(dataHistoryPromises);

    // Delete entries from the Data collection
    await Data.deleteMany({
      _id: { $in: networkIdsToDelete },
    });

    // Step 3: Repopulate Master table
    const { AddDataFromRotations } = require('./dataController');
    const addDataResult = await AddDataFromRotations(req, res);
    if (!addDataResult?.success) {
      return { success: false };
    }

    return { success: true };
  } catch (error) {
    console.error('Error erasing and repopulating Master table:', error);
    return { success: false };
  }
};
const addRotationDetails = async (req) => {
  const userId = req.user.id;
  const {
    rotationNumber,
    depNumber,
    flightNumber,
    depStn,
    std,
    bt,
    sta,
    arrStn,
    domIntl,
    gt,
    variant,
  } = req.body;

  try {

    const newRotationDetails = new RotationDetails({
      rotationNumber,
      depNumber,
      flightNumber,
      depStn,
      std,
      bt,
      variant,
      sta,
      arrivalDayOffset: req.body.arrivalDayOffset,
      rotationDayOffset: req.body.rotationDayOffset,
      nextDepartureLocal: req.body.nextDepartureLocal,
      domIntl,
      gt,
      arrStn,
      userId
    });

    // Save the new entry to the database
    const savedRotationDetails = await newRotationDetails.save();

    console.log("Rotation Details added");
    return savedRotationDetails;
    // res.status(201).json({ message: `Rotation Details added` });
  } catch (error) {
    console.log(error);
    throw error;
  }
};
const deleteRotation = async (userId, rotationNumber, totalDepNumber) => {

  try {
    for (let depNumber = parseInt(totalDepNumber); depNumber >= 0; depNumber--) {
      const addedByRotationPrev = `${rotationNumber}-${depNumber - 1}`;
      const addedByRotationCurrent = `${rotationNumber}-${depNumber}`;

      const sectorHistoryEntries = await SectorHistory.find({
        addedByRotation: { $in: addedByRotationPrev },
        userId: userId
      });

      const flightHistoryEntries = await FlightHistory.find({
        addedByRotation: { $in: addedByRotationPrev },
        userId: userId
      });

      const dataHistoryEntries = await DataHistory.find({
        addedByRotation: { $in: addedByRotationPrev },
        userId: userId
      });

      const stationHistoryEntries = await StationsHistory.find({
        addedByRotation: { $in: addedByRotationPrev },
        userId: userId
      });

      for (const sectorHistoryEntry of sectorHistoryEntries) {
        let sectorEntryData = { ...sectorHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete sectorEntryData.addedByRotation;
        }

        await Sector.deleteOne({ _id: sectorHistoryEntry.sectorId });

        // If entry exists, add it to the sector schema
        await Sector.create(sectorEntryData);
        await SectorHistory.deleteOne({ _id: sectorHistoryEntry._id });
      }

      for (const flightHistoryEntry of flightHistoryEntries) {
        let flightEntryData = { ...flightHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete flightEntryData.addedByRotation;
        }

        await Flights.deleteOne({ _id: flightHistoryEntry.flightId });

        // If entry exists, add it to the flight schema
        await Flights.create(flightEntryData);
        await FlightHistory.deleteOne({ _id: flightHistoryEntry._id });
      }

      for (const dataHistoryEntry of dataHistoryEntries) {
        let dataEntryData = { ...dataHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete dataEntryData.addedByRotation;
        }

        await Data.deleteOne({ _id: dataHistoryEntry.dataId });

        // If entry exists, add it to the data schema
        await Data.create(dataEntryData);
        await DataHistory.deleteOne({ _id: dataHistoryEntry._id });
      }


      for (const stationHistoryEntry of stationHistoryEntries) {
        let stationEntryData = { ...stationHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete stationEntryData.addedByRotation;
        }

        await Stations.deleteOne({ _id: stationHistoryEntry.stationId });

        // If entry exists, add it to the data schema
        await Stations.create(stationEntryData);
        await StationsHistory.deleteOne({ _id: stationHistoryEntry._id });
      }

      // Always delete the entries with addedByRotation as addedByRotationCurrent from the sector schema
      // await Sector.deleteMany({ addedByRotation: { $in: addedByRotationCurrent } });
      // await Flights.deleteMany({ addedByRotation: { $in: addedByRotationCurrent } });
      // await Data.deleteMany({ addedByRotation: { $in: addedByRotationCurrent } });
      // await Stations.deleteMany({ addedByRotation: { $in: addedByRotationCurrent } });
    }

    // Delete entries from RotationDetails model
    await RotationDetails.deleteMany({ rotationNumber: rotationNumber, userId: userId });

    // Delete entries from RotationSummary model
    await RotationSummary.deleteMany({ rotationNumber: rotationNumber, userId: userId });

    // await createConnections(userId);

  } catch (error) {
    console.error('Error deleting entries:', error);
  }
};
const singleRotationDetail = async (req, res) => {
  try {
    // Fetch data from RotationDetails collection
    // Rotation numbers are only unique per user, so scope by owner.
    const rotationDetails = await RotationDetails.find(scopedUserQuery(req, { rotationNumber: req.params.id }));

    // Fetch data from RotationSummary collection based on rotationNumber
    const rotationSummary = await RotationSummary.findOne(scopedUserQuery(req, { rotationNumber: req.params.id }));

    // Combine rotationDetails and rotationSummary and send as response
    res.status(200).json({ rotationDetails, rotationSummary });
  } catch (error) {
    console.error(error);
    res.status(500).json({ message: "Server error" });
  }
};
const getRotations = async (req, res) => {
  try {
    const userId = req.user.id;

    // Fetch distinct values for the "rotationNumber" field from the RotationSummary model
    const distinctRotationNumbers = await RotationSummary.aggregate([
      { $match: { userId: userId } }, // Filter by user ID
      { $group: { _id: null, rotationNumbers: { $addToSet: '$rotationNumber' } } },
      { $project: { _id: 0, rotationNumbers: 1 } },
    ]);

    // Format the options
    const formatOptions = (values) =>
      values.map((value) => ({ value: value, label: value }));

    // Get the distinct rotationNumbers and format them
    const formattedRotationNumbers = formatOptions(distinctRotationNumbers[0]?.rotationNumbers || []);
    res.json(formattedRotationNumbers); // Send the formatted rotation numbers as response
  } catch (error) {
    console.error(error);
    res.status(500).json({ message: 'Internal Server Error' });
  }
};
const getNextRotationNumber = async (req, res) => {
  try {
    const userId = req.user.id;
    // Fetch the latest rotationNumber and increment it for the new rotation
    // rotationNumber is stored as a string, so a string sort ranks "9" above "10".
    // Take the numeric maximum instead.
    const rotationNumbers = await RotationSummary.distinct("rotationNumber", { userId: userId });
    let highestRotationNumber = 0;
    rotationNumbers.forEach((value) => {
      const parsed = parseInt(value, 10);
      if (Number.isFinite(parsed) && parsed > highestRotationNumber) highestRotationNumber = parsed;
    });
    const nextRotationNumber = highestRotationNumber + 1;

    // Send the nextRotationNumber as a response
    res.json({ nextRotationNumber });
  } catch (error) {
    console.error('Error fetching next rotation number:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
}
const updateRotationSummary = async (req, res) => {
  const userId = req.user.id;
  const rotationNumber = req.body.rotationNumber;
  const rotationTag = req.body.rotationTag;
  const effFromDate = req.body.effFromDate;
  const effToDate = req.body.effToDate;
  const dow = req.body.dow;
  const variant = req.body.selectedVariant;

  try {
    // Find the rotation entry based on rotationNumber
    let rotationEntry = await RotationSummary.findOne({ rotationNumber, userId });

    // If the entry doesn't exist, create a new one with userId
    if (!rotationEntry) {
      rotationEntry = new RotationSummary({ rotationNumber, userId });
    }

    // Update all fields with the new values
    rotationEntry.rotationTag = rotationTag;
    rotationEntry.effFromDt = effFromDate;
    rotationEntry.effToDt = effToDate;
    rotationEntry.dow = dow;
    rotationEntry.variant = variant;

    // Save the updated/created entry to the database
    await rotationEntry.save();

    res.status(201).json({ message: `RotationSummary updated` });
  } catch (error) {
    console.log(error);
    res.status(500).json({ error: "An error occurred while updating data" });
  }
};
const addRotationDetailsFlgtChange = async (req, res) => {
  let savedRotationDetails = null;
  const rollbackSavedRotationDetails = async () => {
    if (!savedRotationDetails?._id) return;
    try {
      await RotationDetails.deleteOne({ _id: savedRotationDetails._id, userId: req.user.id });
    } catch (rollbackError) {
      console.error('Error rolling back rotation detail:', rollbackError);
    }
  };

  try {

    const userId = req.user.id;
    req.body = await prepareRotationLeg(req.body, userId);
    const {
      arrStn,
      bt,
      depNumber,
      depStn,
      dow,
      effFromDate,
      effToDate,
      flightNumber,
      rotationNumber,
      std,
      variant,
    } = req.body;

    console.log("effFromDate " + effFromDate)
    console.log("effToDate " + effToDate)
    // Find dates between effFromDate and effToDate with the given dow
    const startEffDate = utcDateOnly(effFromDate);
    const endEffDate = utcDateOnly(effToDate);
    if (!startEffDate || !endEffDate || startEffDate > endEffDate) {
      return res.status(400).json({ message: "Invalid rotation effective date range", flightNumber });
    }
    // Create separate copies for adjusted date range queries (avoid mutating originals)
    const queryStartDate = new Date(startEffDate);
    const queryEndDate = new Date(endEffDate);

    console.log("startEffDate " + startEffDate)
    console.log("endEffDate " + endEffDate)

    const daysOfWeekStrings = dayNamesForDow(dow);
    if (daysOfWeekStrings.length === 0) {
      return res.status(400).json({ message: "Invalid rotation DOW", flightNumber });
    }


    // timezone = timezone ? timezone : "Asia/Kolkata";

    // DOW is ISO-style (1=Mon ... 7=Sun). Generate at UTC midnight so the
    // selected calendar dates match the occurrence records exactly.
    const datesInRange = occurrenceDates(effFromDate, effToDate, dow);

    //correction for end Dates - use query copies to avoid mutating originals
    queryEndDate.setUTCDate(queryEndDate.getUTCDate() + 1);
    queryEndDate.setUTCHours(0, 0, 0, 0);

    console.log("After correct startEffDate " + startEffDate)
    console.log("After correct endEffDate " + endEffDate)

    // Step 2: Exclude these networkIds from your query
    const existingFlights = await Flights.find({
      userId,
      arrStn,
      bt,
      depStn,
      day: { $in: daysOfWeekStrings },
      date: { $in: datesInRange },
      flight: flightNumber,
      std,
      variant,
    });

    const hasValidRotationNumber = existingFlights.some(flight => flight.rotationNumber && !isNaN(Number(flight.rotationNumber)));

    if (hasValidRotationNumber) {
      // If any flight already has a valid rotationNumber, no updates should occur
      return res.status(400).json({ message: 'Some flights already have a valid rotationNumber, no updates will be made.' });
    }

    const networkIdToCheck = existingFlights.length > 0 ? existingFlights[0].networkId : "";
    const allFlightsWithSameNetworkId = await Flights.find({
      networkId: networkIdToCheck
    }).select("date").lean();

    // Use query copies for range comparisons (don't mutate originals)
    queryStartDate.setUTCHours(0, 0, 0, 0);

    const existingFlightsDates = existingFlights.map(flight => flight.date);
    const allFlightsWithSameNetworkIdDates = allFlightsWithSameNetworkId.map(flight => flight.date);

    // Check if existingFlightDates is a subset of allFlightDates
    const networkDateTimes = new Set(allFlightsWithSameNetworkIdDates.map(d => d.getTime()));
    const isSubset = existingFlightsDates.every(date => networkDateTimes.has(date.getTime()));

    // check for date ranges
    const { min: minDate, max: maxDate } = minMaxTime(allFlightsWithSameNetworkIdDates.map(d => d.getTime()));

    // Convert dates to milliseconds for comparison
    const startEffDateInMillis = queryStartDate.getTime();
    const endEffDateInMillis = queryEndDate.getTime();

    // Check if rotation date range fits within the existing flight date range
    const isDateRangeValid = startEffDateInMillis >= minDate && endEffDateInMillis <= maxDate;

    // Check if ALL flights with same networkId fall within the rotation's effective date range
    const allDatesInRange = allFlightsWithSameNetworkId.length > 0 && allFlightsWithSameNetworkId.every((flight) => {
      const flightDate = new Date(flight.date);
      return flightDate >= queryStartDate && flightDate <= queryEndDate;
    });

    console.log("isSubset : " + isSubset)
    console.log("startEffDateInMillis : " + startEffDateInMillis)
    console.log("minDate : " + minDate)
    console.log("endEffDateInMillis : " + endEffDateInMillis)
    console.log("maxDate : " + maxDate)
    console.log("existingFlights.length : " + existingFlights.length)
    console.log("isDateRangeValid : " + isDateRangeValid)
    console.log("allFlightsWithSameNetworkId.length : " + allFlightsWithSameNetworkId.length)
    console.log("allFlightsWithSameNetworkId : " + allFlightsWithSameNetworkIdDates)
    console.log("allDatesInRange : " + allDatesInRange)

    const existingFlightsIds = existingFlights.map(flight => flight._id.toString());
    const allFlightsIds = allFlightsWithSameNetworkId.map(flight => flight._id.toString());

    if (existingFlights.length === 0) {
      // Case A: No row is found — populate new flights in Master table
      savedRotationDetails = await addRotationDetails(req);
      const { AddDataFromRotations } = require('./dataController');
      const addDataResult = await AddDataFromRotations(req, res);
      if (!addDataResult?.success) {
        await rollbackSavedRotationDetails();
        return res.status(500).json({ message: 'Error creating rotation network data', flightNumber });
      }

      // Update RotationSummary totals
      await updateRotationSummaryTotals(userId, rotationNumber);

      return res.status(200).json({ message: 'RotationNumber updated successfully for existing flights.', data: savedRotationDetails });

    } else if ((networkIdToCheck && isSubset && isDateRangeValid) || (existingFlightsIds.every(id => allFlightsIds.includes(id)) && allDatesInRange)) {
      // Case B: Rows found for all dates — update rotationNumber in existing flights
      savedRotationDetails = await addRotationDetails(req);

      const historyPromises = existingFlights.map(async (flight) => {
        const flightHistory = new FlightHistory({
          ...flight._doc,
          addedByRotation: `${rotationNumber}-${depNumber - 1}`,
          flightId: flight._id
        });
        await flightHistory.save();

        await Flights.findByIdAndUpdate(flight._id, {
          rotationNumber: rotationNumber,
          addedByRotation: `${rotationNumber}-${depNumber}`
        });
      });

      await Promise.all(historyPromises);

      // Update RotationSummary totals
      await updateRotationSummaryTotals(userId, rotationNumber);

      return res.status(200).json({ message: 'RotationNumber updated successfully for existing flights.', data: savedRotationDetails });
    } else {
      // Case C: Rows found on at least one date — erase and repopulate
      const result = await eraseAndRepopulateMasterTable(
        req, res, userId, arrStn, bt, depNumber, depStn,
        datesInRange, flightNumber, std, variant,
        rotationNumber, existingFlights
      );

      if (result.success) {
        savedRotationDetails = await addRotationDetails(req);

        // Update RotationSummary totals
        await updateRotationSummaryTotals(userId, rotationNumber);
        return res.status(200).json({ message: 'Master table erased and repopulated successfully.', data: savedRotationDetails });
      } else {
        return res.status(500).json({ message: 'Error erasing and repopulating master table', flightNumber });
      }
    }

  } catch (error) {
    if (error instanceof ScheduleValidationError) return res.status(400).json({ message: error.message, field: error.field });
    console.error('Error modifying flights:', error);
    await rollbackSavedRotationDetails();
    return res.status(500).json({ success: false, message: 'An error occurred while modifying flights.' });
  }
};
// Helper: update RotationSummary computed totals after adding a rotation detail
const updateRotationSummaryTotals = async (userId, rotationNumber) => {
  try {
    const details = await RotationDetails.find({ rotationNumber, userId });
    let totalBtMinutes = 0;
    let totalGtMinutes = 0;

    details.forEach(d => {
      if (d.bt && /^\d{2}:\d{2}$/.test(d.bt)) {
        const [h, m] = d.bt.split(':').map(Number);
        totalBtMinutes += h * 60 + m;
      }
      if (d.gt && /^\d{2}:\d{2}$/.test(d.gt)) {
        const [h, m] = d.gt.split(':').map(Number);
        totalGtMinutes += h * 60 + m;
      }
    });

    const bhTotal = `${Math.floor(totalBtMinutes / 60).toString().padStart(2, '0')}:${(totalBtMinutes % 60).toString().padStart(2, '0')}`;
    const gtTotal = `${Math.floor(totalGtMinutes / 60).toString().padStart(2, '0')}:${(totalGtMinutes % 60).toString().padStart(2, '0')}`;
    const totalMinutes = totalBtMinutes + totalGtMinutes;
    const rotationTotalTime = `${Math.floor(totalMinutes / 60).toString().padStart(2, '0')}:${(totalMinutes % 60).toString().padStart(2, '0')}`;

    // Compute firstDepLastArr
    const firstDep = details.length > 0 ? details[0].depStn : '';
    const lastArr = details.length > 0 ? details[details.length - 1].arrStn : '';
    const firstDepLastArr = firstDep && lastArr ? `${firstDep}-${lastArr}` : '';

    await RotationSummary.findOneAndUpdate(
      { rotationNumber, userId },
      { bhTotal, gtTotal, rotationTotalTime, firstDepLastArr },
      { upsert: false }
    );
  } catch (error) {
    console.error('Error updating RotationSummary totals:', error);
  }
};

const deleteCompleteRotation = async (req, res) => {
  const userId = req.user.id;
  const rotationNumber = req.body.rotationNumber;
  const selectedVariant = req.body.selectedVariant;
  const totalDepNumber = req.body.totalDepNumber;

  try {
    for (let depNumber = totalDepNumber; depNumber > 0; depNumber--) {
      const addedByRotationPrev = `${rotationNumber}-${depNumber - 1}`;
      const addedByRotationCurrent = `${rotationNumber}-${depNumber}`;

      const sectorHistoryEntries = await SectorHistory.find({
        addedByRotation: addedByRotationPrev,
        userId: userId
      });

      const flightHistoryEntries = await FlightHistory.find({
        addedByRotation: addedByRotationPrev,
        userId: userId
      });

      const dataHistoryEntries = await DataHistory.find({
        addedByRotation: addedByRotationPrev,
        userId: userId
      });

      const stationHistoryEntries = await StationsHistory.find({
        addedByRotation: addedByRotationPrev,
        userId: userId
      });

      for (const sectorHistoryEntry of sectorHistoryEntries) {
        let sectorEntryData = { ...sectorHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete sectorEntryData.addedByRotation;
        }

        await Sector.deleteOne({ _id: sectorEntryData.sectorId });

        // If entry exists, add it to the sector schema
        await Sector.create(sectorEntryData);
        await SectorHistory.deleteOne({ _id: sectorHistoryEntry._id });
      }

      for (const flightHistoryEntry of flightHistoryEntries) {
        let flightEntryData = { ...flightHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete flightEntryData.addedByRotation;
          flightEntryData.rotationNumber = null;
        }

        await Flights.deleteOne({ _id: flightHistoryEntry.flightId });

        // If entry exists, add it to the flight schema
        await Flights.create(flightEntryData);
        await FlightHistory.deleteOne({ _id: flightHistoryEntry._id });
      }

      for (const dataHistoryEntry of dataHistoryEntries) {
        let dataEntryData = { ...dataHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete dataEntryData.addedByRotation;
        }

        await Data.deleteOne({ _id: dataHistoryEntry.dataId });

        // If entry exists, add it to the data schema
        await Data.create(dataEntryData);
        await DataHistory.deleteOne({ _id: dataHistoryEntry._id });
      }


      for (const stationHistoryEntry of stationHistoryEntries) {
        let stationEntryData = { ...stationHistoryEntry._doc };

        // If depNumber is 1, exclude the addedByRotation field
        if (parseInt(depNumber) === 1) {
          delete stationEntryData.addedByRotation;
        }


        await Stations.deleteOne({ _id: stationHistoryEntry.stationId });

        // If entry exists, add it to the data schema
        await Stations.create(stationEntryData);
        await StationsHistory.deleteOne({ _id: stationHistoryEntry._id });
      }

      // Case A cleanup: if no history entries existed for this dep leg (it was a brand-new
      // flight created directly in the rotation), delete the Data/Flights/Sector it created.
      const hasHistory = (
        flightHistoryEntries.length > 0 ||
        dataHistoryEntries.length > 0 ||
        sectorHistoryEntries.length > 0
      );

      if (!hasHistory) {
        const dataEntriesCreatedByLeg = await Data.find({
          addedByRotation: addedByRotationCurrent,
          userId: userId
        });

        for (const dataEntry of dataEntriesCreatedByLeg) {
          const networkId = dataEntry._id;
          await Flights.deleteMany({ networkId: networkId.toString() });
          await Sector.deleteMany({ networkId: networkId.toString() });
          await Data.deleteOne({ _id: networkId });
        }

        // Also remove any flights directly tagged (fallback)
        await Flights.deleteMany({ addedByRotation: addedByRotationCurrent, userId: userId });
      }
    }

    // Delete entries from RotationDetails model
    await RotationDetails.deleteMany({ rotationNumber: rotationNumber, userId: userId });

    // Delete entries from RotationSummary model
    await RotationSummary.deleteMany({ rotationNumber: rotationNumber, userId: userId });

    // Delete 'Y' for this rotation in RotationOccurrence table
    const rotNumInt = parseInt(rotationNumber);
    if (rotNumInt >= 1 && rotNumInt <= 7) {
      const rotationField = `rotation_${rotNumInt}`;
      await RotationOccurrence.updateMany(
        { [rotationField]: 'Y', userId: userId }, // <-- Added userId constraint
        { $set: { [rotationField]: 'N' } }
      );
    }

    // await createConnections(userId);

    res.status(200).json({ message: `Entries with rotationNumber ${rotationNumber} and userId ${userId} deleted successfully` });
  } catch (error) {
    console.error('Error deleting entries:', error);
    res.status(500).json({ error: 'An error occurred while deleting entries' });
  }
};
const deletePrevInRotation = async (req, res) => {
  const userId = req.user.id;
  const { rotationNumber, selectedVariant, _id, depNumber } = req.body;
  const addedByRotationPrev = `${rotationNumber}-${depNumber - 1}`;
  const addedByRotationCurrent = `${rotationNumber}-${depNumber}`;

  try {

    const sectorHistoryEntries = await SectorHistory.find({ addedByRotation: addedByRotationPrev, userId: userId });
    const flightHistoryEntries = await FlightHistory.find({ addedByRotation: addedByRotationPrev, userId: userId });
    const dataHistoryEntries = await DataHistory.find({ addedByRotation: addedByRotationPrev, userId: userId });
    const stationHistoryEntries = await StationsHistory.find({ addedByRotation: addedByRotationPrev, userId: userId });

    for (const sectorHistoryEntry of sectorHistoryEntries) {
      let sectorEntryData = { ...sectorHistoryEntry._doc };

      // If depNumber is 1, exclude the addedByRotation field
      if (parseInt(depNumber) === 1) {
        delete sectorEntryData.addedByRotation;
      }

      await Sector.deleteOne({ _id: sectorEntryData.sectorId });

      // If entry exists, add it to the sector schema
      await Sector.create(sectorEntryData);
      await SectorHistory.deleteOne({ _id: sectorHistoryEntry._id });

    }

    for (const flightHistoryEntry of flightHistoryEntries) {
      let flightEntryData = { ...flightHistoryEntry._doc };

      // If depNumber is 1, exclude the addedByRotation field
      if (parseInt(depNumber) === 1) {
        // delete Rotation Number also from flight data


        delete flightEntryData.addedByRotation;
        flightEntryData.rotationNumber = null;
      }

      await Flights.deleteOne({ _id: flightHistoryEntry.flightId });
      // If entry exists, add it to the flight schema
      await Flights.create(flightEntryData);
      await FlightHistory.deleteOne({ _id: flightHistoryEntry._id });
    }


    for (const dataHistoryEntry of dataHistoryEntries) {
      let dataEntryData = { ...dataHistoryEntry._doc };

      // If depNumber is 1, exclude the addedByRotation field
      if (parseInt(depNumber) === 1) {
        delete dataEntryData.addedByRotation;
      }

      await Data.deleteOne({ _id: dataHistoryEntry.dataId });

      // If entry exists, add it to the data schema
      await Data.create(dataEntryData);
      await DataHistory.deleteOne({ _id: dataHistoryEntry._id });
    }

    for (const stationHistoryEntry of stationHistoryEntries) {
      let stationEntryData = { ...stationHistoryEntry._doc };

      // If depNumber is 1, exclude the addedByRotation field
      if (parseInt(depNumber) === 1) {
        delete stationEntryData.addedByRotation;
      }

      await Stations.deleteOne({ _id: stationHistoryEntry.stationId });

      // If entry exists, add it to the data schema
      await Stations.create(stationEntryData);
      await StationsHistory.deleteOne({ _id: stationHistoryEntry._id });
    }

    // Case A cleanup: if no history entries existed for this leg (it was a brand-new flight
    // created from the rotation), we must delete the Data/Flights/Sector entries ourselves.
    // This mirrors the effect of deleting from the Network page.
    const hasHistory = (
      flightHistoryEntries.length > 0 ||
      dataHistoryEntries.length > 0 ||
      sectorHistoryEntries.length > 0
    );

    if (!hasHistory) {
      // Find and delete Data entries that were created by THIS rotation leg
      const dataEntriesCreatedByLeg = await Data.find({
        addedByRotation: addedByRotationCurrent,
        userId: userId
      });

      for (const dataEntry of dataEntriesCreatedByLeg) {
        const networkId = dataEntry._id;

        // Delete all Flights tied to this network entry
        await Flights.deleteMany({ networkId: networkId.toString() });

        // Delete the Sector entry tied to this network entry
        await Sector.deleteMany({ networkId: networkId.toString() });

        // Delete the Data entry itself
        await Data.deleteOne({ _id: networkId });
      }

      // Also delete any Flights directly tagged with addedByRotationCurrent
      // (in case they were created without a networkId linkage)
      await Flights.deleteMany({ addedByRotation: addedByRotationCurrent, userId: userId });
    }

    // Delete the document using its _id and userId
    await RotationDetails.deleteOne({ rotationNumber: rotationNumber, depNumber: depNumber, userId: userId });

    if (parseInt(depNumber) === 1) {
      await RotationSummary.deleteMany({ rotationNumber: rotationNumber, userId: userId });
    }

    // await createConnections(userId);

    res.status(200).json({ message: `Entries with rotationNumber ${rotationNumber} and userId ${userId} deleted successfully` });
  } catch (error) {
    console.error('Error deleting entries:', error);
    res.status(500).json({ error: 'An error occurred while deleting entries' });
  }
};

module.exports = {
  prepareRotationLeg,
  deleteRotation,
  singleRotationDetail,
  getRotations,
  getNextRotationNumber,
  updateRotationSummary,
  addRotationDetailsFlgtChange,
  deleteCompleteRotation,
  deletePrevInRotation
};

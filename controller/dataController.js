const User = require("../model/userSchema");
const Data = require("../model/dataSchema");
const Assignment = require("../model/assignment");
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
const CostConfig = require("../model/costConfigSchema");
const { normalizeCostConfig, computeCategoryFlightCostsBatch: computeFlightCostsBatch } = require("../utils/costLogic");
const { categoryFilter, normalizeCategory } = require("../utils/flightCategory");
const { withActualsReferenceData } = require("../utils/actualsReferenceData");
const { COST_COMPONENTS, COST_PERSIST_FIELDS } = require("../utils/costFields");
const { buildMaintenanceReserveContext } = require("../utils/maintenanceReserveContext");
const { purgeStaleAssignmentsForUser, revalidateAssignmentsForUser } = require("../utils/assignmentSync");
const { scopedUserQuery } = require("./accessScope");
const { createDateRangeIndex, minMaxTime } = require("../utils/dateRangeIndex");
const { syncPooForUserDates } = require("./pooController");

const { loadStations, prepareSchedule, runPlannedWrites, TIMING_INPUTS } = require("../services/plannedSchedule");
const { dateKey, ScheduleValidationError, scheduleTimingFields } = require("../utils/scheduleTimes");
const { flightTrafficMetrics } = require("../utils/trafficMetrics");

const createConnections = require('../helper/createConnections');


moment.tz.setDefault("America/New_York");

async function syncPooAfterSourceChange(userId, dates, context) {
  try {
    await syncPooForUserDates({ userId, dates });
  } catch (error) {
    console.error(`Failed to sync POO after ${context}:`, error);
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

const { deleteRotation, prepareRotationLeg } = require('./rotationController');
function getScheduleError(error, res) {
  if (error.code === 11000 && error.keyPattern?.scheduleKey) {
    return res.status(409).json({ message: "A network schedule with these operating details already exists." });
  }
  if (error instanceof ScheduleValidationError || error.name === "ValidationError" || error.name === "CastError") {
    return res.status(400).json({ message: error.message, field: error.field });
  }
  return null;
}

async function previewSchedule(req, res) {
  try {
    if (req.body.rotationNumber != null) {
      const row = await prepareRotationLeg(req.body, req.user.id);
      return res.json({ ...scheduleTimingFields(row), operatingDate: row.operatingDate, varies: row.varies });
    }
    const plan = prepareSchedule(req.body, await loadStations(req.user.id), {}, { timingOnly: true });
    const first = scheduleTimingFields(plan.first);
    const varies = plan.occurrences.some((row) => row.sta !== first.sta || row.arrivalDayOffset !== first.arrivalDayOffset);
    return res.json({ ...first, operatingDate: dateKey(plan.first.date), varies });
  } catch (error) {
    return getScheduleError(error, res) || res.status(500).json({ message: "Could not calculate the schedule." });
  }
}

async function persistNetworkSchedule(req, rotation = false) {
  const body = req.body;
  const userId = req.user.id;
  const link = rotation ? {
    rotationNumber: body.rotationNumber,
    addedByRotation: `${body.rotationNumber}-${body.depNumber}`,
  } : {};
  return runPlannedWrites(async (session) => {
    const data = new Data({
      ...Object.fromEntries([
        "depStn", "arrStn", "std", "bt", "sta", "arrivalDayOffset", "variant", "dow",
        "userTag1", "userTag2", "remarks1", "remarks2", "sourceSerialNo",
        "beyond1", "beyond2", "behind1", "behind2", "timeZone",
      ].map((key) => [key, body[key]])),
      flight: body.flight || body.flightNumber,
      effFromDt: dateKey(body.effFromDt || body.effFromDate),
      effToDt: dateKey(body.effToDt || body.effToDate),
      domINTL: String(body.domINTL || body.domIntl || "").toLowerCase(),
      userId, ...link,
    });
    await data.save({ session });
    const sector = new Sector({
      ...Object.fromEntries([
        "variant", "std", "bt", "sta", "arrivalDayOffset", "dow", "flight", "sourceSerialNo",
        "userTag1", "userTag2", "remarks1", "remarks2", "beyond1", "beyond2", "behind1", "behind2", "domINTL",
      ].map((key) => [key, data[key]])),
      sector1: data.depStn, sector2: data.arrStn, fromDt: data.effFromDt, toDt: data.effToDt,
      userId, networkId: String(data._id), ...link,
    });
    await sector.save({ session });
    return data;
  });
}

async function syncNewNetwork(data, context) {
  const flights = await Flights.find({ userId: data.userId, networkId: String(data._id) }).select("date").lean();
  await syncPooAfterSourceChange(data.userId, flights.map((row) => row.date), context);
}

const AddData = async (req, res) => {
  try {
    const data = await persistNetworkSchedule(req);
    await syncNewNetwork(data, "network create");
    res.status(201).json({ message: "Data created successfully", data: await Data.findById(data._id).lean() });
  } catch (error) {
    if (getScheduleError(error, res)) return;
    console.error("Error while saving data:", error);
    res.status(500).json({ error: "An error occurred while creating data" });
  }
};

const AddDataFromRotations = async (req) => {
  try {
    const data = await persistNetworkSchedule(req, true);
    await syncNewNetwork(data, "rotation network create");
    return { success: true, data };
  } catch (error) {
    if (error instanceof ScheduleValidationError) return { success: false, validationMessage: error.message };
    console.error("Error while saving rotation data:", error);
    return { success: false };
  }
};

const getData = async (req, res) => {
  try {
    const data = await Data.find(scopedUserQuery(req));
    res.json(data);
  } catch (error) {
    res.status(500).json({ error: "Internal server error" });
  }
};
const deleteFlightsAndUpdateSectors = async (req, res) => {
  try {
    // Read ids from the request body instead of URL parameters
    const { ids } = req.body;

    // Safety check to ensure ids array is present
    if (!ids || !Array.isArray(ids) || ids.length === 0) {
      return res.status(400).json({ error: "No valid IDs provided for deletion" });
    }

    // Fetch the documents being deleted
    const documentsToDelete = await Data.find(scopedUserQuery(req, { _id: { $in: ids } }));

    // Construct an array of unique station names to delete
    const stationNamesToDelete = [...documentsToDelete.flatMap(doc => [doc.arrStn, doc.depStn])];

    const userId = req.user.id;
    // Delete stations only if they are not present in other documents for the same user.
    // Equivalent to decrementing once per occurrence and deleting when freq reaches 1,
    // but with one read and one bulk write instead of two round trips per station.
    const stationOccurrences = new Map();
    stationNamesToDelete.forEach((stationName) => {
      stationOccurrences.set(stationName, (stationOccurrences.get(stationName) || 0) + 1);
    });
    const stations = await Stations.find({ stationName: { $in: [...stationOccurrences.keys()] }, userId })
      .select("stationName freq")
      .lean();
    const stationOps = [];
    const seenStationNames = new Set();
    stations.forEach((station) => {
      if (seenStationNames.has(station.stationName)) return;
      seenStationNames.add(station.stationName);
      const occurrences = stationOccurrences.get(station.stationName) || 0;
      const filter = { stationName: station.stationName, userId };
      if (typeof station.freq === "number" && station.freq >= 1 && station.freq <= occurrences) {
        stationOps.push({ deleteOne: { filter } });
      } else {
        stationOps.push({ updateOne: { filter, update: { $inc: { freq: -occurrences } } } });
      }
    });
    if (stationOps.length > 0) {
      await Stations.bulkWrite(stationOps, { ordered: true });
    }

    const result = await Data.deleteMany(scopedUserQuery(req, { _id: { $in: ids } }));

    const flightsToDelete = await Flights.find(scopedUserQuery(req, { networkId: { $in: ids } }))
      .select("date rotationNumber flight")
      .lean();
    const deletedFlightDates = flightsToDelete.map((flight) => flight.date);

    const rotationNumbersToDelete = [...new Set(flightsToDelete
      .filter(flight => flight.rotationNumber !== undefined) // Exclude undefined values
      .map(flight => flight.rotationNumber)
    )];

    const flgtDelCount = await Flights.deleteMany(scopedUserQuery(req, { networkId: { $in: ids } }));
    const flightNumbersToDelete = [...new Set(flightsToDelete
      .map(flight => String(flight.flight || "").trim().toUpperCase())
      .filter(Boolean)
    )];

    if (flightNumbersToDelete.length > 0) {
      await Assignment.deleteMany({
        source: { $ne: "ACTUALS" },
        userId,
        flightNumber: { $in: flightNumbersToDelete }
      });
    }

    await purgeStaleAssignmentsForUser({ userId });

    // Delete entries from RotationDetails model
    await RotationDetails.deleteMany({ rotationNumber: { $in: rotationNumbersToDelete }, userId });

    // Delete entries from RotationSummary model
    await RotationSummary.deleteMany({ rotationNumber: { $in: rotationNumbersToDelete }, userId });

    if (result.deletedCount === 0) {
      return res.status(404).json({ error: "Data not found" });
    }

    await Sector.deleteMany(scopedUserQuery(req, { networkId: { $in: ids } }));

    // await createConnections(userId);
    await syncPooAfterSourceChange(userId, deletedFlightDates, "network delete");

    res.json({
      message: "Data deleted successfully",
      deletedData: result,
    });

  } catch (error) {
    console.error(error);
    res.status(500).json({ error: "Internal server error" });
  }
};
const downloadExpenses = async (req, res) => {
  try {
    const userId = req.user.id;
    const costConfig = normalizeCostConfig(await CostConfig.findOne({ userId }).lean() || {});
    const actualTimes = normalizeCategory(req.query.category) !== "Planned";
    const workbook = new exceljs.stream.xlsx.WorkbookWriter({
      stream: res,
      useSharedStrings: true, // Reduce memory footprint
      useStyles: true, // Only enable styles if needed
    });

    const worksheet = workbook.addWorksheet("My-Product");

    // Define columns
    worksheet.columns = [
      { header: "S no.", key: "s_no" },
      { header: "Date", key: "date" },
      { header: "Day", key: "day" },
      { header: "Flight #.", key: "flight" },
      { header: "Dep Stn", key: "depStn" },
      { header: actualTimes ? "ATD(LT)." : "STD(LT).", key: "std" },
      { header: "BT", key: "bt" },
      { header: "FT", key: "ft" },             // NEW: FT inserted between BT and STA
      { header: actualTimes ? "ATA(LT)" : "STA(LT)", key: "sta" },
      { header: "Arr Stn.", key: "arrStn" },
      { header: "Sector.", key: "sector" },
      { header: "ACFT", key: "acftType" },
      { header: "BH", key: "bh" },             // NEW: BH inserted between ACFT and FH
      { header: "FH", key: "fh" },
      { header: "Variant.", key: "variant" },
      { header: "Seats.", key: "seats" },
      { header: "Cargo Cap", key: "CargoCapT" },
      { header: "Dist", key: "dist" },
      { header: "Pax", key: "pax" },
      { header: "Cargo T", key: "CargoT" },
      { header: "ASK", key: "ask" },
      { header: "RSK", key: "rsk" },
      { header: "Cargo ATK", key: "cargoAtk" },
      { header: "Cargo RTK", key: "cargoRtk" },
      { header: "Engine fuel consumption", key: "engineFuelConsumption" },
      { header: "Engine fuel cost", key: "engineFuelCost" },
      { header: "Engine fuel cost CCY", key: "engineFuelCostCCY" },
      { header: "Engine fuel cost RCCY", key: "engineFuelCostRCCY" },
      { header: "Maintenance reserve contribution", key: "maintenanceReserveContribution" },
      { header: "Maintenance reserve contribution CCY", key: "maintenanceReserveContributionCCY" },
      { header: "Maintenance reserve contribution RCCY", key: "maintenanceReserveContributionRCCY" },
      { header: "Transit maintenance", key: "transitMaintenance" },
      { header: "Transit maintenance CCY", key: "transitMaintenanceCCY" },
      { header: "Transit maintenance RCCY", key: "transitMaintenanceRCCY" },
      { header: "Other maintenance", key: "otherMaintenance" },
      { header: "Other maintenance CCY", key: "otherMaintenanceCCY" },
      { header: "Other maintenance RCCY", key: "otherMaintenanceRCCY" },
      { header: "Navigation", key: "navigation" },
      { header: "Navigation CCY", key: "navigationCCY" },
      { header: "Navigation RCCY", key: "navigationRCCY" },
      { header: "Airport", key: "airport" },
      { header: "Airport CCY", key: "airportCCY" },
      { header: "Airport RCCY", key: "airportRCCY" },
      { header: "Other DOC", key: "otherDoc" },
      { header: "Other DOC CCY", key: "otherDocCCY" },
      { header: "Other DOC RCCY", key: "otherDocRCCY" },
      { header: "APU fuel cost", key: "apuFuelCost" },
      { header: "APU fuel cost CCY", key: "apuFuelCostCCY" },
      { header: "APU fuel cost RCCY", key: "apuFuelCostRCCY" },
      { header: "MR monthly", key: "mrMonthly" },
      { header: "MR monthly CCY", key: "mrMonthlyCCY" },
      { header: "MR monthly RCCY", key: "mrMonthlyRCCY" },
      { header: "Qualifying Sch Mx Events", key: "qualifyingSchMxEvents" },
      { header: "Qualifying Sch Mx Events CCY", key: "qualifyingSchMxEventsCCY" },
      { header: "Qualifying Sch Mx Events RCCY", key: "qualifyingSchMxEventsRCCY" },
      { header: "Other Mx expenses", key: "otherMxExpenses" },
      { header: "Other Mx expenses CCY", key: "otherMxExpensesCCY" },
      { header: "Other Mx expenses RCCY", key: "otherMxExpensesRCCY" },
      { header: "Rotable changes", key: "rotableChanges" },
      { header: "Rotable changes CCY", key: "rotableChangesCCY" },
      { header: "Rotable changes RCCY", key: "rotableChangesRCCY" },
      { header: "Crew Allowances", key: "crewAllowances" },
      { header: "Layover cost", key: "layoverCost" },
      { header: "Crew positioning cost", key: "crewPositioningCost" },
      { header: "Dom / INTL", key: "domIntl" },
      { header: "MSN", key: "msn" },
      { header: "ENG1 ESN", key: "eng1Esn" },
      { header: "ENG2 ESN", key: "eng2Esn" },
      { header: "APUN", key: "apun" },
      { header: "User Tag 1", key: "userTag1" },
      { header: "User Tag 2", key: "userTag2" },
      { header: "Remarks 1", key: "remarks1" },
      { header: "Remarks 2", key: "remarks2" },
      { header: "Rotations #", key: "rotationNumber" },
      { header: "Data warnings", key: "importWarnings" },
    ];

    // Set response headers for download
    res.setHeader(
      "Content-Type",
      "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    );
    res.setHeader("Content-Disposition", `attachment; filename=FLGTs_${normalizeCategory(req.query.category)}.xlsx`);

    let count = 1;
    const existingExportKeys = new Set(worksheet.columns.map(column => column.key));
    worksheet.columns = [...worksheet.columns.map(column => ({ header: column.header, key: column.key })),
      { header: "Category", key: "category" },
      { header: "Arrival local date", key: "arrivalDate" },
      { header: "Arrival day offset", key: "arrivalDayOffset" }, ...COST_PERSIST_FIELDS.filter(field => !existingExportKeys.has(field) && field !== "mrDebug" && field !== "snList")
        .map(field => ({ header: field.replace(/([a-z0-9])([A-Z])/g, "$1 $2").replace(/([^0-9])([123])(?= |$)/g, "$1 $2").replace(/^./, letter => letter.toUpperCase()), key: field }))];
    const products = await Flights.find({ userId, ...categoryFilter(req.query.category) }).lean();
    const mrContext = await buildMaintenanceReserveContext(userId, products);
    const enrichedProducts = computeFlightCostsBatch(products, { ...costConfig, ...mrContext });

    for (const excelProduct of enrichedProducts.map(withActualsReferenceData)) {
      const row = {
        s_no: count,
        ...excelProduct,
        date: excelProduct.date ? new Date(excelProduct.date).toISOString().split("T")[0] : "",
        ft: excelProduct.ft || "",
        acftType: excelProduct.aircraft?.registration || excelProduct.acftType || "",
        importWarnings: (excelProduct.importWarnings || []).join("; "),
        bh: excelProduct.bh ? parseFloat(excelProduct.bh) : 0,
        fh: excelProduct.fh ? parseFloat(excelProduct.fh) : 0,
        ...flightTrafficMetrics(excelProduct),
        CargoCapT: parseFloat(excelProduct.CargoCapT) || 0,
        CargoT: parseFloat(excelProduct.CargoT) || 0,
        cargoAtk: excelProduct.cargoAtk == null ? null : Number(excelProduct.cargoAtk),
        cargoRtk: excelProduct.cargoRtk == null ? null : Number(excelProduct.cargoRtk),
      };

      worksheet.addRow(row).commit();
      count++;
    }

    worksheet.commit();
    await workbook.commit();
  } catch (error) {
    console.error(error);
    res.status(500).send("An error occurred while generating the file.");
  }
};


// const downloadExpenses = async (req, res) => {
//   try {
//     const userId = req.user.id;
//     const workbook = new exceljs.Workbook();
//     const worksheet = workbook.addWorksheet("My-Product");

//     worksheet.columns = [
//       { header: "S no.", key: "s_no" },
//       { header: "Date", key: "date" },
//       { header: "Day", key: "day" },
//       { header: "Flight #.", key: "flight" },
//       { header: "Dep Stn", key: "depStn" },
//       { header: "STD(LT).", key: "std" },
//       { header: "BT", key: "bt" },
//       { header: "STA(LT)", key: "sta" },
//       { header: "Arr Stn.", key: "arrStn" },
//       { header: "Sector.", key: "sector" },
//       { header: "Variant.", key: "variant" },
//       { header: "Seats.", key: "seats" },
//       { header: "Cargo Cap", key: "CargoCapT" },
//       { header: "Dist", key: "dist" },
//       { header: "Pax", key: "pax" },
//       { header: "Cargo T", key: "CargoT" },
//       { header: "ASK", key: "ask" },
//       { header: "RSK", key: "rsk" },
//       { header: "Cargo ATK", key: "cargoAtk" },
//       { header: "Cargo RTK", key: "cargoRtk" },
//       { header: "Dom / INTL", key: "domIntl" },
//       { header: "User Tag 1", key: "userTag1" },
//       { header: "User Tag 2", key: "userTag2" },
//       { header: "Remarks 1", key: "remarks1" },
//       { header: "Remarks 2", key: "remarks2" },
//       { header: "Rotations #", key: "rotationNumber" },
//     ];

//     let count = 1;
//     const productData = await Flights.find({ userId });
//     productData.forEach((product) => {

//       var excelProduct = {};
//       excelProduct.s_no = count;


//       for (var key in product) {
//         if (key === 'seats' || key === 'CargoCapT' || key === 'dist' || key === 'pax' || key === 'CargoT' || key === 'ask' || key === 'rsk' || key === 'cargoAtk' || key === 'cargoRtk' || key === 'rotationNumber') {
//           // Convert to Float for specific fields
//           excelProduct[key] = parseFloat(product[key]);
//         } else {
//           // Leave other fields as strings
//           excelProduct[key] = product[key];

//         }
//       }

//       worksheet.addRow(excelProduct);
//       worksheet.getCell(`S${count + 1}`).numFmt = '0.00';
//       worksheet.getCell(`T${count + 1}`).numFmt = '0.00';
//       count++;
//     });
//     worksheet.getRow(1).eachCell((cell) => {
//       cell.font = { bold: true };
//     });

//     res.setHeader(
//       "Content-Type",
//       "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
//     );
//     res.setHeader("Content-Disposition", `attachment; filename=FLGTs.xlsx`);

//     await workbook.xlsx.write(res);

//     res.status(200).end();
//   } catch (error) {
//     console.log(error);
//   }
// };
const updateData = async (req, res) => {
  try {
    const { id } = req.params;
    const userId = req.user.id;

    if (!id) {
      return res.status(400).json({ message: "ID is required" });
    }

    // Convert comma separated IDs to array
    const idArray = [...new Set(id.split(",").map((item) => item.trim()))];

    const updatedFlights = [];
    const datesToSync = [];

    const allowedFields = new Set([
      ...TIMING_INPUTS, "flight", "variant", "sta", "arrivalDayOffset", "effFromDate", "effToDate",
      "domINTL", "userTag1", "userTag2", "remarks1", "remarks2", "sourceSerialNo",
      "beyond1", "beyond2", "behind1", "behind2",
    ]);
    const updatePayloadFromBody = {};
    Object.entries(req.body).forEach(([key, value]) => {
      if (
        allowedFields.has(key) &&
        value !== undefined &&
        value !== null &&
        value !== "" &&
        typeof value !== "function"
      ) {
        updatePayloadFromBody[key] = value;
      }
    });

    const scheduleUpdateFields = [
      "effFromDt",
      "effFromDate",
      "effToDt",
      "effToDate",
      "dow",
    ];
    const ignoredUpdateFields = [
      "timeZone",
      "timezone",
    ];
    const payloadKeys = Object.keys(updatePayloadFromBody);
    const hasScheduleUpdate = payloadKeys.some((key) => scheduleUpdateFields.includes(key));
    const shouldRevalidateAssignments = payloadKeys.some((key) => (
      !scheduleUpdateFields.includes(key) && !ignoredUpdateFields.includes(key)
    ));
    const shouldControllerRevalidateAssignments = shouldRevalidateAssignments && !hasScheduleUpdate;

    // The payload is the same for every row, so normalise it once.
    const updatePayload = { ...updatePayloadFromBody };
    if (updatePayload.domINTL) {
      updatePayload.domINTL = updatePayload.domINTL.toLowerCase();
    }
    for (const [field, alias] of [["effFromDt", "effFromDate"], ["effToDt", "effToDate"]]) {
      if (Object.hasOwn(updatePayload, field) || Object.hasOwn(updatePayload, alias)) {
        updatePayload[field] = dateKey(updatePayload[field] ?? updatePayload[alias]);
        if (!updatePayload[field]) throw new ScheduleValidationError("Enter a valid effective date.", field);
      }
      delete updatePayload[alias];
    }
    const hasUpdatePayload = Object.keys(updatePayload).length > 0;
    const plans = new Map();

    if (hasUpdatePayload) {
      const existingRows = await Data.find(scopedUserQuery(req, { _id: { $in: idArray } })).lean();
      if (existingRows.length !== idArray.length) return res.status(404).json({ message: "Data not found" });
      const stationsByUser = new Map();
      for (const row of existingRows) {
        const planningFields = [...TIMING_INPUTS, "sta", "arrivalDayOffset", "flight", "variant"];
        const changed = planningFields.some((field) => {
          if (!Object.hasOwn(updatePayload, field)) return false;
          const oldValue = field.startsWith("eff") ? dateKey(row[field]) : row[field];
          return String(oldValue ?? "") !== String(updatePayload[field]);
        });
        if (!changed) continue;
        if (!stationsByUser.has(row.userId)) stationsByUser.set(row.userId, await loadStations(row.userId));
        const plan = prepareSchedule({ ...row, ...updatePayload }, stationsByUser.get(row.userId), updatePayload);
        plans.set(String(row._id), { plan, row, planningFields });
      }
    }

    // userIds whose assignments the row hooks asked to purge/revalidate.
    const deferredAssignmentSync = { purge: new Set(), revalidate: new Set() };

    for (const dataId of idArray) {
      const existingFlightsForNetwork = await Flights.find(scopedUserQuery(req, { networkId: dataId }))
        .select("date rotationNumber userId")
        .lean();
      datesToSync.push(...existingFlightsForNetwork.map((flight) => flight.date));

      // -------------------------------
      // 1️⃣ Handle rotation deletion
      // -------------------------------
      const flightWithRotation = existingFlightsForNetwork.find((flight) => (
        flight.rotationNumber !== undefined && flight.rotationNumber !== null
      ));

      if (flightWithRotation) {

        const rotationNumber = flightWithRotation.rotationNumber;

        const result = await RotationDetails.aggregate([
          { $match: { rotationNumber: rotationNumber, userId: flightWithRotation.userId || userId } },
          { $sort: { depNumber: -1 } },
          { $limit: 1 },
          { $project: { depNumber: 1 } }
        ]);

        if (result.length > 0) {
          const depNumber = result[0].depNumber;

          await deleteRotation(userId, rotationNumber, depNumber);
        }
      }

      // If nothing to update
      if (!hasUpdatePayload) {
        continue;
      }

      // -------------------------------
      // 3️⃣ Atomic Safe Update
      // -------------------------------
      const preflight = plans.get(dataId);
      const query = scopedUserQuery(req, { _id: dataId });
      if (preflight) {
        for (const field of preflight.planningFields) query[field] = preflight.row[field] ?? null;
      }
      const updatedData = await Data.findOneAndUpdate(
        query,
        { $set: updatePayload },
        {
          new: true,
          runValidators: true,
          skipAssignmentResync: shouldControllerRevalidateAssignments,
          deferAssignmentSync: true,
        }
      ).withSchedulePlan(plans.get(dataId)?.plan);

      if (!updatedData) {
        return res.status(preflight ? 409 : 404).json({
          message: preflight ? "This schedule changed while you were editing. Reopen it and try again." : "Data not found",
        });
      }

      const rowSync = updatedData.$locals?.deferredAssignmentSync;
      if (rowSync?.purge) deferredAssignmentSync.purge.add(String(updatedData.userId));
      if (rowSync?.revalidate) deferredAssignmentSync.revalidate.add(String(updatedData.userId));

      updatedFlights.push(updatedData);
    }

    for (const ownerUserId of deferredAssignmentSync.purge) {
      try {
        await purgeStaleAssignmentsForUser({ userId: ownerUserId });
      } catch (purgeError) {
        console.error("Assignment purge failed after master update:", purgeError);
      }
    }

    const currentFlightsForNetworks = await Flights.find(scopedUserQuery(req, { networkId: { $in: idArray } }))
      .select("date")
      .lean();
    datesToSync.push(...currentFlightsForNetworks.map((flight) => flight.date));

    for (const ownerUserId of deferredAssignmentSync.revalidate) {
      try {
        await revalidateAssignmentsForUser({ userId: ownerUserId });
      } catch (revalidationError) {
        console.error("Assignment revalidation failed after master update:", revalidationError);
      }
    }

    if (shouldControllerRevalidateAssignments) {
      try {
        await revalidateAssignmentsForUser({ userId: req.user.id });
      } catch (revalidationError) {
        console.error("Assignment revalidation failed after master update:", revalidationError);
      }
    }

    await syncPooAfterSourceChange(userId, datesToSync, "network update");

    return res.json({
      updatedFlights,
      message: "Data Updated successfully"
    });

  } catch (error) {
    if (getScheduleError(error, res)) return;
    console.error("Update Error:", error);
    return res.status(500).json({ message: "Failed to update data." });
  }
};
const singleData = async (req, res) => {
  try {
    // Ensure req.params.id is defined and not empty
    if (!req.params.id) {
      return res.status(400).json({ message: "Invalid product ID" });
    }

    const product = await Data.findOne(scopedUserQuery(req, { _id: req.params.id }));

    if (!product) {
      return res.status(404).json({ message: "Product not found" });
    }

    res.status(200).json(product);
  } catch (error) {
    console.error(error);
    res.status(500).json({ message: "Server error" });
  }
};
const getConnections = async (req, res) => {
  try {
    const userId = req.user.id;

    let { label, periodicity, from, to } = req.query;

    if (!periodicity || !label) {
      return res.status(400).json({ error: "Missing label or periodicity" });
    }

    periodicity = periodicity.toLowerCase();
    label = label.toLowerCase();

    const flightsQuery = { userId };

    // Label filter
    if (label === "both") {
      flightsQuery.domIntl = { $in: ["dom", "intl"] };
    } else {
      flightsQuery.domIntl = label;
    }

    if (from && Array.isArray(from) && from.length > 0) {
      flightsQuery.depStn = { $in: from };
    }

    if (to && Array.isArray(to) && to.length > 0) {
      flightsQuery.arrStn = { $in: to };
    }

    const allFlights = await Flights.find(flightsQuery)
      .select("date beyondODs behindODs seats CargoCapT")
      .lean();

    if (!allFlights.length) return res.json([]);

    const flightDateRange = minMaxTime(allFlights.map(f => new Date(f.date)));
    const minDate = new Date(flightDateRange.min);
    const maxDate = new Date(flightDateRange.max);
    const flightsByDate = createDateRangeIndex(allFlights, (f) => new Date(f.date).getTime());

    minDate.setUTCHours(0, 0, 0, 0);
    maxDate.setUTCHours(0, 0, 0, 0);

    let periods = [];

    if (periodicity === "daily") {
      periods = generateDailyDates(minDate, maxDate);
    } else if (periodicity === "weekly") {
      periods = generateWeeklyDates(minDate, maxDate);
    } else if (periodicity === "monthly") {
      periods = generateLastDayOfMonths(minDate, maxDate);
    } else if (periodicity === "quarterly") {
      periods = generateQuarterlyDates(minDate, maxDate);
    } else if (periodicity === "annually") {
      periods = generateAnnualDates(minDate, maxDate);
    }

    const result = [];

    for (const periodEndDate of periods) {

      let periodStartDate;

      if (periodicity === "monthly") {
        periodStartDate = new Date(periodEndDate.getFullYear(), periodEndDate.getMonth(), 1);
      }
      else if (periodicity === "quarterly") {
        const qMonth = Math.floor(periodEndDate.getMonth() / 3) * 3;
        periodStartDate = new Date(periodEndDate.getFullYear(), qMonth, 1);
      }
      else if (periodicity === "annually") {
        periodStartDate = new Date(periodEndDate.getFullYear(), 0, 1);
      }
      else if (periodicity === "weekly") {
        const day = periodEndDate.getDay();
        const diff = day === 0 ? 6 : day - 1;
        periodStartDate = new Date(periodEndDate);
        periodStartDate.setDate(periodEndDate.getDate() - diff);
      }
      else {
        periodStartDate = new Date(periodEndDate);
      }

      const flightsInPeriod = flightsByDate.between(periodStartDate, periodEndDate);

      const beyond = flightsInPeriod.filter(f => f.beyondODs);
      const behind = flightsInPeriod.filter(f => f.behindODs);

      const connectingFlights = behind.length;

      const seatCapBeyondFlgts = beyond.reduce((t, f) => t + (Number(f.seats) || 0), 0);
      const seatCapBehindFlgts = behind.reduce((t, f) => t + (Number(f.seats) || 0), 0);

      const cargoCapBeyondFlgts = beyond.reduce((t, f) => t + (Number(f.CargoCapT) || 0), 0);
      const cargoCapBehindFlgts = behind.reduce((t, f) => t + (Number(f.CargoCapT) || 0), 0);

      result.push({
        endDate: periodEndDate,
        connectingFlights,
        seatCapBeyondFlgts,
        seatCapBehindFlgts,
        cargoCapBeyondFlgts,
        cargoCapBehindFlgts
      });
    }

    res.json(result);

  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Failed to fetch connections" });
  }
};
const LIST_PAGE_FLIGHT_FIELDS = [
  "date", "day", "flight", "depStn", "arrStn", "sector", "variant", "acftType", "rotationNumber",
  "std", "sta", "arrivalDate", "arrivalDayOffset", "departureUtc", "arrivalUtc", "bt", "domIntl", "userTag1", "userTag2", "category", "importWarnings", "aircraft.registration",
  "fh", "bh", "seats", "pax", "dist", "ask", "rsk", "rpk", "cargoAtk", "cargoRtk", "CargoCapT", "CargoT",
].join(" ");

const getListPageData = async (req, res) => {
  try {
    const {
      label, periodicity, metric, from, to, sector, variant, userTag1, userTag2, rotation,
      depTimeFrom, depTimeTo, arrTimeFrom, arrTimeTo
    } = req.body;

    const userId = req.user.id;

    // =====================================
    // 1️⃣ BUILD MATCH QUERY
    // =====================================
    const matchQuery = { userId, ...categoryFilter(req.body.category) };

    if (label && label.value !== "both") {
      matchQuery.domIntl = label.value.toLowerCase();
    }

    const applyArrayFilter = (field, filterArray) => {
      if (filterArray?.length) {
        matchQuery[field] = { $in: filterArray.map(f => f.value) };
      }
    };

    applyArrayFilter("depStn", from);
    applyArrayFilter("arrStn", to);
    applyArrayFilter("sector", sector);
    applyArrayFilter("variant", variant);
    applyArrayFilter("userTag1", userTag1);
    applyArrayFilter("userTag2", userTag2);
    applyArrayFilter("rotationNumber", rotation);

    if (depTimeFrom || depTimeTo) {
      matchQuery.std = {};
      if (depTimeFrom) matchQuery.std.$gte = depTimeFrom;
      if (depTimeTo) matchQuery.std.$lte = depTimeTo;
    }

    if (arrTimeFrom || arrTimeTo) {
      matchQuery.sta = {};
      if (arrTimeFrom) matchQuery.sta.$gte = arrTimeFrom;
      if (arrTimeTo) matchQuery.sta.$lte = arrTimeTo;
    }

    // =====================================
    // 2️⃣ FETCH RAW DATA
    // =====================================
    // We fetch the raw data directly. The React frontend contains a 
    // sophisticated Pivot algorithm that handles Date bucketing, 
    // hierarchical grouping, and metric aggregation dynamically.
    // Only the fields the List pivot groups or aggregates on; full flight rows carry ~160 cost fields.
    const flights = await Flights.find(matchQuery)
      .select(LIST_PAGE_FLIGHT_FIELDS)
      .lean();

    return res.json({
      flights: (flights || []).map((row) => withActualsReferenceData({ ...row, ...flightTrafficMetrics(row) }))
    });

  } catch (error) {
    console.error("List Page Error:", error);
    res.status(500).json({ message: "Internal Server Error" });
  }
};
const getViewData = async (req, res) => {
  try {
    const { mode, weekStart, station, viewTimezone } = req.query;

    if (!weekStart || !mode) {
      return res.status(400).json({ success: false, message: "Missing parameters" });
    }

    const userId = req.user.id;

    /* ---------------------------------------------------------
       1️⃣  TIMEZONE + WEEK RANGE CALCULATION
    ---------------------------------------------------------- */

    const parseUTCOffsetToMinutes = (tz) => {
      const sign = tz.includes("+") ? 1 : -1;
      const [hours, minutes] = tz
        .replace("UTC", "")
        .replace("+", "")
        .replace("-", "")
        .split(":")
        .map(Number);

      return sign * ((hours || 0) * 60 + (minutes || 0));
    };

    const offsetMinutes = parseUTCOffsetToMinutes(viewTimezone || "UTC+0:00");

    const weekStartInViewTZ = new Date(`${weekStart}T00:00:00.000Z`);

    const startDate = new Date(
      weekStartInViewTZ.getTime() - offsetMinutes * 60000
    );

    const endDate = new Date(startDate.getTime() + 7 * 24 * 60 * 60 * 1000 - 1);

    /* ---------------------------------------------------------
       2️⃣  FETCH ALL FLIGHTS IN WEEK
    ---------------------------------------------------------- */

    const weekFlights = await Flights.find({
      userId,
      ...categoryFilter(req.query.category),
      date: { $gte: startDate, $lte: endDate }
    }).lean();

    if (!weekFlights.length) {
      return res.json({
        success: true,
        timeline: { from: startDate, to: endDate },
        stations: [],
        rows: []
      });
    }

    /* ---------------------------------------------------------
       3️⃣  FETCH CONNECTIONS FOR THESE FLIGHTS
    ---------------------------------------------------------- */

    const flightIds = weekFlights.map(f => f._id.toString());

    const connections = await Connections.find({
      userId,
      $or: [
        { flightID: { $in: flightIds } },
        { beyondOD: { $in: flightIds } }
      ]
    }).lean();

    const connectionRightSet = new Set();
    const connectionLeftSet = new Set();

    connections.forEach(conn => {
      connectionRightSet.add(conn.flightID.toString());
      connectionLeftSet.add(conn.beyondOD.toString());
    });

    weekFlights.forEach(flight => {
      const id = flight._id.toString();
      flight.connectionRight = connectionRightSet.has(id);
      flight.connectionLeft = connectionLeftSet.has(id);
    });

    /* ---------------------------------------------------------
       4️⃣  GROUP BY MODE
    ---------------------------------------------------------- */

    let rows = [];

    /* ------------------ ROTATIONS ------------------ */
    if (mode === "Rotations") {
      const grouped = {};

      weekFlights.forEach(f => {
        const key = f.rotationNumber || "Unassigned";

        if (!grouped[key]) {
          grouped[key] = {
            variant: f.variant,
            flights: []
          };
        }

        grouped[key].flights.push(f);
      });

      rows = Object.entries(grouped)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([rot, group]) => ({
          leftColumn: { rot, variant: group.variant },
          flights: group.flights
        }));
    }

    /* ------------------ SECTORS ------------------ */
    else if (mode === "Sectors") {
      const grouped = {};

      weekFlights.forEach(f => {
        const key = f.sector || "Unassigned";

        if (!grouped[key]) grouped[key] = [];
        grouped[key].push(f);
      });

      rows = Object.entries(grouped).map(([sector, flights]) => ({
        leftColumn: { sector },
        flights
      }));
    }

    /* ------------------ STATION ------------------ */
    else if (mode === "Station" && station) {
      const flights = weekFlights.filter(
        f => f.depStn === station || f.arrStn === station
      );

      const grouped = {};

      flights.forEach(f => {
        const isDep = f.depStn === station;
        const key = isDep ? `DEP-${f.arrStn}` : `ARR-${f.depStn}`;
        const type = isDep ? "Departures to" : "Arrivals from";
        const sectorLabel = isDep ? f.arrStn : f.depStn;

        if (!grouped[key]) {
          grouped[key] = { type, sector: sectorLabel, flights: [] };
        }

        grouped[key].flights.push(f);
      });

      rows = Object.values(grouped).map(group => ({
        leftColumn: { type: group.type, sector: group.sector },
        flights: group.flights
      }));
    }

    /* ------------------ AIRCRAFT ------------------ */
    else if (mode === "Aircraft") {
      const grouped = {};

      weekFlights.forEach(f => {
        const key = f.userTag1 || "Unassigned";

        if (!grouped[key]) {
          grouped[key] = {
            variant: f.variant,
            flights: []
          };
        }

        grouped[key].flights.push(f);
      });

      rows = Object.entries(grouped).map(([ac, group]) => ({
        leftColumn: { ac, variant: group.variant },
        flights: group.flights
      }));
    }

    /* ---------------------------------------------------------
       5️⃣  RETURN RESPONSE
    ---------------------------------------------------------- */

    res.json({
      success: true,
      timeline: { from: startDate, to: endDate },
      stations: [...new Set(weekFlights.flatMap(flight => [flight.depStn, flight.arrStn]).filter(Boolean))].sort(),
      rows
    });

  } catch (error) {
    console.error("View data error:", error);
    res.status(500).json({ success: false, message: "Server Error" });
  }
};

module.exports = {
  previewSchedule,
  AddData,
  AddDataFromRotations,
  getData,
  deleteFlightsAndUpdateSectors,
  downloadExpenses,
  updateData,
  singleData,
  getConnections,
  getListPageData,
  getViewData
};

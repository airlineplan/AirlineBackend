const CostConfig = require("../model/costConfigSchema");
const { COST_PERSIST_FIELDS } = require("../utils/costFields");
const { getUtilisationFlights } = require("../utils/utilisationFlights");
const { loadSeverityContext, recalculateActualCosts } = require("../services/maintenanceReserveRecalculation");
const SeverityMatrix = require("../model/severityMatrixSchema");
const RevenueConfig = require("../model/revenueConfigSchema");
const Flights = require("../model/flight");
const Utilisation = require("../model/utilisation");
const MaintenanceReserve = require("../model/maintenanceReserveSchema");
const MaintenanceCalendar = require("../model/maintenanceCalendarSchema");
const GroundDay = require("../model/groundDay");
const Fleet = require("../model/fleet");
const {
  normalizeCostConfig,
  computeFlightCostsBatch,
  flattenFuelConsumRows,
  flattenFuelConsumIndexRows,
  flattenPlfEffectRows,
  flattenFuelPriceRows,
  normalizeAllocationTable,
  normalizeApuUsage,
  normalizeOtherMx,
  normalizeOtherDoc,
  normalizeTransitMx,
  normalizeAircraftOnwing,
  normalizeMaintenanceReserveSchedule,
  generateMaintenanceReserveScheduleWithContributions,
  normalizeNavMtowTiers,
  serializeNavigationCostRows,
  hydrateSchMxEvents,
  groupFuelConsumRows,
  groupFuelConsumIndexRows,
  groupPlfEffectRows,
  groupFuelPriceRows,
  getFlightSnContext,
} = require("../utils/costLogic");
const { buildMaintenanceReserveContext } = require("../utils/maintenanceReserveContext");
const moment = require("moment");

const COST_SAVE_CHUNK_SIZE = 1000;

const SCHEDULED_MAINTENANCE_SOURCE = "SCHEDULED_MAINTENANCE";

const getScheduledMaintenanceOccurrenceKey = (row = {}) => {
  const occurrenceId = String(row?.occurrenceId || "").trim();
  if (occurrenceId) return `occurrence:${occurrenceId}`;

  const eventSeriesId = String(row?.eventSeriesId || "").trim();
  const occurrenceNumber = String(row?.occurrenceNumber ?? "").trim();
  if (eventSeriesId && occurrenceNumber) {
    return `series:${eventSeriesId}:${occurrenceNumber}`;
  }

  return "";
};

const getScheduledMaintenanceDetailKey = (row = {}) => [
  moment.utc(row?.date).isValid() ? moment.utc(row.date).format("YYYY-MM-DD") : "",
  String(row?.msnEsnApun || row?.msn || "").trim().toUpperCase(),
  String(row?.event || row?.schMxEvent || row?.schEvent || "").trim().toUpperCase(),
  String(row?.pn || "").trim().toUpperCase(),
  String(row?.snBn || row?.sn || "").trim().toUpperCase(),
].join("|");

const isGeneratedScheduledMaintenanceEvent = (row = {}) => (
  String(row?.source || "").trim().toUpperCase() === SCHEDULED_MAINTENANCE_SOURCE
);

const isSameScheduledMaintenanceEvent = (left = {}, right = {}) => {
  const leftOccurrenceKey = getScheduledMaintenanceOccurrenceKey(left);
  const rightOccurrenceKey = getScheduledMaintenanceOccurrenceKey(right);
  if (leftOccurrenceKey && rightOccurrenceKey) {
    return leftOccurrenceKey === rightOccurrenceKey;
  }

  const leftDetailKey = getScheduledMaintenanceDetailKey(left);
  const rightDetailKey = getScheduledMaintenanceDetailKey(right);
  return Boolean(
    leftDetailKey.replace(/\|/g, "") &&
    rightDetailKey.replace(/\|/g, "") &&
    leftDetailKey === rightDetailKey
  );
};

const buildScheduledMaintenanceEventsForUser = async (userId) => {
  const calendars = await MaintenanceCalendar.find({ userId: String(userId) })
    .select("calMsn schEvent calPn snBn generatedOccurrences")
    .lean();
  const calendarById = new Map(calendars.map((calendar) => [String(calendar?._id || ""), calendar]));

  const calendarOccurrenceRows = calendars.flatMap((calendar) => {
    const eventSeriesId = String(calendar?._id || "");
    return (Array.isArray(calendar?.generatedOccurrences) ? calendar.generatedOccurrences : [])
      .map((occurrence) => {
        const dateValue = occurrence?.groundStartDate || occurrence?.triggerDate;
        const date = moment.utc(dateValue);
        if (!date.isValid()) return null;

        const occurrenceNumber = Number(occurrence?.occurrenceNumber || 0);
        const occurrenceId = `${eventSeriesId}:${occurrenceNumber}`;
        return {
          date: date.format("YYYY-MM-DD"),
          msnEsnApun: String(calendar?.calMsn || "").trim(),
          event: String(calendar?.schEvent || "").trim(),
          pn: String(calendar?.calPn || "").trim(),
          snBn: String(calendar?.snBn || "").trim(),
          source: SCHEDULED_MAINTENANCE_SOURCE,
          eventSeriesId,
          occurrenceNumber,
          occurrenceId,
          _hydratedFields: ["date", "msnEsnApun", "event", "pn", "snBn"],
        };
      })
      .filter(Boolean);
  });

  const rowsByKey = new Map();
  const addGeneratedRow = (row) => {
    const occurrenceKey = getScheduledMaintenanceOccurrenceKey(row);
    const detailKey = getScheduledMaintenanceDetailKey(row);
    const key = occurrenceKey || (detailKey.replace(/\|/g, "") ? `detail:${detailKey}` : "");
    if (!key || rowsByKey.has(key)) return;
    rowsByKey.set(key, row);
  };

  calendarOccurrenceRows.forEach(addGeneratedRow);

  const groundDays = await GroundDay.find({
    userId: String(userId),
    source: SCHEDULED_MAINTENANCE_SOURCE,
  })
    .select("msn date event eventSeriesId occurrenceNumber occurrenceId")
    .sort({ date: 1, msn: 1, event: 1 })
    .lean();

  groundDays.forEach((groundDay) => {
    const eventSeriesId = String(groundDay?.eventSeriesId || "");
    const calendar = calendarById.get(eventSeriesId);
    const date = moment.utc(groundDay?.date);
    if (!date.isValid()) return;

    const occurrenceNumber = Number(groundDay?.occurrenceNumber || 0);
    const occurrenceId = String(groundDay?.occurrenceId || (eventSeriesId && occurrenceNumber ? `${eventSeriesId}:${occurrenceNumber}` : "")).trim();
    addGeneratedRow({
      date: date.format("YYYY-MM-DD"),
      msnEsnApun: String(calendar?.calMsn || groundDay?.msn || "").trim(),
      event: String(calendar?.schEvent || groundDay?.event || "").trim(),
      pn: String(calendar?.calPn || "").trim(),
      snBn: String(calendar?.snBn || "").trim(),
      source: SCHEDULED_MAINTENANCE_SOURCE,
      eventSeriesId,
      occurrenceNumber,
      occurrenceId,
      _hydratedFields: ["date", "msnEsnApun", "event", "pn", "snBn"],
    });
  });

  return [...rowsByKey.values()];
};

const mergeScheduledMaintenanceEvents = (savedRows = [], generatedRows = [], excludedRows = []) => {
  const exclusions = Array.isArray(excludedRows) ? excludedRows : [];
  const isExcluded = (row) => exclusions.some((excludedRow) => isSameScheduledMaintenanceEvent(row, excludedRow));
  const saved = (Array.isArray(savedRows) ? savedRows : []).filter((row) => !isExcluded(row));
  const generated = (Array.isArray(generatedRows) ? generatedRows : []).filter((row) => !isExcluded(row));
  const savedByOccurrence = new Map();
  const savedByDetails = new Map();

  saved.forEach((row, index) => {
    const occurrenceKey = getScheduledMaintenanceOccurrenceKey(row);
    const detailKey = getScheduledMaintenanceDetailKey(row);
    if (occurrenceKey && !savedByOccurrence.has(occurrenceKey)) savedByOccurrence.set(occurrenceKey, { row, index });
    if (detailKey.replace(/\|/g, "") && !savedByDetails.has(detailKey)) savedByDetails.set(detailKey, { row, index });
  });

  const consumedSavedIndexes = new Set();
  const mergedGeneratedRows = generated.map((generatedRow) => {
    const match = savedByOccurrence.get(getScheduledMaintenanceOccurrenceKey(generatedRow))
      || savedByDetails.get(getScheduledMaintenanceDetailKey(generatedRow));
    if (match) consumedSavedIndexes.add(match.index);

    const hydratedFields = new Set([
      ...(Array.isArray(match?.row?._hydratedFields) ? match.row._hydratedFields : []),
      ...(Array.isArray(generatedRow?._hydratedFields) ? generatedRow._hydratedFields : []),
    ]);

    return {
      ...(match?.row || {}),
      ...generatedRow,
      _hydratedFields: [...hydratedFields],
    };
  });

  const preservedRows = saved.filter((row, index) => (
    !consumedSavedIndexes.has(index) && !isGeneratedScheduledMaintenanceEvent(row)
  ));

  return [...preservedRows, ...mergedGeneratedRows];
};

const buildExactDayDates = (schMxEvents = []) => {
  const exactDates = new Map();
  const toExactDay = (value) => {
    const parsed = moment.utc(value);
    return parsed.isValid() ? parsed.startOf("day").toDate() : null;
  };

  schMxEvents.forEach((row) => {
    const eventDate = toExactDay(row?.date);
    if (eventDate) exactDates.set(eventDate.toISOString(), eventDate);
    const drawdownDate = toExactDay(row?.drawdownDate || row?.mrDrawdownDate);
    if (drawdownDate) exactDates.set(drawdownDate.toISOString(), drawdownDate);
  });

  return Array.from(exactDates.values());
};

const hydrateSchMxEventsForUser = async (userId, schMxEvents = [], scheduleRows = []) => {
  if (!Array.isArray(schMxEvents) || schMxEvents.length === 0) {
    return [];
  }

  const exactDayDates = buildExactDayDates(schMxEvents);
  if (exactDayDates.length === 0) {
    return hydrateSchMxEvents(schMxEvents);
  }

  const [utilisationRows, maintenanceReserveRows] = await Promise.all([
    Utilisation.find({ userId, date: { $in: exactDayDates } }).lean(),
    MaintenanceReserve.find({ userId, date: { $in: exactDayDates } }).lean(),
  ]);

  return hydrateSchMxEvents(schMxEvents, {
    utilisationRows,
    maintenanceReserveRows: [
      ...(Array.isArray(scheduleRows) ? scheduleRows : []),
      ...maintenanceReserveRows,
    ],
  });
};

const normalizeNavigationTablesForStorage = (configData = {}) => {
  const navMtowTiers = normalizeNavMtowTiers(configData.navMtowTiers);
  return {
    navMtowTiers,
    navEnr: serializeNavigationCostRows(configData.navEnr || [], "sector", navMtowTiers),
    navTerm: serializeNavigationCostRows(configData.navTerm || [], "arrStn", navMtowTiers),
  };
};

const mergeByIdentity = (primaryRows = [], fallbackRows = [], keyBuilder = (row) => JSON.stringify(row)) => {
  const seen = new Set();
  const merged = [];
  [...(Array.isArray(primaryRows) ? primaryRows : []), ...(Array.isArray(fallbackRows) ? fallbackRows : [])].forEach((row) => {
    const key = keyBuilder(row);
    if (seen.has(key)) return;
    seen.add(key);
    merged.push(row);
  });
  return merged;
};

const mergeMaintenanceContext = (costConfig = {}, mrContext = {}) => ({
  ...mrContext,
  aircraftOnwing: mergeByIdentity(
    costConfig.aircraftOnwing || [],
    mrContext.aircraftOnwing || [],
    (row) => [row?.acftRegn || row?.msn, row?.date, row?.pos1Esn || row?.eng1Esn, row?.pos2Esn || row?.eng2Esn, row?.apun].join("|")
  ),
  maintenanceReserveSchedule: mergeByIdentity(
    costConfig.maintenanceReserveSchedule || [],
    mrContext.maintenanceReserveSchedule || [],
    (row) => [row?.mrAccId, row?.sn || row?.msn, row?.date].join("|")
  ),
});

const validateApuUsageRows = (apuUsage = []) => {
  const rows = Array.isArray(apuUsage) ? apuUsage : [];
  const missingAdditionalUseStation = rows.findIndex((row) => {
    const addlnUse = String(row?.addlnUse ?? row?.addln ?? row?.additionalUse ?? row?.addlnUsage ?? "")
      .trim()
      .toUpperCase();
    const station = String(row?.stn ?? row?.arrStn ?? row?.station ?? "").trim();
    return addlnUse === "Y" && !station;
  });

  if (missingAdditionalUseStation >= 0) {
    return {
      valid: false,
      message: `APU Usage row ${missingAdditionalUseStation + 1}: Stn is required when Addln use is Y.`,
    };
  }

  return { valid: true };
};

const getMasterStartDateKey = (flights = []) => {
  const validDates = (Array.isArray(flights) ? flights : [])
    .map((flight) => moment.utc(flight?.date))
    .filter((date) => date.isValid());

  if (validDates.length === 0) return "";

  return moment.min(validDates).format("YYYY-MM-DD");
};

const applyMasterStartDateToLeasedReserve = (rows = [], masterStartDate = "") => {
  if (!masterStartDate) return rows;
  return (Array.isArray(rows) ? rows : []).map((row) => ({
    ...row,
    asOnDate: masterStartDate,
  }));
};

// Save or Update user's Cost Configuration
exports.saveCostConfig = async (req, res) => {
  try {
    const userId = req.user.id;
    const configData = req.body;
    const storedConfig = await CostConfig.findOne({ userId }).lean();
    const lockedRows = (storedConfig?.maintenanceReserveSchedule || []).filter(row => row.invoiceLocked);
    const lockIdentity = row => [String(row.mrAccId).trim().toUpperCase(), row.sn || row.msn || "", row.date, row.transactionType].join("|");
    const lockedIdentities = new Set(lockedRows.map(lockIdentity));
    configData.maintenanceReserveSchedule = [
      ...(configData.maintenanceReserveSchedule || []).filter(row => !lockedIdentities.has(lockIdentity(row))).map(row => ({ ...row, invoiceLocked: false, invoiceId: "" })),
      ...lockedRows,
    ];
    const apuValidation = validateApuUsageRows(configData.apuUsage || []);
    if (!apuValidation.valid) {
      return res.status(400).json({ success: false, message: apuValidation.message });
    }

    const normalizedAircraftOnwing = normalizeAircraftOnwing(configData.aircraftOnwing || []);
    const flightsForSchedule = await getUtilisationFlights({ userId });
    const masterStartDate = getMasterStartDateKey(flightsForSchedule);
    const normalizedLeasedReserve = applyMasterStartDateToLeasedReserve(
      normalizeCostConfig({ leasedReserve: configData.leasedReserve || [] }).leasedReserve,
      masterStartDate
    );
    const smRows = normalizedLeasedReserve.filter((row) => row.setRateType === "SM");
    // Move a renamed matrix before selecting rates for the new account ID.
    for (const row of smRows) {
      const previous = String(row.previousMrAccId || "").trim().toUpperCase();
      const next = String(row.mrAccId || "").trim().toUpperCase();
      if (previous && next && previous !== next) await SeverityMatrix.updateOne({ userId, mrAccId: previous }, { $set: { mrAccId: next } });
    }
    const mrScheduleContext = await buildMaintenanceReserveContext(userId, flightsForSchedule);
    const normalizedMaintenanceReserveSchedule = generateMaintenanceReserveScheduleWithContributions(
      normalizedLeasedReserve,
      normalizeMaintenanceReserveSchedule(configData.maintenanceReserveSchedule || []),
      flightsForSchedule,
      {
        ...mrScheduleContext,
        ...(await loadSeverityContext(userId, configData, flightsForSchedule)),
        aircraftOnwing: mergeByIdentity(
          normalizedAircraftOnwing,
          mrScheduleContext.aircraftOnwing || [],
          (row) => [row?.acftRegn || row?.msn, row?.date, row?.pos1Esn || row?.eng1Esn, row?.pos2Esn || row?.eng2Esn, row?.apun].join("|")
        ),
        schMxEvents: Array.isArray(configData.schMxEvents) ? configData.schMxEvents : [],
      }
    );
    const hydratedSchMxEvents = await hydrateSchMxEventsForUser(
      userId,
      Array.isArray(configData.schMxEvents) ? configData.schMxEvents : [],
      normalizedMaintenanceReserveSchedule
    );
    const navigationTables = normalizeNavigationTablesForStorage(configData);

    const nextConfig = {
      ...configData,
      userId,
      allocationTable: normalizeAllocationTable(configData.allocationTable || configData.costAllocation || []),
      fuelConsum: flattenFuelConsumRows(configData.fuelConsum || []),
      fuelConsumIndex: flattenFuelConsumIndexRows(configData.fuelConsumIndex || []),
      plfEffect: flattenPlfEffectRows(configData.plfEffect || []),
      ccyFuel: flattenFuelPriceRows(configData.ccyFuel || []),
      apuUsage: normalizeApuUsage(configData.apuUsage || []),
      otherMx: normalizeOtherMx(configData.otherMx || []),
      otherDoc: normalizeOtherDoc(configData.otherDoc || []),
      transitMx: normalizeTransitMx(configData.transitMx || []),
      leasedReserve: normalizedLeasedReserve,
      aircraftOnwing: normalizedAircraftOnwing,
      maintenanceReserveSchedule: normalizedMaintenanceReserveSchedule,
      schMxEvents: hydratedSchMxEvents,
      ...navigationTables,
    };

    const updatedConfig = await CostConfig.findOneAndUpdate(
      { userId },
      { $set: nextConfig },
      { new: true, upsert: true }
    );

    await SeverityMatrix.deleteMany({ userId, mrAccId: { $nin: smRows.map((row) => String(row.mrAccId).trim().toUpperCase()) } });
    await recalculateActualCosts(userId);
    res.status(200).json({ success: true, data: updatedConfig, message: "Cost settings saved successfully." });
  } catch (error) {
    console.error("Error saving cost config:", error);
    res.status(500).json({ success: false, message: "Failed to save cost settings." });
  }
};

// Retrieve user's Cost Configuration
exports.getCostConfig = async (req, res) => {
  try {
    const userId = req.user.id;
    let config = await CostConfig.findOne({ userId }).lean();
    if (!config) {
      // Return empty sets if not found
      config = {
        allocationTable: [],
        fuelConsum: [], fuelConsumIndex: [], apuUsage: [], plfEffect: [], ccyFuel: [],
        leasedReserve: [], maintenanceReserveSchedule: [], aircraftOnwing: [], schMxEvents: [], schMxEventExclusions: [], transitMx: [], otherMx: [], rotableChanges: [],
        navMtowTiers: [73000, 77000, 78000, 79000],
        navEnr: [], navTerm: [], airportLanding: [], airportDom: [], airportIntl: [], airportAvsec: [], airportOther: [], otherDoc: []
      };
    } else {
      config.fuelConsum = groupFuelConsumRows(config.fuelConsum || []);
      config.fuelConsumIndex = groupFuelConsumIndexRows(config.fuelConsumIndex || []);
      config.plfEffect = groupPlfEffectRows(config.plfEffect || []);
      config.ccyFuel = groupFuelPriceRows(config.ccyFuel || []);
      config.allocationTable = normalizeAllocationTable(config.allocationTable || config.costAllocation || []);
      config.apuUsage = normalizeApuUsage(config.apuUsage || []);
      config.otherMx = normalizeOtherMx(config.otherMx || []);
      config.otherDoc = normalizeOtherDoc(config.otherDoc || []);
      config.transitMx = normalizeTransitMx(config.transitMx || []);
      const flightsForSchedule = await getUtilisationFlights({ userId });
      const masterStartDate = getMasterStartDateKey(flightsForSchedule);
      config.leasedReserve = applyMasterStartDateToLeasedReserve(
        normalizeCostConfig({ leasedReserve: config.leasedReserve || [] }).leasedReserve,
        masterStartDate
      );
      config.aircraftOnwing = normalizeAircraftOnwing(config.aircraftOnwing || []);
      const mrScheduleContext = await buildMaintenanceReserveContext(userId, flightsForSchedule);
      config.maintenanceReserveSchedule = generateMaintenanceReserveScheduleWithContributions(
        config.leasedReserve || [],
        config.maintenanceReserveSchedule || [],
        flightsForSchedule,
        {
          ...mrScheduleContext,
          ...(await loadSeverityContext(userId, config, flightsForSchedule)),
          aircraftOnwing: mergeByIdentity(
            config.aircraftOnwing || [],
            mrScheduleContext.aircraftOnwing || [],
            (row) => [row?.acftRegn || row?.msn, row?.date, row?.pos1Esn || row?.eng1Esn, row?.pos2Esn || row?.eng2Esn, row?.apun].join("|")
          ),
          schMxEvents: config.schMxEvents || [],
        }
      );
      config.navMtowTiers = normalizeNavMtowTiers(config.navMtowTiers);
      config.navEnr = serializeNavigationCostRows(config.navEnr || [], "sector", config.navMtowTiers);
      config.navTerm = serializeNavigationCostRows(config.navTerm || [], "arrStn", config.navMtowTiers);
    }
    const generatedSchMxEvents = await buildScheduledMaintenanceEventsForUser(userId);
    config.schMxEvents = mergeScheduledMaintenanceEvents(
      config.schMxEvents || [],
      generatedSchMxEvents,
      config.schMxEventExclusions || []
    );
    config.schMxEvents = await hydrateSchMxEventsForUser(
      userId,
      config.schMxEvents,
      config.maintenanceReserveSchedule || []
    );
    res.status(200).json({ success: true, data: config });
  } catch (error) {
    console.error("Error getting cost config:", error);
    res.status(500).json({ success: false, message: "Failed to load cost settings." });
  }
};

exports.generateMaintenanceReserveSchedulePreview = async (req, res) => {
  try {
    const userId = req.user.id;
    const body = req.body || {};
    const normalizedAircraftOnwing = normalizeAircraftOnwing(body.aircraftOnwing || []);
    const flightsForSchedule = await getUtilisationFlights({ userId });
    const masterStartDate = getMasterStartDateKey(flightsForSchedule);
    const normalizedLeasedReserve = applyMasterStartDateToLeasedReserve(
      normalizeCostConfig({ leasedReserve: body.leasedReserve || [] }).leasedReserve,
      masterStartDate
    );
    const mrScheduleContext = await buildMaintenanceReserveContext(userId, flightsForSchedule);
    const schedule = generateMaintenanceReserveScheduleWithContributions(
      normalizedLeasedReserve,
      normalizeMaintenanceReserveSchedule(body.maintenanceReserveSchedule || []),
      flightsForSchedule,
      {
        ...mrScheduleContext,
        ...(await loadSeverityContext(userId, body, flightsForSchedule)),
        aircraftOnwing: mergeByIdentity(
          normalizedAircraftOnwing,
          mrScheduleContext.aircraftOnwing || [],
          (row) => [row?.acftRegn || row?.msn, row?.date, row?.pos1Esn || row?.eng1Esn, row?.pos2Esn || row?.eng2Esn, row?.apun].join("|")
        ),
        schMxEvents: Array.isArray(body.schMxEvents) ? body.schMxEvents : [],
      }
    );

    res.status(200).json({ success: true, data: schedule });
  } catch (error) {
    console.error("Error generating maintenance reserve schedule:", error);
    res.status(500).json({ success: false, message: "Failed to generate maintenance reserve schedule." });
  }
};

const buildGeneratedMaintenanceReserveScheduleForConfig = async (userId, config = {}, requestBody = {}) => {
  const flightsForSchedule = await getUtilisationFlights({ userId });
  const masterStartDate = getMasterStartDateKey(flightsForSchedule);
  const normalizedAircraftOnwing = normalizeAircraftOnwing(requestBody.aircraftOnwing || config.aircraftOnwing || []);
  const mrScheduleContext = await buildMaintenanceReserveContext(userId, flightsForSchedule);
  const allLeasedReserve = applyMasterStartDateToLeasedReserve(
    normalizeCostConfig({ leasedReserve: config.leasedReserve || [] }).leasedReserve,
    masterStartDate
  );
  const requestedMrAccId = String(requestBody.mrAccId || "").trim().toUpperCase();
  const isSingleAccount = requestedMrAccId && !requestBody.regenerateAll;
  const selectedLeasedReserve = isSingleAccount
    ? allLeasedReserve.filter((row) => String(row?.mrAccId || "").trim().toUpperCase() === requestedMrAccId)
    : allLeasedReserve;
  const selectedIds = new Set(selectedLeasedReserve.map((row) => String(row?.mrAccId || "").trim().toUpperCase()).filter(Boolean));
  const existingSchedule = normalizeMaintenanceReserveSchedule(config.maintenanceReserveSchedule || []);
  const preservedSchedule = isSingleAccount
    ? existingSchedule.filter((row) => !selectedIds.has(String(row?.mrAccId || "").trim().toUpperCase()))
    : [];
  const generatedSchedule = generateMaintenanceReserveScheduleWithContributions(
    selectedLeasedReserve,
    isSingleAccount ? existingSchedule.filter((row) => selectedIds.has(String(row?.mrAccId || "").trim().toUpperCase())) : existingSchedule,
    flightsForSchedule,
    {
      ...mrScheduleContext,
      ...(await loadSeverityContext(userId, config, flightsForSchedule)),
      aircraftOnwing: mergeByIdentity(
        normalizedAircraftOnwing,
        mrScheduleContext.aircraftOnwing || [],
        (row) => [row?.acftRegn || row?.msn, row?.date, row?.pos1Esn || row?.eng1Esn, row?.pos2Esn || row?.eng2Esn, row?.apun].join("|")
      ),
      schMxEvents: config.schMxEvents || [],
    }
  );
  return {
    leasedReserve: allLeasedReserve,
    aircraftOnwing: normalizedAircraftOnwing,
    maintenanceReserveSchedule: [...preservedSchedule, ...generatedSchedule],
  };
};

exports.generateMaintenanceReserveSchedule = async (req, res) => {
  try {
    const userId = req.user.id;
    const config = await CostConfig.findOne({ userId }).lean();
    if (!config) {
      return res.status(404).json({ success: false, message: "Cost settings not found." });
    }

    const generated = await buildGeneratedMaintenanceReserveScheduleForConfig(userId, config, req.body || {});
    const hydratedSchMxEvents = await hydrateSchMxEventsForUser(userId, config.schMxEvents || [], generated.maintenanceReserveSchedule);
    const updatedConfig = await CostConfig.findOneAndUpdate(
      { userId },
      {
        $set: {
          leasedReserve: generated.leasedReserve,
          aircraftOnwing: generated.aircraftOnwing,
          maintenanceReserveSchedule: generated.maintenanceReserveSchedule,
          schMxEvents: hydratedSchMxEvents,
        },
      },
      { new: true }
    );

    res.status(200).json({ success: true, data: updatedConfig.maintenanceReserveSchedule || [] });
  } catch (error) {
    console.error("Error generating maintenance reserve schedule:", error);
    res.status(500).json({ success: false, message: "Failed to generate maintenance reserve schedule." });
  }
};

exports.getMaintenanceReserveSchedule = async (req, res) => {
  try {
    const userId = req.user.id;
    const config = await CostConfig.findOne({ userId }).lean();
    const filters = req.query || {};
    let rows = normalizeMaintenanceReserveSchedule(config?.maintenanceReserveSchedule || []);
    const startDate = moment.utc(filters.startDate);
    const endDate = moment.utc(filters.endDate);

    rows = rows.filter((row) => {
      if (filters.mrAccId && String(row.mrAccId || "").trim().toUpperCase() !== String(filters.mrAccId).trim().toUpperCase()) return false;
      if (filters.acftRegn && String(row.acftRegn || row.acftReg || "").trim().toUpperCase() !== String(filters.acftRegn).trim().toUpperCase()) return false;
      if (filters.pn && String(row.pn || "").trim().toUpperCase() !== String(filters.pn).trim().toUpperCase()) return false;
      if (filters.sn && String(row.sn || row.msn || "").trim().toUpperCase() !== String(filters.sn).trim().toUpperCase()) return false;
      if (filters.transactionType && String(row.transactionType || "").trim().toUpperCase() !== String(filters.transactionType).trim().toUpperCase()) return false;
      const rowDate = moment.utc(row.date);
      if (startDate.isValid() && rowDate.isValid() && rowDate.isBefore(startDate, "day")) return false;
      if (endDate.isValid() && rowDate.isValid() && rowDate.isAfter(endDate, "day")) return false;
      return true;
    });

    res.status(200).json({ success: true, data: rows });
  } catch (error) {
    console.error("Error loading maintenance reserve schedule:", error);
    res.status(500).json({ success: false, message: "Failed to load maintenance reserve schedule." });
  }
};

// Get Dashboard Data for CostPage
exports.getCostPageData = async (req, res) => {
  try {
    const { label, from, to, sector, variant, sn, flight, userTag1, userTag2 } = req.body;
    const userId = req.user.id;

    // 1. Build Query for flights
    const matchQuery = { userId, ...require("../utils/flightCategory").categoryFilter(req.body.category) };
    if (label && label.value !== "both") {
      matchQuery.domIntl = label.value.toLowerCase();
    }
    
    const applyArrayFilter = (field, filterArray) => {
      if (filterArray?.length) matchQuery[field] = { $in: filterArray.map(f => f.value) };
    };

    applyArrayFilter("depStn", from);
    applyArrayFilter("arrStn", to);
    applyArrayFilter("sector", sector);
    applyArrayFilter("variant", variant);
    applyArrayFilter("flight", flight);
    applyArrayFilter("userTag1", userTag1);
    applyArrayFilter("userTag2", userTag2);

    // 2. Fetch Flights
    const flights = await Flights.find(matchQuery).lean();

    // 3. Fetch Cost Config 
    const [rawCostConfig, rawRevenueConfig, fleetRows, mrContext] = await Promise.all([
      CostConfig.findOne({ userId }).lean(),
      RevenueConfig.findOne({ userId }).lean(),
      Fleet.find({ userId }).lean(),
      buildMaintenanceReserveContext(userId, flights),
    ]);
    const costConfig = normalizeCostConfig({
      ...(rawCostConfig || {}),
      reportingCurrency: rawRevenueConfig?.reportingCurrency || rawCostConfig?.reportingCurrency,
      fxRates: rawRevenueConfig?.fxRates || rawCostConfig?.fxRates,
      fleet: fleetRows,
    });

    // 4. Compute Costs
    const maintenanceContext = mergeMaintenanceContext(costConfig, mrContext);
    let enrichedFlights = require("../utils/costLogic").computeCategoryFlightCostsBatch(flights, {
      ...costConfig,
      ...maintenanceContext,
      fleet: fleetRows,
      debugCosts: req.query?.debug === "true" || req.body?.debug === true || costConfig.debugCosts === true,
    });

    if (sn?.length) {
      const selectedSn = new Set(sn.map((item) => String(item.value ?? item).trim().toUpperCase()).filter(Boolean));
      enrichedFlights = enrichedFlights.filter((flight) => {
        const context = getFlightSnContext(flight, maintenanceContext.aircraftOnwing || []);
        return context.snList.some((value) => selectedSn.has(value));
      });
    }

    res.status(200).json({ flights: enrichedFlights });

  } catch (error) {
    console.error("Error computing cost page data:", error);
    res.status(500).json({ message: "Internal Server Error" });
  }
};

exports.recalculateAndSaveCostPageData = async (req, res) => {
  try {
    const userId = req.user.id;
    const matchQuery = { userId };
    const { label, from, to, sector, variant, flight, userTag1, userTag2 } = req.body || {};

    if (label && label.value !== "both") matchQuery.domIntl = label.value.toLowerCase();
    const applyArrayFilter = (field, filterArray) => {
      if (filterArray?.length) matchQuery[field] = { $in: filterArray.map((item) => item.value) };
    };

    applyArrayFilter("depStn", from);
    applyArrayFilter("arrStn", to);
    applyArrayFilter("sector", sector);
    applyArrayFilter("variant", variant);
    applyArrayFilter("flight", flight);
    applyArrayFilter("userTag1", userTag1);
    applyArrayFilter("userTag2", userTag2);

    const flights = await Flights.find(matchQuery).lean();
    const [rawCostConfig, rawRevenueConfig, fleetRows, mrContext] = await Promise.all([
      CostConfig.findOne({ userId }).lean(),
      RevenueConfig.findOne({ userId }).lean(),
      Fleet.find({ userId }).lean(),
      buildMaintenanceReserveContext(userId, flights),
    ]);
    const costConfig = normalizeCostConfig({
      ...(rawCostConfig || {}),
      reportingCurrency: rawRevenueConfig?.reportingCurrency || rawCostConfig?.reportingCurrency,
      fxRates: rawRevenueConfig?.fxRates || rawCostConfig?.fxRates,
      fleet: fleetRows,
    });
    const enrichedFlights = computeFlightCostsBatch(flights, { ...costConfig, ...mergeMaintenanceContext(costConfig, mrContext), fleet: fleetRows });

    const costColumns = [
      "engineFuelConsumptionKg", "engineFuelConsumption", "engineFuelKg", "engineFuelLitres",
      "engineFuelCost", "engineFuelCostCCY", "engineFuelCostRCCY",
      "apuFuelConsumptionKg", "apuFuelKg", "apuFuelLitres", "apuFuelCostDirect", "apuFuelCostAllocated",
      "apuFuelCost", "apuFuelCostCCY", "apuFuelCostRCCY",
      "maintenanceReserveContribution", "maintenanceReserveContributionCCY", "maintenanceReserveContributionRCCY",
      "mrContribution", "mrContributionCCY", "mrContributionRCCY",
      "mrMonthly", "mrMonthlyCCY", "mrMonthlyRCCY",
      "qualifyingSchMxEvents", "qualifyingSchMxEventsCCY", "qualifyingSchMxEventsRCCY",
      "transitMaintenance", "transitMaintenanceCCY", "transitMaintenanceRCCY",
      "otherMaintenance", "otherMaintenanceCCY", "otherMaintenanceRCCY",
      "otherMxExpenses", "otherMxExpensesCCY", "otherMxExpensesRCCY",
      "rotableChanges", "rotableChangesCCY", "rotableChangesRCCY",
      "navigation", "navigationCCY", "navigationRCCY", "navEnr", "navTrml",
      "airport", "airportCCY", "airportRCCY", "aptLandingCost", "aptHandlingCost", "aptAvsecCost", "aptOtherCost",
      "otherDoc", "otherDocCCY", "otherDocRCCY", "otherDoc1", "otherDoc2", "otherDoc3",
      "crewAllowances", "crewAllowancesCCY", "crewAllowancesRCCY",
      "layoverCost", "layoverCostCCY", "layoverCostRCCY",
      "crewPositioningCost", "crewPositioningCostCCY", "crewPositioningCostRCCY",
      "totalCost", "totalCostCCY", "totalCostRCCY", "ftEffective", "mtowUsed",
      "msn", "eng1Esn", "eng2Esn", "apun", "sn", "snList", "mrDebug",
    ];
    costColumns.push(...COST_PERSIST_FIELDS);
    // updateOne already dropped keys outside the schema (strict mode); filter them up front.
    const persistedCostColumns = [...new Set(costColumns)].filter((key) => Flights.schema.path(key));

    // Chunked bulk writes instead of one concurrent updateOne per flight, which
    // exhausted the connection pool and memory on large schedules.
    const costUpdateOps = [];
    enrichedFlights.forEach((row) => {
      const $set = {};
      persistedCostColumns.forEach((key) => {
        if (row[key] !== undefined) $set[key] = row[key];
      });
      if (Object.keys($set).length === 0) return;
      costUpdateOps.push({
        updateOne: {
          filter: { _id: row._id, userId, category: row.category || "Planned" },
          update: { $set },
        },
      });
    });
    for (let i = 0; i < costUpdateOps.length; i += COST_SAVE_CHUNK_SIZE) {
      await Flights.bulkWrite(costUpdateOps.slice(i, i + COST_SAVE_CHUNK_SIZE), { ordered: false });
    }

    const actualUpdated = await recalculateActualCosts(userId);
    res.status(200).json({ success: true, updated: enrichedFlights.length, actualUpdated });
  } catch (error) {
    console.error("Error recalculating and saving cost page data:", error);
    res.status(500).json({ success: false, message: "Internal Server Error" });
  }
};

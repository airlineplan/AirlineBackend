/**
 * Shared cost enrichment for the FLIGHT master rows.
 *
 * The app has multiple generations of cost-input row shapes in the DB, so this
 * module normalizes config rows first and then computes direct plus allocated
 * costs in one batch so every consumer sees the same output.
 */

const { lookupSeverityRate } = require("./severityMatrix");
const { COST_COMPONENTS } = require("./costFields");
const { buildOwnershipCache, resolveFromCache, partKey } = require("../services/utilisationOwnership");
const {
  normalizeCurrencyCode: normalizeFxCurrencyCode,
  normalizeDateKey: normalizeFxDateKey,
  getCarriedForwardFxRate,
} = require("./fx");

const COST_FIELDS = [
  "engineFuelCost",
  "maintenanceReserveContribution",
  "transitMaintenance",
  "otherMaintenance",
  "navigation",
  "airport",
  "otherDoc",
  "crewAllowances",
  "layoverCost",
  "crewPositioningCost",
  "apuFuelCost",
  "mrMonthly",
  "qualifyingSchMxEvents",
  "otherMxExpenses",
  "rotableChanges",
  "totalCost",
];

const PRESERVED_FLIGHT_COST_FIELDS = [
  "crewAllowances",
  "layoverCost",
  "crewPositioningCost",
];

const toNumber = (value) => {
  if (value === null || value === undefined || value === "") return 0;
  if (typeof value === "number") return Number.isFinite(value) ? value : 0;
  const parsed = Number(String(value).replace(/,/g, ""));
  return Number.isFinite(parsed) ? parsed : 0;
};

const round2 = (value) => Number(toNumber(value).toFixed(2));

const normalize = (value) => String(value ?? "").trim().toUpperCase();

const normalizeMonthKey = (value) => {
  if (!value) return "";
  const raw = String(value).trim();
  const direct = raw.match(/^(\d{1,2})[/-](\d{2,4})$/);
  if (direct) {
    return `${String(Number(direct[1])).padStart(2, "0")}/${direct[2].slice(-2)}`;
  }

  const monthText = raw.match(/^([A-Z]{3})[- ]?(\d{2,4})$/i);
  if (monthText) {
    const monthMap = {
      JAN: "01", FEB: "02", MAR: "03", APR: "04", MAY: "05", JUN: "06",
      JUL: "07", AUG: "08", SEP: "09", OCT: "10", NOV: "11", DEC: "12",
    };
    const mm = monthMap[monthText[1].toUpperCase()];
    if (mm) return `${mm}/${monthText[2].slice(-2)}`;
  }

  const parsed = new Date(raw);
  if (!Number.isNaN(parsed.getTime())) {
    return `${String(parsed.getMonth() + 1).padStart(2, "0")}/${String(parsed.getFullYear()).slice(-2)}`;
  }

  return normalize(raw);
};

const parseDate = (value) => {
  if (!value) return null;
  if (value instanceof Date && !Number.isNaN(value.getTime())) return value;

  if (typeof value === "string") {
    const ddmmyyyy = value.match(/^(\d{1,2})[/-](\d{1,2})[/-](\d{2,4})$/);
    if (ddmmyyyy) {
      const [, dd, mm, yyyy] = ddmmyyyy;
      const year = yyyy.length === 2 ? `20${yyyy}` : yyyy;
      const parsed = new Date(`${year}-${String(mm).padStart(2, "0")}-${String(dd).padStart(2, "0")}`);
      if (!Number.isNaN(parsed.getTime())) return parsed;
    }

    const ddMonYY = value.match(/^(\d{1,2})[-\s/]([A-Z]{3})[-\s/](\d{2,4})$/i);
    if (ddMonYY) {
      const [, dd, mon, yy] = ddMonYY;
      const monthMap = {
        JAN: "01", FEB: "02", MAR: "03", APR: "04", MAY: "05", JUN: "06",
        JUL: "07", AUG: "08", SEP: "09", OCT: "10", NOV: "11", DEC: "12",
      };
      const mm = monthMap[mon.toUpperCase()];
      const year = yy.length === 2 ? `20${yy}` : yy;
      if (mm) {
        const parsed = new Date(`${year}-${mm}-${String(dd).padStart(2, "0")}`);
        if (!Number.isNaN(parsed.getTime())) return parsed;
      }
    }
  }

  const direct = new Date(value);
  if (!Number.isNaN(direct.getTime())) return direct;

  return null;
};

const getUtcMonthStart = (date) => new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), 1));

const getDaysInUtcMonth = (date) => new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();

const isSameUtcMonth = (a, b) => (
  a && b &&
  a.getUTCFullYear() === b.getUTCFullYear() &&
  a.getUTCMonth() === b.getUTCMonth()
);

const getExactExampleMonthlyFactor = (monthDate, fromDateValue, toDateValue) => {
  const monthStart = getUtcMonthStart(monthDate);
  const startDate = parseDate(fromDateValue);
  const endDate = parseDate(toDateValue);

  if (startDate && !endDate && isSameUtcMonth(startDate, monthStart)) {
    if (startDate.getUTCDate() === 1) return 1;
    return startDate.getUTCDate() / getDaysInUtcMonth(monthStart);
  }

  if (!startDate && endDate && isSameUtcMonth(endDate, monthStart)) {
    if (endDate.getUTCDate() === getDaysInUtcMonth(monthStart)) return 1;
    return endDate.getUTCDate() / 31;
  }

  if (startDate && endDate && isSameUtcMonth(startDate, monthStart) && isSameUtcMonth(endDate, monthStart)) {
    if (startDate.getUTCDate() === 1 && endDate.getUTCDate() === getDaysInUtcMonth(monthStart)) {
      return 1;
    }
    if (endDate.getUTCDate() === getDaysInUtcMonth(monthStart)) {
      if (startDate.getUTCDate() === 1) return 1;
      return startDate.getUTCDate() / getDaysInUtcMonth(monthStart);
    }
    if (startDate.getUTCDate() === 1) return endDate.getUTCDate() / 31;
    return endDate.getUTCDate() / 31;
  }

  if (startDate && isSameUtcMonth(startDate, monthStart)) {
    if (startDate.getUTCDate() === 1) return 1;
    return startDate.getUTCDate() / getDaysInUtcMonth(monthStart);
  }

  if (endDate && isSameUtcMonth(endDate, monthStart)) {
    if (endDate.getUTCDate() === getDaysInUtcMonth(monthStart)) return 1;
    return endDate.getUTCDate() / 31;
  }

  return 1;
};

const isWithinRange = (targetDate, fromValue, toValue) => {
  if (!targetDate) return true;
  const from = parseDate(fromValue);
  const to = parseDate(toValue);
  if (from && targetDate < from) return false;
  if (to && targetDate > to) return false;
  return true;
};

const pick = (row, keys) => {
  for (const key of keys) {
    if (row?.[key] !== undefined && row?.[key] !== null && row?.[key] !== "") {
      return row[key];
    }
  }
  return "";
};

const normalizeMetric = (value) => {
  const raw = normalize(value);
  if (!raw) return "";
  if (["DEPARTURE", "DEPARTURES", "CYCLE", "CYCLES"].includes(raw)) return "DEPARTURES";
  if (["BH", "BLOCKHOURS", "BLOCK HOURS"].includes(raw)) return "BH";
  if (["FH", "FLIGHTHOURS", "FLIGHT HOURS"].includes(raw)) return "FH";
  if (["FT", "FLIGHTTIME", "FLIGHT TIME"].includes(raw)) return "FT";
  if (["MONTH", "MONTHLY", "DAYS", "DAY", "CALENDAR"].includes(raw)) return "MONTH";
  if (["APUHR", "APU HR", "APUHOUR", "APU HOUR", "APUHOURS", "APU HOURS"].includes(raw)) return "APUHR";
  return raw;
};

const normalizeReserveDriver = value => ["CYCLE", "CYCLES"].includes(normalize(value)) ? "CYCLES" : normalizeMetric(value);

const normalizeCostCodeId = (value) => normalize(value).replace(/[^A-Z0-9]/g, "");

const DEFAULT_NAV_MTOW_TIERS = [73000, 77000, 78000, 79000];

const normalizeNavMtowTiers = (value = []) => {
  const source = Array.isArray(value) && value.length > 0 ? value : DEFAULT_NAV_MTOW_TIERS;
  const tiers = [];
  source.forEach((tier) => {
    const numeric = toNumber(tier);
    if (numeric > 0 && !tiers.includes(numeric)) tiers.push(numeric);
  });
  return tiers.length > 0 ? tiers : [...DEFAULT_NAV_MTOW_TIERS];
};

const inferAllocationCostCode = (row = {}) => {
  const explicit = normalizeCostCodeId(pick(row, ["costCode", "cost"]));
  if (explicit) return explicit;

  const label = normalize(pick(row, ["label", "basisOfAllocation", "description"]));
  if (!label) return "";
  if (label.includes("APU") && label.includes("FUEL")) return "APUFUELCOST";
  if (label.includes("MAINTENANCE RESERVE")) return "MRMONTHLY";
  if (label.includes("OTHER MAINTENANCE") || label.includes("OTHER MX")) return "OTHERMXEXPENSES";
  if (label.includes("ROTABLE")) return "ROTABLECHANGES";
  if (label.includes("SCHEDULE") && label.includes("MX")) return "QUALIFYINGSCHMXEVENTS";
  return normalizeCostCodeId(label);
};

const getFlightDate = (flight) => parseDate(flight?.date);
const getFlightMonthKey = (flight) => normalizeMonthKey(flight?.date);
const getFlightMonthNumber = (flight) => {
  const date = getFlightDate(flight);
  return date ? date.getUTCMonth() + 1 : 0;
};
const getFlightRegistration = (flight) => normalize(flight?.aircraft?.registration || flight?.acftRegn || flight?.registration);
const getFlightMsn = (flight) => normalize(flight?.aircraft?.msn) || normalize(flight?.msn);
const getFlightVariant = (flight) => normalize(flight?.variant);
const getFlightAircraftKey = (flight) => (
  getFlightRegistration(flight) ||
  getFlightMsn(flight) ||
  getFlightVariant(flight)
);
const getFlightAircraftIdentityKey = (flight) => (
  getFlightRegistration(flight) ||
  getFlightMsn(flight)
);
const getFlightPartNumber = (flight) => normalize(flight?.acftType || flight?.variant);
const getFlightSector = (flight) => normalize(flight?.sector) || [flight?.depStn, flight?.arrStn].filter(Boolean).join("-").toUpperCase();
const getFlightDep = (flight) => normalize(flight?.depStn);
const getFlightArr = (flight) => normalize(flight?.arrStn);
const getFlightDomIntl = (flight) => normalize(flight?.domIntl);
const getFlightEffectiveFt = (flight) => {
  const ft = toNumber(flight?.ft);
  if (ft > 0) return ft;
  const fh = toNumber(flight?.fh);
  if (fh > 0) return fh;
  return toNumber(flight?.bh);
};
const getFlightMtow = (flight, fleetRows = []) => {
  const flightDate = getFlightDate(flight);
  const regn = getFlightRegistration(flight);
  const msn = getFlightMsn(flight);
  const variant = getFlightVariant(flight);
  if (!flightDate) return 0;

  const validRows = (Array.isArray(fleetRows) ? fleetRows : []).filter((row) => {
    const entry = parseDate(row?.entry);
    const exit = parseDate(row?.exit);
    if (entry && flightDate < entry) return false;
    if (exit && flightDate > exit) return false;
    if (toNumber(row?.mtow) <= 0) return false;
    return true;
  });

  const findBest = (predicate) => validRows.filter(predicate).sort((a, b) => {
    const aEntry = parseDate(a?.entry)?.getTime() || 0;
    const bEntry = parseDate(b?.entry)?.getTime() || 0;
    return bEntry - aEntry;
  })[0];

  const best =
    (regn && findBest((row) => normalize(row?.regn) === regn)) ||
    (msn && findBest((row) => normalize(row?.sn) === msn)) ||
    (variant && findBest((row) => normalize(row?.variant) === variant || normalize(row?.type) === variant));

  return toNumber(best?.mtow);
};
const getFlightLoadFactor = (flight) => {
  const explicit =
    flight?.paxLF ??
    flight?.plf ??
    flight?.loadFactor ??
    flight?.loadFactorPct;

  const explicitValue = toNumber(explicit);
  if (explicitValue > 0) return explicitValue;

  const rsk = toNumber(flight?.rsk);
  const ask = toNumber(flight?.ask);
  if (ask > 0 && rsk >= 0) return round2((rsk / ask) * 100);

  const pax = toNumber(flight?.pax);
  const seats = toNumber(flight?.seats);
  if (seats > 0 && pax >= 0) return round2((pax / seats) * 100);

  return 0;
};

const getLatestFlightForAircraft = (flights = [], aircraftFlight, {
  requireBeforeOrOnDate = false,
} = {}) => {
  const aircraftKey = getFlightRegistration(aircraftFlight);
  if (!aircraftKey) return null;

  const currentDate = getFlightDate(aircraftFlight);
  let latest = null;

  flights.forEach((candidate) => {
    if (getFlightRegistration(candidate) !== aircraftKey) return;

    const candidateDate = getFlightDate(candidate);
    if (!candidateDate) return;
    if (requireBeforeOrOnDate && currentDate && candidateDate > currentDate) return;

    if (!latest) {
      latest = candidate;
      return;
    }

    const latestDate = getFlightDate(latest);
    if (!latestDate || candidateDate > latestDate) {
      latest = candidate;
      return;
    }

    if (candidateDate.getTime() === latestDate.getTime()) {
      const candidateFlight = String(candidate?.flight || "");
      const latestFlight = String(latest?.flight || "");
      if (candidateFlight > latestFlight) latest = candidate;
    }
  });

  return latest;
};

const getApuFuelPriceSourceFlight = (flight, flights = [], apuUsageRow = {}) => {
  const isAdditionalUse = isAdditionalApuUseRow(apuUsageRow);
  const hasArrivalStation = Boolean(normalize(flight?.arrStn));
  if (!isAdditionalUse || hasArrivalStation) return flight;

  const sourceFlight = getLatestFlightForAircraft(flights, flight, {
    requireBeforeOrOnDate: true,
  });
  return sourceFlight || flight;
};

const getConvertedRuleAmount = (rule) => {
  if (!rule) return 0;
  return toNumber(rule.costRCCY) > 0 ? toNumber(rule.costRCCY) : toNumber(rule.cost || 0);
};

const getTransitIdentifierRank = (row) => {
  if (row?.sn) return 4;
  if (row?.acftRegn) return 3;
  if (row?.pn) return 2;
  if (row?.variant) return 1;
  return 0;
};

const matchesOtherMxRow = (row, {
  flightDate,
  depStn,
  variant,
  acftReg,
  pn,
  msn,
}) => {
  if (!matchesOptional(row.depStn, depStn)) return false;
  if (!matchesOptional(row.variant, variant)) return false;
  if (!matchesOptional(row.acftRegn, acftReg)) return false;
  if (!matchesOptional(row.pn, pn)) return false;
  if (!matchesOptional(row.sn, msn)) return false;
  return isWithinRange(flightDate, row.fromDate, row.toDate);
};

const rangesOverlap = (startA, endA, startBValue, endBValue) => {
  const startB = parseDate(startBValue);
  const endB = parseDate(endBValue);
  if (startB && endA && endA < startB) return false;
  if (endB && startA && startA > endB) return false;
  return true;
};

const matchesOtherMxFleetAircraft = (row, fleetRow) => {
  if (fleetRow?.category && normalize(fleetRow.category) !== "AIRCRAFT") return false;
  if (!matchesOptional(row.acftRegn, normalize(fleetRow?.regn))) return false;
  if (!matchesOptional(row.sn, normalize(fleetRow?.sn))) return false;

  const fleetVariant = normalize(fleetRow?.variant);
  const fleetType = normalize(fleetRow?.type);
  if (row.variant && row.variant !== fleetVariant && row.variant !== fleetType) return false;
  if (row.pn && row.pn !== fleetType && row.pn !== fleetVariant) return false;

  return true;
};

const getOtherMxMonthlyAircraftCount = (row, monthDate, monthFlights = [], fleetRows = []) => {
  const monthStart = getUtcMonthStart(monthDate);
  const monthEnd = getUtcMonthEnd(monthDate);
  const matchingFleetKeys = new Set();

  (Array.isArray(fleetRows) ? fleetRows : []).forEach((fleetRow) => {
    if (!matchesOtherMxFleetAircraft(row, fleetRow)) return;
    if (!rangesOverlap(monthStart, monthEnd, fleetRow.entry, fleetRow.exit)) return;
    const key = normalize(fleetRow.regn) || normalize(fleetRow.sn);
    if (key) matchingFleetKeys.add(key);
  });

  if (matchingFleetKeys.size > 0) return matchingFleetKeys.size;

  const flightAircraftKeys = new Set();
  (Array.isArray(monthFlights) ? monthFlights : []).forEach((flight) => {
    const key = getFlightAircraftIdentityKey(flight);
    if (key) flightAircraftKeys.add(key);
  });
  return flightAircraftKeys.size || 1;
};

const buildLegacyMonthRecords = (row, valueKeys = []) => {
  const records = [];
  const pushIfPresent = (monthValue, amount, extra = {}) => {
    const month = normalizeMonthKey(monthValue);
    const numeric = toNumber(amount);
    if (month && numeric !== 0) {
      records.push({ ...row, ...extra, month, amount: numeric });
    }
  };

  const primary = valueKeys.length ? pick(row, valueKeys) : pick(row, ["value", "cost", "fuelConsumption", "consumption", "setRate", "rate"]);
  if (primary !== "" && !pick(row, ["m1", "m2", "value1", "value2", "apr", "may"])) {
    pushIfPresent(pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"]), primary);
  }

  pushIfPresent(pick(row, ["m1Label", "month1", "mmmYy1", "period1", "aprLabel", "aprMonth", "monthApr", "monthA"]), pick(row, ["m1", "value1", "apr"]));
  pushIfPresent(pick(row, ["m2Label", "month2", "mmmYy2", "period2", "mayLabel", "mayMonth", "monthMay", "monthB"]), pick(row, ["m2", "value2", "may"]));

  if (records.length === 0) {
    const explicitMonth = pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"]);
    if (explicitMonth) {
      pushIfPresent(explicitMonth, primary);
    }
  }

  return records;
};

const buildThresholdMap = (row) => {
  return getPlfThresholdEntries(row);
};

const PLF_PERCENT_KEY_RE = /^p(\d{1,3})$/i;

const getPlfThresholdNumber = (key) => {
  const match = String(key ?? "").match(PLF_PERCENT_KEY_RE);
  if (!match) return null;
  const threshold = Number(match[1]);
  if (!Number.isFinite(threshold) || threshold <= 0 || threshold > 100) return null;
  return threshold;
};

const getPlfThresholdKeys = (row, { includeCarryForward = true } = {}) => Object.keys(row || {})
  .filter((key) => {
    const threshold = getPlfThresholdNumber(key);
    if (threshold === null) return false;
    if (!includeCarryForward && threshold === 100) return false;
    return true;
  })
  .sort((a, b) => getPlfThresholdNumber(a) - getPlfThresholdNumber(b));

const getPlfCarryForwardValue = (row) => {
  let lastValue = null;
  for (const key of getPlfThresholdKeys(row, { includeCarryForward: false })) {
    const raw = row?.[key];
    if (raw === "" || raw === null || raw === undefined) continue;
    lastValue = round2(toNumber(raw));
  }
  return lastValue ?? 1;
};

const getPlfThresholdEntries = (row) => getPlfThresholdKeys(row).map((key) => ({
  threshold: getPlfThresholdNumber(key),
  factor: key.toLowerCase() === "p100" ? getPlfCarryForwardValue(row) : toNumber(row?.[key]),
})).filter((entry) => Number.isFinite(entry.threshold));

const extractPlfEffectRecords = (rows = []) => {
  const records = [];
  let currentSectorOrGcd = "";
  let currentGcd = "";

  rows.forEach((row) => {
    if (!row) return;

    if (row.rowType === "header") {
      const headerRow = { rowType: "header" };
      getPlfThresholdKeys(row, { includeCarryForward: false }).forEach((key) => {
        headerRow[key] = "";
      });
      records.push(headerRow);
      return;
    }

    const sectorOrGcd = normalizeFuelValue(pick(row, ["sectorOrGcd", "sector", "type"]));
    const gcd = normalizeFuelValue(pick(row, ["gcd"]));
    const acftRegn = normalizeFuelValue(pick(row, ["acftRegn", "acftReg", "acft", "regn"]));

    if (row.rowType === "sector" || (!acftRegn && (sectorOrGcd || gcd))) {
      if (sectorOrGcd) currentSectorOrGcd = sectorOrGcd;
      if (gcd) currentGcd = gcd;
      return;
    }

    const effectiveSector = sectorOrGcd || currentSectorOrGcd;
    const effectiveGcd = gcd || currentGcd;
    if (!effectiveSector && !acftRegn) return;

    const record = {
      sectorOrGcd: effectiveSector,
      gcd: effectiveGcd,
      acftRegn,
    };

    getPlfThresholdKeys(row).forEach((key) => {
      const value = key.toLowerCase() === "p100" ? getPlfCarryForwardValue(row) : row?.[key];
      record[key] = value === "" ? "" : toNumber(value);
    });

    records.push(record);
  });

  return records;
};

const flattenPlfEffectRows = (rows = []) => extractPlfEffectRecords(rows);

const groupPlfEffectRows = (rows = []) => {
  const grouped = [];
  const sectors = new Map();

  rows.forEach((row) => {
    if (row?.rowType === "header") {
      const headerRow = { rowType: "header" };
      getPlfThresholdKeys(row, { includeCarryForward: false }).forEach((key) => {
        headerRow[key] = "";
      });
      grouped.push(headerRow);
      return;
    }

    const sectorKey = normalizeFuelValue(row?.sectorOrGcd);
    const acftRegn = normalizeFuelValue(row?.acftRegn);
    if (!sectorKey && !acftRegn) return;

    if (!sectors.has(sectorKey)) {
      const sectorRow = {
        rowType: "sector",
        sectorOrGcd: sectorKey,
        gcd: normalizeFuelValue(row?.gcd),
      };
      sectors.set(sectorKey, {
        sectorRow,
        aircraft: new Map(),
        order: [],
      });
      grouped.push(sectorRow);
    }

    const group = sectors.get(sectorKey);
    if (!acftRegn) return;

    const aircraftRow = {
      rowType: "aircraft",
      sectorOrGcd: sectorKey,
      gcd: normalizeFuelValue(row?.gcd || group.sectorRow.gcd),
      acftRegn,
    };

    getPlfThresholdKeys(row).forEach((key) => {
      const value = key.toLowerCase() === "p100" ? getPlfCarryForwardValue(row) : row?.[key];
      aircraftRow[key] = value === "" ? "" : toNumber(value);
    });

    group.aircraft.set(acftRegn, aircraftRow);
    group.order.push(acftRegn);
    grouped.push(aircraftRow);
  });

  sectors.forEach((group) => {
    if (!group.sectorRow.gcd) {
      const firstAircraft = group.order.length ? group.aircraft.get(group.order[0]) : null;
      group.sectorRow.gcd = firstAircraft?.gcd || "";
    }
    group.order.forEach((acftRegn) => {
      const aircraftRow = group.aircraft.get(acftRegn);
      if (aircraftRow && !aircraftRow.p100) aircraftRow.p100 = getPlfCarryForwardValue(aircraftRow);
    });
  });

  return grouped;
};

const normalizeFuelValue = (value) => {
  if (value === null || value === undefined) return "";
  return String(value).trim();
};

const FUEL_MONTH_LABEL_KEYS = ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"];
const FUEL_CONSUMPTION_KEYS = ["fuelConsumptionKg", "fuelConsumption", "consumption", "fuelKg", "value", "rate"];
const FUEL_INDEX_MONTH_LABEL_KEYS = ["month1", "month2", "month3", "month4", "month5", "m1Label", "m2Label", "m3Label", "m4Label", "m5Label"];
const FUEL_INDEX_VALUE_KEYS = ["m1", "m2", "m3", "m4", "m5", "value1", "value2", "value3", "value4", "value5", "fuelConsumptionIndex", "index"];

const extractFuelConsumptionRecords = (rows = []) => {
  const records = [];
  let currentSectorOrGcd = "";
  let currentGcd = "";

  rows.forEach((row) => {
    if (!row) return;

    const sectorOrGcd = normalizeFuelValue(pick(row, ["sectorOrGcd", "sector", "type", "fuelBasis"]));
    const gcd = normalizeFuelValue(pick(row, ["gcd"]));
    const acftRegn = normalizeFuelValue(pick(row, ["acftRegn", "acftReg", "acft", "regn"]));
    const ccy = normalizeFuelValue(pick(row, ["ccy"]));
    const reportingAmount = toNumber(pick(row, ["reportingAmount", "costRCCY"]));

    if (row.rowType === "sector" || (!acftRegn && (sectorOrGcd || gcd))) {
      if (sectorOrGcd) currentSectorOrGcd = sectorOrGcd;
      if (gcd) currentGcd = gcd;
      return;
    }

    const effectiveSector = sectorOrGcd || currentSectorOrGcd;
    const effectiveGcd = gcd || currentGcd;
    const monthRecords = buildLegacyMonthRecords(row, FUEL_CONSUMPTION_KEYS);
    if (monthRecords.length > 0) {
      monthRecords.forEach((record) => {
        records.push({
          sectorOrGcd: effectiveSector,
          gcd: effectiveGcd,
          acftRegn,
          ccy,
          reportingAmount,
          month: normalizeFuelValue(record.month),
          fuelConsumptionKg: round2(record.amount),
          fuelPrice: toNumber(pick(record, ["fuelPrice", "price"])),
        });
      });
      return;
    }

    const month = normalizeMonthKey(pick(row, FUEL_MONTH_LABEL_KEYS));
    const fuelConsumptionKg = round2(pick(row, FUEL_CONSUMPTION_KEYS));

    if (!effectiveSector && !acftRegn && !month && fuelConsumptionKg === 0) return;
    if (!acftRegn && !fuelConsumptionKg && !month) return;

    records.push({
      sectorOrGcd: effectiveSector,
      gcd: effectiveGcd,
      acftRegn,
      ccy,
      reportingAmount,
      month,
      fuelConsumptionKg,
      fuelPrice: toNumber(pick(row, ["fuelPrice", "price"])),
    });
  });

  return records.filter((row) => row.sectorOrGcd || row.acftRegn || row.month || row.fuelConsumptionKg);
};

const normalizeFuelConsum = (rows = []) => extractFuelConsumptionRecords(rows).map((row) => ({
  sectorOrGcd: normalize(row.sectorOrGcd),
  gcd: normalize(row.gcd),
  acftRegn: normalize(row.acftRegn),
  ccy: normalize(row.ccy),
  reportingAmount: toNumber(row.reportingAmount),
  month: normalizeMonthKey(row.month),
  fuelConsumptionKg: round2(row.fuelConsumptionKg),
  fuelPrice: toNumber(row.fuelPrice),
}));

const flattenFuelConsumRows = (rows = []) => extractFuelConsumptionRecords(rows);

const extractFuelConsumIndexRecords = (rows = []) => {
  const records = [];
  let currentMonths = [];

  rows.forEach((row) => {
    if (!row) return;

    const acftRegn = normalizeFuelValue(pick(row, ["acftRegn", "acftReg", "acft", "regn"]));
    const labels = [
      normalizeMonthKey(pick(row, ["month1"])),
      normalizeMonthKey(pick(row, ["month2"])),
      normalizeMonthKey(pick(row, ["month3"])),
      normalizeMonthKey(pick(row, ["month4"])),
      normalizeMonthKey(pick(row, ["month5"])),
    ];
    const values = [
      pick(row, ["m1", "value1", "index1"]),
      pick(row, ["m2", "value2", "index2"]),
      pick(row, ["m3", "value3", "index3"]),
      pick(row, ["m4", "value4", "index4"]),
      pick(row, ["m5", "value5", "index5"]),
    ];

    const explicitMonth = normalizeMonthKey(pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"]));
    const explicitValue = pick(row, ["fuelConsumptionIndex", "index", "value"]);
    if (explicitMonth && explicitValue !== "") {
      records.push({
        acftRegn,
        month1: labels[0] || "",
        month2: labels[1] || "",
        month3: labels[2] || "",
        month4: labels[3] || "",
        month5: labels[4] || "",
        month: explicitMonth,
        fuelConsumptionIndex: round2(explicitValue),
      });
      return;
    }

    const hasLabelOnly = labels.some(Boolean) && !acftRegn && values.every((value) => value === "" || value === null || value === undefined);
    if (hasLabelOnly) {
      currentMonths = labels.filter(Boolean);
      return;
    }

    const monthLabels = labels.some(Boolean) ? labels.filter(Boolean) : currentMonths;
    if (monthLabels.length === 0 && !acftRegn) return;

    let carry = "";
    monthLabels.forEach((month, index) => {
      const raw = values[index];
      const parsed = raw === "" || raw === null || raw === undefined ? "" : toNumber(raw);
      if (parsed !== "") carry = parsed;
      if (carry === "") return;
      records.push({
        acftRegn,
        month1: labels[0] || "",
        month2: labels[1] || "",
        month3: labels[2] || "",
        month4: labels[3] || "",
        month5: labels[4] || "",
        month,
        fuelConsumptionIndex: round2(carry),
      });
    });
  });

  return records.filter((row) => row.acftRegn || row.month);
};

const normalizeFuelConsumIndex = (rows = []) => extractFuelConsumIndexRecords(rows).map((row) => ({
  acftRegn: normalize(row.acftRegn),
  month1: normalizeMonthKey(row.month1),
  month2: normalizeMonthKey(row.month2),
  month3: normalizeMonthKey(row.month3),
  month4: normalizeMonthKey(row.month4),
  month5: normalizeMonthKey(row.month5),
  month: normalizeMonthKey(row.month),
  fuelConsumptionIndex: round2(row.fuelConsumptionIndex),
}));

const flattenFuelConsumIndexRows = (rows = []) => extractFuelConsumIndexRecords(rows);

const groupFuelConsumIndexRows = (rows = []) => {
  const grouped = [];
  const aircraftMap = new Map();
  const monthOrder = [];
  let headerLabels = [];

  rows.forEach((row) => {
    const acftRegn = normalizeFuelValue(row?.acftRegn);
    const month = normalizeMonthKey(row?.month);
    const value = toNumber(row?.fuelConsumptionIndex ?? row?.value ?? row?.m1 ?? row?.m2 ?? row?.m3 ?? row?.m4 ?? row?.m5);
    if (!acftRegn || !month) return;

    if (headerLabels.length === 0) {
      headerLabels = [
        normalizeMonthKey(row?.month1),
        normalizeMonthKey(row?.month2),
        normalizeMonthKey(row?.month3),
        normalizeMonthKey(row?.month4),
        normalizeMonthKey(row?.month5),
      ].filter(Boolean);
    }
    if (!monthOrder.includes(month)) monthOrder.push(month);
    if (!aircraftMap.has(acftRegn)) {
      aircraftMap.set(acftRegn, {});
    }
    aircraftMap.get(acftRegn)[month] = value;
  });

  const monthLabels = headerLabels.length ? headerLabels.slice(0, 5) : monthOrder.slice(0, 5);
  aircraftMap.forEach((monthValues, acftRegn) => {
    const row = {
      acftRegn,
      month1: monthLabels[0] || "",
      month2: monthLabels[1] || "",
      month3: monthLabels[2] || "",
      month4: monthLabels[3] || "",
      month5: monthLabels[4] || "",
      m1: "",
      m2: "",
      m3: "",
      m4: "",
      m5: "",
    };

    monthLabels.forEach((month, index) => {
      row[`m${index + 1}`] = monthValues[month] !== undefined ? monthValues[month] : "";
    });
    grouped.push(row);
  });

  return grouped;
};

const groupFuelConsumRows = (rows = []) => {
  const grouped = [];
  const sectorMap = new Map();

  rows.forEach((row) => {
    const sectorKey = normalizeFuelValue(row?.sectorOrGcd);
    const acftRegn = normalizeFuelValue(row?.acftRegn);
    const month = normalizeFuelValue(row?.month || row?.mmmYy || row?.mmmYY || row?.period || row?.mth || row?.mmYY);
    const fuelConsumptionKg = row?.fuelConsumptionKg ?? row?.fuelConsumption ?? row?.consumption ?? row?.fuelKg ?? row?.value ?? row?.rate;
    const numericFuel = toNumber(fuelConsumptionKg);

    if (!sectorKey && !acftRegn && !month && numericFuel === 0) return;

    if (!sectorMap.has(sectorKey)) {
      const sectorRow = {
        rowType: "sector",
        sectorOrGcd: sectorKey,
        gcd: normalizeFuelValue(row?.gcd),
      };
      sectorMap.set(sectorKey, {
        sectorRow,
        months: [],
        aircraft: new Map(),
        order: [],
      });
      grouped.push(sectorRow);
    }

    const group = sectorMap.get(sectorKey);

    if (month && !group.months.includes(month)) {
      group.months.push(month);
    }

    if (!acftRegn) return;

    if (!group.aircraft.has(acftRegn)) {
      const aircraftRow = {
        rowType: "aircraft",
        sectorOrGcd: sectorKey,
        gcd: normalizeFuelValue(row?.gcd || group.sectorRow.gcd),
        acftRegn,
        m1: "",
        m2: "",
      };
      group.aircraft.set(acftRegn, aircraftRow);
      group.order.push(acftRegn);
      grouped.push(aircraftRow);
    }

    const aircraftRow = group.aircraft.get(acftRegn);
    const monthIndex = group.months.indexOf(month);
    if (monthIndex >= 0 && monthIndex < 2) {
      aircraftRow[monthIndex === 0 ? "m1" : "m2"] = row?.fuelConsumptionKg !== undefined && row?.fuelConsumptionKg !== null
        ? row.fuelConsumptionKg
        : numericFuel;
    }
  });

  sectorMap.forEach((group) => {
    group.sectorRow.month1 = group.months[0] || "";
    group.sectorRow.month2 = group.months[1] || "";
    if (!group.sectorRow.gcd) {
      const firstAircraft = group.order.length ? group.aircraft.get(group.order[0]) : null;
      group.sectorRow.gcd = firstAircraft?.gcd || "";
    }
    group.order.forEach((acftRegn) => {
      const aircraftRow = group.aircraft.get(acftRegn);
      aircraftRow.month1 = group.sectorRow.month1;
      aircraftRow.month2 = group.sectorRow.month2;
      if (!aircraftRow.gcd) aircraftRow.gcd = group.sectorRow.gcd || "";
    });
  });

  return grouped;
};

const normalizeApuUsage = (rows = []) => rows.map((row) => {
  const station = normalize(pick(row, ["stn", "arrStn", "station"]));
  return {
    arrStn: station,
    stn: station,
    fromDate: pick(row, ["fromDate", "fromDt"]),
    toDate: pick(row, ["toDate", "toDt"]),
    variant: normalize(pick(row, ["variant", "var"])),
    acftRegn: normalize(pick(row, ["acftRegn", "acftReg", "acft"])),
    apuHours: toNumber(pick(row, ["apuHours", "apuHr", "apuHrPerDay", "hours"])),
    apuHrPerDay: toNumber(pick(row, ["apuHrPerDay", "apuHours", "apuHr", "hours"])),
    consumptionPerApuHour: toNumber(pick(row, ["consumptionPerApuHour", "consumptionKgPerApuHr", "kgPerApuHr", "consumption", "apuFuel", "cost", "value"])),
    kgPerApuHr: toNumber(pick(row, ["kgPerApuHr", "consumptionKgPerApuHr", "consumptionPerApuHour", "consumption", "apuFuel", "cost", "value"])),
    basis: normalizeMetric(pick(row, ["basis"])),
    ccy: normalize(pick(row, ["ccy"])),
    addlnUse: normalize(pick(row, ["addlnUse", "addln", "additionalUse", "addlnUsage"])) || "N",
    costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
  };
}).map((row) => {
  if (row.addlnUse === "Y") {
    return {
      ...row,
      toDate: row.fromDate || row.toDate,
    };
  }
  return {
    ...row,
    addlnUse: row.addlnUse || "N",
  };
}).filter((row) => row.stn || row.variant || row.acftRegn || row.fromDate || row.toDate || row.apuHours || row.consumptionPerApuHour);

const normalizePlfEffect = (rows = []) => rows.filter((row) => row?.rowType !== "header").map((row) => ({
  sectorOrGcd: normalize(pick(row, ["sectorOrGcd", "sector", "type", "gcd"])),
  acftRegn: normalize(pick(row, ["acftRegn", "acftReg", "acft"])),
  ...Object.fromEntries(getPlfThresholdKeys(row).map((key) => [
    key,
    key.toLowerCase() === "p100" ? getPlfCarryForwardValue(row) : toNumber(row?.[key]),
  ])),
  thresholds: buildThresholdMap(row),
})).filter((row) => row.sectorOrGcd || row.acftRegn || row.thresholds.length);

const normalizeFuelPrice = (rows = []) => {
  const normalized = [];
  rows.forEach((row) => {
    const base = {
      station: normalize(pick(row, ["station", "intoPlane", "stn"])),
      ccy: normalize(pick(row, ["ccy", "currency"])),
      kgPerLtr: toNumber(pick(row, ["kgPerLtr", "kgLtr", "density"])),
      costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
    };

    const monthRecords = buildLegacyMonthRecords(row, ["intoPlaneRate", "cost", "value"]);
    if (monthRecords.length > 0) {
      monthRecords.forEach((record) => {
        normalized.push({
          ...base,
          month: record.month,
          intoPlaneRate: round2(record.amount),
        });
      });
    } else {
      normalized.push({
        ...base,
        month: normalizeMonthKey(pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"])),
        intoPlaneRate: round2(pick(row, ["intoPlaneRate", "cost", "value", "m1", "m2"])),
      });
    }
  });
  return normalized.filter((row) => row.station || row.month || row.intoPlaneRate);
};

const FUEL_PRICE_MONTH_KEYS = ["m1", "m2"];
const FUEL_PRICE_HEADER_KEYS = ["month1", "month2"];

const extractFuelPriceRecords = (rows = []) => {
  const records = [];
  let currentMonth1 = "";
  let currentMonth2 = "";
  const parseMaybeNumber = (value) => {
    if (value === "" || value === null || value === undefined) return null;
    if (typeof value === "number") return Number.isFinite(value) ? value : null;
    const parsed = Number(String(value).replace(/,/g, ""));
    return Number.isFinite(parsed) ? parsed : null;
  };

  rows.forEach((row) => {
    if (!row) return;

    const station = normalizeFuelValue(pick(row, ["station", "intoPlane", "stn"]));
    const ccy = normalizeFuelValue(pick(row, ["ccy", "currency"]));
    const kgPerLtr = pick(row, ["kgPerLtr", "kgLtr", "density"]);
    const costRCCY = toNumber(pick(row, ["costRCCY", "reportingAmount"]));
    const month1 = normalizeMonthKey(pick(row, ["month1", "m1Label"]));
    const month2 = normalizeMonthKey(pick(row, ["month2", "m2Label"]));
    const m1 = pick(row, ["m1", "value1", "apr"]);
    const m2 = pick(row, ["m2", "value2", "may"]);

    if (row.rowType === "header" || (!station && (month1 || month2))) {
      if (month1) currentMonth1 = month1;
      if (month2) currentMonth2 = month2;
      return;
    }

    const header1 = month1 || currentMonth1;
    const header2 = month2 || currentMonth2;
    const firstValue = parseMaybeNumber(m1);
    const secondValue = parseMaybeNumber(m2);
    const carryFirst = firstValue ?? secondValue;
    const carrySecond = secondValue ?? firstValue;

    if (!station && !header1 && !header2 && carryFirst === null && carrySecond === null) return;

    if (header1 && carryFirst !== null) {
      records.push({
        station,
        ccy,
        kgPerLtr: toNumber(kgPerLtr),
        costRCCY,
        month: header1,
        intoPlaneRate: round2(carryFirst),
        month1: header1,
        month2: header2,
      });
    }

    if (header2 && carrySecond !== null) {
      records.push({
        station,
        ccy,
        kgPerLtr: toNumber(kgPerLtr),
        costRCCY,
        month: header2,
        intoPlaneRate: round2(carrySecond),
        month1: header1,
        month2: header2,
      });
    }
  });

  return records.filter((row) => row.station || row.month || row.intoPlaneRate);
};

const flattenFuelPriceRows = (rows = []) => extractFuelPriceRecords(rows);

const groupFuelPriceRows = (rows = []) => {
  const grouped = [];
  const stationMap = new Map();
  const monthOrder = [];

  rows.forEach((row) => {
    const station = normalizeFuelValue(row?.station);
    const month = normalizeMonthKey(row?.month);
    if (!station || !month) return;

    if (!monthOrder.includes(month)) monthOrder.push(month);
    if (!stationMap.has(station)) {
      stationMap.set(station, {
        station,
        ccy: normalizeFuelValue(row?.ccy),
        kgPerLtr: row?.kgPerLtr !== undefined ? row.kgPerLtr : "",
        costRCCY: toNumber(row?.costRCCY),
        values: {},
      });
    }
    const group = stationMap.get(station);
    if (!group.ccy) group.ccy = normalizeFuelValue(row?.ccy);
    if (!group.kgPerLtr && row?.kgPerLtr !== undefined) group.kgPerLtr = row.kgPerLtr;
    if (!group.costRCCY && row?.costRCCY !== undefined) group.costRCCY = row.costRCCY;
    group.values[month] = row?.intoPlaneRate !== undefined && row?.intoPlaneRate !== null ? row.intoPlaneRate : "";
  });

  stationMap.forEach((group) => {
    const month1 = monthOrder[0] || "";
    const month2 = monthOrder[1] || "";
    grouped.push({
      station: group.station,
      ccy: group.ccy,
      kgPerLtr: group.kgPerLtr,
      costRCCY: group.costRCCY,
      month1,
      month2,
      m1: month1 ? group.values[month1] ?? "" : "",
      m2: month2 ? group.values[month2] ?? "" : "",
    });
  });

  return grouped;
};

const normalizeLeasedReserve = (rows = []) => rows.map((row) => ({
  ...row,
  mrAccId: pick(row, ["mrAccId", "mrAccountId", "MR Acc ID"]),
  schMxEvent: pick(row, ["schMxEvent", "schEvent", "event"]),
  acftRegn: normalize(pick(row, ["acftRegn", "aircraftRegn", "acftReg", "acft"])),
  pn: normalize(pick(row, ["pn"])),
  sn: normalize(pick(row, ["sn", "esn", "apun", "msn"])),
  setBalance: toNumber(pick(row, ["setBalance"])),
  setRate: row.setRateType === "SM" ? 0 : toNumber(pick(row, ["setRate", "rate", "contribution"])),
  setRateType: row.setRateType === "SM" ? "SM" : "VALUE",
  asOnDate: pick(row, ["asOnDate", "date", "fromDate"]),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  driver: normalizeReserveDriver(pick(row, ["driver"])),
  annualEscl: toNumber(pick(row, ["annualEscl", "annualEscalation", "escl"])),
  annualEscalation: toNumber(pick(row, ["annualEscalation", "annualEscl", "escl"])),
  anniversary: pick(row, ["anniversary", "anniversaryDate", "anniversaryDt"]),
  anniversaryDate: pick(row, ["anniversaryDate", "anniversary", "anniversaryDt"]),
  endDate: pick(row, ["endDate", "toDate"]),
  basis: normalizeMetric(pick(row, ["basis"])),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).filter((row) => row.acftRegn || row.pn || row.sn || row.driver || row.schMxEvent);

const normalizeAircraftOnwing = (rows = []) => rows.map((row) => ({
  ...row,
  date: pick(row, ["date"]),
  acftRegn: normalize(pick(row, ["acftRegn", "aircraftRegn", "acftReg", "acft", "regn", "registration"])),
  msn: normalize(pick(row, ["msn", "sn"])),
  pos1Esn: normalize(pick(row, ["pos1Esn", "eng1Esn", "engine1Esn"])),
  pos2Esn: normalize(pick(row, ["pos2Esn", "eng2Esn", "engine2Esn"])),
  eng1Esn: normalize(pick(row, ["eng1Esn", "pos1Esn", "engine1Esn"])),
  eng2Esn: normalize(pick(row, ["eng2Esn", "pos2Esn", "engine2Esn"])),
  apun: normalize(pick(row, ["apun"])),
})).filter((row) => row.date || row.acftRegn || row.msn || row.pos1Esn || row.pos2Esn || row.apun);

const normalizeMaintenanceReserveSchedule = (rows = []) => rows.map((row) => ({
  ...row,
  date: pick(row, ["date", "scheduleDate"]),
  fromDate: pick(row, ["fromDate", "asOnDate"]),
  toDate: pick(row, ["toDate", "endDate"]),
  msn: normalize(pick(row, ["msn", "sn", "esn", "apun"])),
  mrAccId: normalize(pick(row, ["mrAccId", "mrAccountId", "MR Acc ID"])),
  schMxEventAccount: normalize(pick(row, ["schMxEventAccount", "schMxEvent", "event"])),
  schMxEvent: normalize(pick(row, ["schMxEvent", "schMxEventAccount", "event"])),
  acftReg: normalize(pick(row, ["acftReg", "acftRegn", "aircraftRegn"])),
  acftRegn: normalize(pick(row, ["acftRegn", "aircraftRegn", "acftReg"])),
  pn: normalize(pick(row, ["pn"])),
  sn: normalize(pick(row, ["sn", "msn", "esn", "apun"])),
  rate: toNumber(pick(row, ["rate", "applicableRate"])),
  contribution: toNumber(pick(row, ["contribution", "monthlyContribution", "mrMonthly", "setRate"])),
  driverValue: toNumber(pick(row, ["driverValue", "driverVal"])),
  monthNumber: toNumber(pick(row, ["monthNumber", "monthNo", "month", "driverValue", "driverVal"])),
  openingBalance: toNumber(pick(row, ["openingBalance", "openingBal"])),
  openingBal: toNumber(pick(row, ["openingBal", "openingBalance"])),
  drawdown: toNumber(pick(row, ["drawdown", "mrDrawdown"])),
  mrDrawdown: toNumber(pick(row, ["mrDrawdown", "drawdown"])),
  closingBalance: toNumber(pick(row, ["closingBalance", "closingBal", "balance"])),
  closingBal: toNumber(pick(row, ["closingBal", "closingBalance", "balance"])),
  balance: toNumber(pick(row, ["balance", "closingBalance", "closingBal"])),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  driver: normalizeReserveDriver(pick(row, ["driver"])),
  source: normalize(pick(row, ["source"])),
  sourceEventId: pick(row, ["sourceEventId", "eventId", "maintenanceEventId"]),
  transactionType: pick(row, ["transactionType", "type"]),
  notes: pick(row, ["notes"]),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).map((row) => ({
  ...row,
  acftReg: row.acftReg || row.acftRegn,
  acftRegn: row.acftRegn || row.acftReg,
  msn: row.msn || row.sn,
  sn: row.sn || row.msn,
  openingBalance: row.openingBalance || row.openingBal,
  openingBal: row.openingBal || row.openingBalance,
  closingBalance: row.closingBalance || row.closingBal || row.balance,
  closingBal: row.closingBal || row.closingBalance || row.balance,
  balance: row.balance || row.closingBalance || row.closingBal,
})).filter((row) => row.date || row.fromDate || row.toDate || row.msn || row.mrAccId || row.acftReg || row.rate || row.contribution || row.drawdown || row.balance);

const toDayKey = (value) => {
  const date = parseDate(value);
  if (!date) return "";
  return `${date.getUTCFullYear()}-${String(date.getUTCMonth() + 1).padStart(2, "0")}-${String(date.getUTCDate()).padStart(2, "0")}`;
};

const toMonthStartKey = (value) => {
  const date = parseDate(value);
  if (!date) return "";
  return `${date.getUTCFullYear()}-${String(date.getUTCMonth() + 1).padStart(2, "0")}-01`;
};

const getScheduleIdentity = (row = {}) => [
  normalize(row.mrAccId),
  normalize(row.sn || row.msn),
  toDayKey(row.date),
  normalize(row.transactionType || row.source),
  normalize(row.transactionType) === "MONTHLY CONTRIBUTION" ? "" : normalize(row.sourceEventId || row.eventId || row._id),
].join("|");

const parseAnniversaryParts = (setting = {}) => {
  const raw = String(setting.anniversaryDate || setting.anniversary || "").trim();
  const date = parseDate(raw || setting.asOnDate);
  if (date) return { month: date.getUTCMonth(), day: date.getUTCDate() };

  const monthMap = {
    JAN: 0, FEB: 1, MAR: 2, APR: 3, MAY: 4, JUN: 5,
    JUL: 6, AUG: 7, SEP: 8, OCT: 9, NOV: 10, DEC: 11,
  };
  const dayMonth = raw.match(/^(\d{1,2})[-\s/]?([A-Z]{3,})$/i);
  if (dayMonth) {
    const month = monthMap[dayMonth[2].slice(0, 3).toUpperCase()];
    if (month !== undefined) return { month, day: Number(dayMonth[1]) };
  }
  const monthDay = raw.match(/^([A-Z]{3,})[-\s/](\d{1,2})$/i);
  if (monthDay) {
    const month = monthMap[monthDay[1].slice(0, 3).toUpperCase()];
    if (month !== undefined) return { month, day: Number(monthDay[2]) };
  }
  return null;
};

const getEscalatedReserveRate = (setting = {}, scheduleDateValue) => {
  const baseRate = toNumber(setting.setRate || setting.rate);
  const escalation = toNumber(setting.annualEscalation || setting.annualEscl);
  const scheduleDate = parseDate(scheduleDateValue);
  const anniversary = parseAnniversaryParts(setting);
  if (!baseRate || !escalation || !scheduleDate || !anniversary) return round2(baseRate);

  let anniversaries = 0;
  const startDate = parseDate(setting.asOnDate);
  const startYear = startDate?.getUTCFullYear() || scheduleDate.getUTCFullYear();
  for (let year = startYear; year <= scheduleDate.getUTCFullYear(); year += 1) {
    const anniversaryDate = new Date(Date.UTC(year, anniversary.month, anniversary.day));
    if (startDate && anniversaryDate <= startDate) continue;
    if (scheduleDate >= anniversaryDate) anniversaries += 1;
  }
  return round2(baseRate * ((1 + escalation / 100) ** anniversaries));
};

const getEscalationFactor = (setting, date) => getEscalatedReserveRate({ ...setting, setRate: 1000000, rate: 1000000 }, date) / 1000000;

const generateMonthlyDates = (asOnDateValue, endDateValue) => {
  const asOnDate = parseDate(asOnDateValue);
  const endDate = parseDate(endDateValue);
  if (!asOnDate || !endDate || endDate < asOnDate) return [];
  const dates = [];
  const finalPostingDate = endDate.getUTCDate() === 1
    ? new Date(Date.UTC(endDate.getUTCFullYear(), endDate.getUTCMonth(), 1))
    : new Date(Date.UTC(endDate.getUTCFullYear(), endDate.getUTCMonth() + 1, 1));
  for (
    let cursor = new Date(Date.UTC(asOnDate.getUTCFullYear(), asOnDate.getUTCMonth() + 1, 1));
    cursor <= finalPostingDate;
    cursor = new Date(Date.UTC(cursor.getUTCFullYear(), cursor.getUTCMonth() + 1, 1))
  ) {
    dates.push(new Date(cursor));
  }
  return dates;
};

const getPreviousUtilisationPeriod = (scheduleDateValue, asOnDateValue, endDateValue) => {
  const scheduleDate = parseDate(scheduleDateValue);
  const asOnDate = parseDate(toDayKey(asOnDateValue));
  if (!scheduleDate || !asOnDate) return { from: null, to: null };
  const previousMonthStart = new Date(Date.UTC(scheduleDate.getUTCFullYear(), scheduleDate.getUTCMonth() - 1, 1));
  const previousMonthEnd = new Date(Date.UTC(scheduleDate.getUTCFullYear(), scheduleDate.getUTCMonth(), 0));
  const endDate = parseDate(toDayKey(endDateValue));
  return {
    from: asOnDate > previousMonthStart ? asOnDate : previousMonthStart,
    to: endDate && endDate < previousMonthEnd ? endDate : previousMonthEnd,
  };
};

const isGeneratedScheduleRow = (row = {}) => {
  const source = normalize(row.source);
  return !source || source === "GENERATED";
};

const getScheduleTransactionOrder = (row = {}) => {
  const transactionType = normalize(row.transactionType);
  if (transactionType === "OPENING BALANCE") return 1;
  if (transactionType === "MONTHLY CONTRIBUTION") return 2;
  if (transactionType === "DRAWDOWN") return 3;
  if (toNumber(row.drawdown || row.mrDrawdown) > 0 && !toNumber(row.contribution)) return 3;
  return 2;
};

const sortMaintenanceReserveLedgerRows = (rows = []) => rows.sort((a, b) => (
  String(a.mrAccId || "").localeCompare(String(b.mrAccId || "")) ||
  String(a.sn || a.msn || "").localeCompare(String(b.sn || b.msn || "")) ||
  String(a.date || "").localeCompare(String(b.date || "")) ||
  getScheduleTransactionOrder(a) - getScheduleTransactionOrder(b)
));

const normalizeMaintenanceReserveEvents = (rows = []) => (Array.isArray(rows) ? rows : []).map((row) => ({
  ...row,
  id: pick(row, ["id", "_id", "maintenanceEventId"]),
  mrAccId: pick(row, ["mrAccId"]),
  drawdownDate: pick(row, ["drawdownDate", "mrDrawdownDate"]),
  mrDrawdown: toNumber(pick(row, ["mrDrawdown", "drawdown"])),
  pn: normalize(pick(row, ["pn"])),
  sn: normalize(pick(row, ["snBn", "sn", "bn", "msnEsnApun"])),
})).filter((row) => row.mrAccId && row.drawdownDate && toNumber(row.mrDrawdown) !== 0);

const getOpeningBalanceAsOfDate = (scheduleRows = [], mrAccId = "", drawdownDateValue = "") => {
  const drawdownDate = parseDate(drawdownDateValue);
  if (!drawdownDate) return "";
  const targetTime = drawdownDate.getTime();
  const rows = (Array.isArray(scheduleRows) ? scheduleRows : [])
    .filter((row) => {
      const rowDate = parseDate(row.date);
      if (!rowDate || rowDate.getTime() > targetTime) return false;
      if (mrAccId && normalize(row.mrAccId) !== normalize(mrAccId)) return false;
      return true;
    })
    .sort((a, b) => (
      (parseDate(b.date)?.getTime() || 0) - (parseDate(a.date)?.getTime() || 0) ||
      getScheduleTransactionOrder(b) - getScheduleTransactionOrder(a)
    ));
  return rows.length ? toNumber(rows[0].balance || rows[0].closingBalance || rows[0].closingBal) : "";
};

const calculateRunningMaintenanceReserveBalance = (rows = []) => {
  const balances = new Map();
  sortMaintenanceReserveLedgerRows(rows).forEach((row) => {
    const key = [normalize(row.mrAccId), normalize(row.sn || row.msn)].join("|");
    if (normalize(row.transactionType) === "OPENING BALANCE") {
      const balance = toNumber(row.balance || row.closingBalance || row.closingBal || row.openingBalance || row.openingBal);
      Object.assign(row, {
        contribution: null,
        drawdown: null,
        mrDrawdown: null,
        openingBalance: balance,
        openingBal: balance,
        closingBalance: balance,
        closingBal: balance,
        balance,
      });
      balances.set(key, balance);
      return;
    }

    const openingBalance = balances.has(key) ? balances.get(key) : toNumber(row.openingBalance || row.openingBal);
    const contribution = toNumber(row.contribution);
    const drawdown = toNumber(row.drawdown || row.mrDrawdown);
    const balance = round2(openingBalance + contribution - drawdown);
    Object.assign(row, {
      openingBalance,
      openingBal: openingBalance,
      drawdown,
      mrDrawdown: drawdown,
      closingBalance: balance,
      closingBal: balance,
      balance,
    });
    balances.set(key, balance);
  });
  return rows;
};

const buildMaintenanceReserveDrawdownRows = (setting = {}, maintenanceEvents = []) => (
  normalizeMaintenanceReserveEvents(maintenanceEvents)
    .filter((event) => normalize(event.mrAccId) === normalize(setting.mrAccId))
    .map((event, index) => ({
      date: toDayKey(event.drawdownDate),
      mrAccId: setting.mrAccId,
      schMxEvent: setting.schMxEvent || "",
      schMxEventAccount: setting.schMxEvent || "",
      acftRegn: setting.acftRegn || "",
      acftReg: setting.acftRegn || "",
      pn: event.pn || setting.pn || "",
      sn: setting.sn || event.sn || "",
      msn: setting.sn || event.sn || "",
      driver: "",
      rate: null,
      driverValue: null,
      monthNumber: null,
      contribution: null,
      drawdown: toNumber(event.mrDrawdown),
      mrDrawdown: toNumber(event.mrDrawdown),
      ccy: setting.ccy || "",
      source: "generated",
      sourceEventId: String(event.id || `${event.mrAccId}-${event.drawdownDate}-${index}`),
      transactionType: "Drawdown",
      notes: "",
    }))
);

const generateMaintenanceReserveSchedule = (leasedReserveRows = [], existingScheduleRows = [], maintenanceEvents = []) => {
  const settings = normalizeLeasedReserve(leasedReserveRows);
  const existing = normalizeMaintenanceReserveSchedule(existingScheduleRows);
  const rows = [];

  const manualRows = existing.filter((row) => !isGeneratedScheduleRow(row) || row.invoiceLocked);
  manualRows.forEach((row) => rows.push(row));

  settings.forEach((setting) => {
    const startDate = parseDate(setting.asOnDate);
    const endDate = parseDate(setting.endDate || setting.asOnDate);
    if (!startDate || !endDate || !setting.mrAccId) return;

    const openingBalance = toNumber(setting.setBalance);
    rows.push({
      date: toDayKey(startDate),
      mrAccId: setting.mrAccId,
      schMxEvent: setting.schMxEvent || "",
      schMxEventAccount: setting.schMxEvent || "",
      acftRegn: setting.acftRegn || "",
      acftReg: setting.acftRegn || "",
      pn: setting.pn || "",
      sn: setting.sn || "",
      msn: setting.sn || "",
      driver: setting.driver || "",
      rate: round2(setting.setRate),
      driverValue: null,
      monthNumber: null,
      contribution: null,
      openingBalance,
      openingBal: openingBalance,
      drawdown: null,
      mrDrawdown: null,
      closingBalance: openingBalance,
      closingBal: openingBalance,
      balance: openingBalance,
      ccy: setting.ccy || "",
      source: "generated",
      transactionType: "Opening Balance",
      notes: "",
    });

    generateMonthlyDates(setting.asOnDate, setting.endDate || setting.asOnDate).forEach((monthDate) => {
      const date = toDayKey(monthDate);
      rows.push({
        date,
        mrAccId: setting.mrAccId,
        schMxEvent: setting.schMxEvent || "",
        schMxEventAccount: setting.schMxEvent || "",
        acftRegn: setting.acftRegn || "",
        acftReg: setting.acftRegn || "",
        pn: setting.pn || "",
        sn: setting.sn || "",
        msn: setting.sn || "",
        driver: setting.driver || "",
        rate: getEscalatedReserveRate(setting, date),
        driverValue: normalizeMetric(setting.driver) === "MONTH" ? 1 : 0,
        monthNumber: normalizeMetric(setting.driver) === "MONTH" ? 1 : 0,
        contribution: 0,
        drawdown: 0,
        mrDrawdown: 0,
        ccy: setting.ccy || "",
        source: "generated",
        transactionType: "Monthly Contribution",
        notes: "",
      });
    });

    buildMaintenanceReserveDrawdownRows(setting, maintenanceEvents).forEach((row) => rows.push(row));
  });

  const deduped = new Map();
  const existingByIdentity = new Map(existing.map(row => [getScheduleIdentity(row), row]));
  rows.forEach((row) => {
    const key = getScheduleIdentity(row);
    if (!key.replace(/\|/g, "")) return;
    const previous = existingByIdentity.get(key);
    if (previous?.invoiceLocked) {
      Object.assign(row, {
        ...previous, generatedRate: previous.generatedRate ?? row.rate, generatedDriverValue: previous.generatedDriverValue ?? row.driverValue,
        generatedContribution: previous.generatedContribution ?? row.contribution,
      });
    } else if (previous?.smDetail && normalize(row.transactionType) === "MONTHLY CONTRIBUTION") {
      Object.assign(row, { rate: previous.rate, smDetail: previous.smDetail });
    }
    deduped.set(key, row);
  });

  return calculateRunningMaintenanceReserveBalance(Array.from(deduped.values()));
};

const normalizeSchMxEvents = (rows = []) => rows.map((row) => ({
  ...row,
  date: pick(row, ["date"]),
  event: normalize(pick(row, ["event", "schMxEvent", "schEvent", "label"])),
  msnEsnApun: normalize(pick(row, ["msnEsnApun", "msn", "msnEsn", "acftRegn"])),
  pn: normalize(pick(row, ["pn"])),
  snBn: normalize(pick(row, ["snBn", "sn", "bn"])),
  hours: toNumber(pick(row, ["hours"])),
  cycles: toNumber(pick(row, ["cycles"])),
  days: toNumber(pick(row, ["days"])),
  cost: toNumber(pick(row, ["cost", "eventTotalCost"])),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  mrAccId: pick(row, ["mrAccId"]),
  drawdownDate: pick(row, ["drawdownDate", "mrDrawdownDate"]),
  mrDrawdown: toNumber(pick(row, ["mrDrawdown"])),
  mrDrawdownCcy: normalize(pick(row, ["mrDrawdownCcy"])),
  openingBal: toNumber(pick(row, ["openingBal", "openBal"])),
  remaining: toNumber(pick(row, ["remaining"])),
  capitalisation: normalize(pick(row, ["capitalisation", "capitalization", "cap"])),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).filter((row) => row.date || row.event || row.msnEsnApun);

const isBlankValue = (value) => value === "" || value === null || value === undefined;

const buildUtilisationLookupKeys = (row = {}) => {
  const day = toDayKey(pick(row, ["date"]));
  const msn = normalize(pick(row, ["msnEsnApun", "msnEsn", "msn", "acftRegn"]));
  const pn = normalize(pick(row, ["pn"]));
  const sn = normalize(pick(row, ["snBn", "sn", "bn"]));
  return [
    [day, msn, pn, sn].join("|"),
    [day, msn, "", sn].join("|"),
    [day, msn, "", ""].join("|"),
  ];
};

const buildReserveLookupKeys = (row = {}) => {
  const day = toDayKey(pick(row, ["date", "drawdownDate", "mrDrawdownDate"]));
  const mrAccId = normalize(pick(row, ["mrAccId"]));
  const asset = normalize(pick(row, ["msn", "msnEsnApun", "acftReg", "acftRegn"]));
  return [
    [day, mrAccId, asset].join("|"),
    [day, mrAccId, ""].join("|"),
  ];
};

const buildUtilisationLookupKey = (row = {}) => [
  toDayKey(pick(row, ["date"])),
  normalize(pick(row, ["msnEsnApun", "msnEsn", "msn", "acftRegn"])),
  normalize(pick(row, ["pn"])),
  normalize(pick(row, ["snBn", "sn", "bn"])),
].join("|");

const hydrateSchMxEvents = (rows = [], {
  utilisationRows = [],
  maintenanceReserveRows = [],
} = {}) => {
  const utilisationLookup = new Map();
  utilisationRows.forEach((row) => {
    buildUtilisationLookupKeys(row).forEach((key) => {
      if (key && !utilisationLookup.has(key)) {
        utilisationLookup.set(key, row);
      }
    });
  });

  const reserveLookup = new Map();
  maintenanceReserveRows.forEach((row) => {
    buildReserveLookupKeys(row).forEach((key) => {
      if (key && !reserveLookup.has(key)) {
        reserveLookup.set(key, row);
      }
    });
  });

  return rows.map((row) => {
    const next = { ...row };
    const hydratedFields = new Set(Array.isArray(next._hydratedFields) ? next._hydratedFields : []);
    const utilKey = buildUtilisationLookupKey(next);
    const utilisation = utilisationLookup.get(utilKey);

    if (utilisation) {
      if (isBlankValue(next.hours) && !isBlankValue(utilisation.tsn)) {
        next.hours = toNumber(utilisation.tsn);
        hydratedFields.add("hours");
      }
      if (isBlankValue(next.cycles) && !isBlankValue(utilisation.csn)) {
        next.cycles = toNumber(utilisation.csn);
        hydratedFields.add("cycles");
      }
      if (isBlankValue(next.days) && !isBlankValue(utilisation.dsn)) {
        next.days = toNumber(utilisation.dsn);
        hydratedFields.add("days");
      }
    }

    const drawdownDateKey = toDayKey(next.drawdownDate);
    if (!drawdownDateKey) {
      next.openingBal = 0;
      hydratedFields.add("openingBal");
    } else if (!isBlankValue(next.mrAccId)) {
      const asOfBalance = getOpeningBalanceAsOfDate(maintenanceReserveRows, next.mrAccId, next.drawdownDate);
      if (!isBlankValue(asOfBalance)) {
        next.openingBal = toNumber(asOfBalance);
        hydratedFields.add("openingBal");
      } else {
        const reserveKeys = buildReserveLookupKeys({
          date: next.drawdownDate,
          mrAccId: next.mrAccId,
          msn: next.msnEsnApun,
          acftReg: next.acftRegn,
        });
        const reserve = reserveKeys.map((key) => reserveLookup.get(key)).find(Boolean);
        if (reserve) {
          const reserveBalance = normalize(reserve.transactionType) === "DRAWDOWN"
            ? reserve.openingBalance ?? reserve.openingBal
            : reserve.closingBal ?? reserve.closingBalance ?? reserve.balance;
          next.openingBal = toNumber(reserveBalance);
          hydratedFields.add("openingBal");
        } else {
          next.openingBal = 0;
          hydratedFields.add("openingBal");
        }
      }
    }

    if (isBlankValue(next.remaining) && !isBlankValue(next.mrDrawdown)) {
      next.remaining = round2(toNumber(next.cost) - toNumber(next.mrDrawdown));
      hydratedFields.add("remaining");
    }

    next._hydratedFields = Array.from(hydratedFields);
    return next;
  });
};

const normalizeTransitMx = (rows = []) => rows.map((row) => ({
  ...row,
  depStn: normalize(pick(row, ["depStn", "stn", "station"])),
  variant: normalize(pick(row, ["variant", "var"])),
  acftRegn: normalize(pick(row, ["acftRegn", "acftReg", "acft"])),
  pn: normalize(pick(row, ["pn"])),
  sn: normalize(pick(row, ["sn", "msn"])),
  fromDate: pick(row, ["fromDate"]),
  toDate: pick(row, ["toDate"]),
  costPerDeparture: toNumber(pick(row, ["costPerDeparture", "costDep", "cost", "rate"])),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).filter((row) => row.depStn || row.variant || row.acftRegn || row.pn || row.sn);

const normalizeOtherMx = (rows = []) => rows.map((row) => ({
  ...row,
  depStn: normalize(pick(row, ["depStn", "stn", "station"])),
  variant: normalize(pick(row, ["variant", "var"])),
  acftRegn: normalize(pick(row, ["acftRegn", "acftReg", "acft"])),
  pn: normalize(pick(row, ["pn"])),
  sn: normalize(pick(row, ["sn", "msn"])),
  fromDate: pick(row, ["fromDate"]),
  toDate: pick(row, ["toDate"]),
  per: normalizeMetric(pick(row, ["per", "basis", "driver"])),
  cost: toNumber(pick(row, ["cost", "rate", "value"])),
  costPerBh: toNumber(pick(row, ["costPerBh", "costBh"])),
  costPerFh: toNumber(pick(row, ["costPerFh", "costFh"])),
  costPerDeparture: toNumber(pick(row, ["costPerDeparture", "costDep"])),
  costPerMonth: toNumber(pick(row, ["costPerMonth", "costMonth"])),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).map((row) => ({
  ...row,
  costPerBh: row.costPerBh || (row.per === "BH" ? row.cost : 0),
  costPerFh: row.costPerFh || (row.per === "FH" ? row.cost : 0),
  costPerDeparture: row.costPerDeparture || (["", "DEPARTURES"].includes(row.per) ? row.cost : 0),
  costPerMonth: row.costPerMonth || (row.per === "MONTH" ? row.cost : 0),
})).filter((row) => row.depStn || row.variant || row.acftRegn || row.pn || row.sn || row.cost);

const normalizeStationCost = (rows = [], stationKey) => {
  const normalized = [];
  rows.forEach((row) => {
    const base = {
      [stationKey]: normalize(pick(row, [stationKey, "stn", "station", "arrStn"])),
      mtow: pick(row, ["mtow"]) === "" ? "" : toNumber(pick(row, ["mtow"])),
      variant: normalize(pick(row, ["variant", "var"])),
      fromDate: pick(row, ["fromDate"]),
      toDate: pick(row, ["toDate"]),
      ccy: normalize(pick(row, ["ccy", "currency"])),
      costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
    };

    const monthRecords = buildLegacyMonthRecords(row, ["cost", "value"]);
    if (monthRecords.length > 0) {
      monthRecords.forEach((record) => {
        normalized.push({
          ...base,
          month: record.month,
          cost: round2(record.amount),
        });
      });
    } else {
      normalized.push({
        ...base,
        month: normalizeMonthKey(pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"])),
        cost: round2(pick(row, ["cost", "value", "m1", "m2", "v1", "v2"])),
      });
    }
  });
  return normalized.filter((row) => row[stationKey] || row.cost);
};

const normalizeOtherDoc = (rows = []) => rows.map((row) => ({
  label: pick(row, ["label", "lbl"]),
  sector: normalize(pick(row, ["sector", "sec"])),
  depStn: normalize(pick(row, ["depStn", "dep"])),
  arrStn: normalize(pick(row, ["arrStn", "arr"])),
  variantOrAcftRegn: normalize(pick(row, ["variantOrAcftRegn", "variantAcftRegn", "variant", "acftRegn", "acftReg"])),
  per: normalizeMetric(pick(row, ["per"])),
  cost: toNumber(pick(row, ["cost"])),
  fromDate: pick(row, ["fromDate", "fdate"]),
  toDate: pick(row, ["toDate", "tdate"]),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).filter((row) => row.label || row.sector || row.depStn || row.arrStn || row.variantOrAcftRegn);

const matchesOtherDocAircraft = (row, { variant, acftRegn }) => {
  const combined = normalize(pick(row, ["variantOrAcftRegn", "variantAcftRegn"]));
  if (combined) {
    return combined === variant || combined === acftRegn;
  }

  const rowVariant = normalize(row?.variant);
  const rowAcftRegn = normalize(row?.acftRegn);
  if (rowVariant && rowAcftRegn) {
    return rowVariant === variant && rowAcftRegn === acftRegn;
  }
  if (rowVariant) return rowVariant === variant;
  if (rowAcftRegn) return rowAcftRegn === acftRegn;
  return true;
};

const normalizeNavigationCost = (rows = [], stationKey, tiers = DEFAULT_NAV_MTOW_TIERS) => rows.map((row) => {
  const tierRates = {};
  const navTiers = normalizeNavMtowTiers(tiers);
  navTiers.forEach((tier) => {
    let value = pick(row, [
      String(tier),
      `mtow${tier}`,
      `mtow_${tier}`,
      `tier${tier}`,
    ]);
    if ((value === "" || value === undefined || value === null) && row?.tierRates?.[tier] !== undefined && row?.tierRates?.[tier] !== null && row?.tierRates?.[tier] !== "") {
      value = row.tierRates[tier];
    }
    if (value !== "") tierRates[tier] = round2(value);
  });

  return {
    [stationKey]: normalize(pick(row, [stationKey, "stn", "station", "arrStn", "sector"])),
    cost: round2(pick(row, ["cost", "value"])),
    variant: normalize(pick(row, ["variant", "var"])),
    month: normalizeMonthKey(pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"])),
    fromDate: pick(row, ["fromDate"]),
    toDate: pick(row, ["toDate"]),
    ccy: normalize(pick(row, ["ccy", "currency"])),
    costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
    ...Object.fromEntries(
      navTiers.map((tier) => [String(tier), tierRates[tier] !== undefined ? tierRates[tier] : ""])
    ),
    tierRates,
  };
}).filter((row) => row[stationKey] || row.ccy || row.cost || Object.keys(row.tierRates || {}).length > 0);

const serializeNavigationCostRows = (rows = [], stationKey, tiers = DEFAULT_NAV_MTOW_TIERS) => normalizeNavigationCost(rows, stationKey, tiers).map((row) => {
  const serialized = {
    [stationKey]: row[stationKey] || "",
    ccy: row.ccy || "",
  };

  normalizeNavMtowTiers(tiers).forEach((tier) => {
    if (row[String(tier)] !== undefined && row[String(tier)] !== "") {
      serialized[String(tier)] = row[String(tier)];
    }
  });

  return serialized;
}).filter((row) => row[stationKey] || row.ccy || normalizeNavMtowTiers(tiers).some((tier) => row[String(tier)] !== undefined && row[String(tier)] !== ""));

const normalizeAirportMtowCost = (rows = [], stationKey, tiers = DEFAULT_NAV_MTOW_TIERS) => rows.map((row) => {
  const tierRates = {};
  const airportTiers = normalizeNavMtowTiers(tiers);

  airportTiers.forEach((tier) => {
    let value = pick(row, [
      String(tier),
      `mtow${tier}`,
      `mtow_${tier}`,
      `tier${tier}`,
    ]);
    if ((value === "" || value === undefined || value === null) && row?.tierRates?.[tier] !== undefined && row?.tierRates?.[tier] !== null && row?.tierRates?.[tier] !== "") {
      value = row.tierRates[tier];
    }
    if (value !== "") tierRates[tier] = round2(value);
  });

  return {
    [stationKey]: normalize(pick(row, [stationKey, "stn", "station", "arrStn"])),
    mtow: pick(row, ["mtow"]) === "" ? "" : toNumber(pick(row, ["mtow"])),
    variant: normalize(pick(row, ["variant", "var"])),
    month: normalizeMonthKey(pick(row, ["month", "mmmYy", "mmmYY", "period", "mth", "mmYY"])),
    fromDate: pick(row, ["fromDate"]),
    toDate: pick(row, ["toDate"]),
    cost: round2(pick(row, ["cost", "value"])),
    ccy: normalize(pick(row, ["ccy", "currency"])),
    costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
    ...Object.fromEntries(
      airportTiers.map((tier) => [String(tier), tierRates[tier] !== undefined ? tierRates[tier] : ""])
    ),
    tierRates,
  };
}).filter((row) => row[stationKey] || row.ccy || row.mtow || row.cost || Object.keys(row.tierRates || {}).length > 0);

const serializeAirportMtowCostRows = (rows = [], stationKey, tiers = DEFAULT_NAV_MTOW_TIERS) => normalizeAirportMtowCost(rows, stationKey, tiers).map((row) => {
  const serialized = {
    [stationKey]: row[stationKey] || "",
    ccy: row.ccy || "",
  };

  normalizeNavMtowTiers(tiers).forEach((tier) => {
    if (row[String(tier)] !== undefined && row[String(tier)] !== "") {
      serialized[String(tier)] = row[String(tier)];
    }
  });

  return serialized;
}).filter((row) => row[stationKey] || row.ccy || normalizeNavMtowTiers(tiers).some((tier) => row[String(tier)] !== undefined && row[String(tier)] !== ""));

const normalizeFleetRows = (rows = []) => rows.map((row) => ({
  ...row,
  regn: normalize(pick(row, ["acftRegn", "regn", "registration"])),
  sn: normalize(pick(row, ["sn", "msn"])),
  mtow: toNumber(pick(row, ["mtow"])),
  entry: pick(row, ["entryDate", "entry", "inductionDate"]),
  exit: pick(row, ["exitDate", "exit"]),
  variant: normalize(pick(row, ["variant", "type"])),
  type: normalize(pick(row, ["type"])),
  category: normalize(pick(row, ["category"])),
})).filter((row) => row.regn || row.sn || row.mtow);

const normalizeRotableChanges = (rows = []) => rows.map((row) => ({
  ...row,
  label: pick(row, ["label", "lbl"]),
  date: pick(row, ["date"]),
  month: normalizeMonthKey(pick(row, ["month"])),
  pn: normalize(pick(row, ["pn"])),
  msn: normalize(pick(row, ["msn"])),
  acftRegn: normalize(pick(row, ["acftRegn", "acft"])),
  position: pick(row, ["position"]),
  removedSN: pick(row, ["removedSN"]),
  installedSN: pick(row, ["installedSN"]),
  cost: toNumber(pick(row, ["cost"])),
  ccy: normalize(pick(row, ["ccy", "currency"])),
  costRCCY: toNumber(pick(row, ["costRCCY", "reportingAmount"])),
})).filter((row) => row.acftRegn || row.date || row.month);

const normalizeAllocationTable = (rows = []) => rows.map((row) => ({
  costCode: inferAllocationCostCode(row),
  basis: normalizeMetric(pick(row, ["basis", "basisOfAllocation"])),
  scope: normalize(pick(row, ["scope"])),
})).filter((row) => row.costCode || row.basis);

const normalizeCostConfig = (config = {}) => {
  const navMtowTiers = normalizeNavMtowTiers(config.navMtowTiers);
  const leasedReserve = normalizeLeasedReserve(config.leasedReserve || []);
  const maintenanceReserveSchedule = leasedReserve.length > 0
    ? generateMaintenanceReserveSchedule(leasedReserve, config.maintenanceReserveSchedule || [])
    : normalizeMaintenanceReserveSchedule(config.maintenanceReserveSchedule || []);
  return {
    __normalized: true,
    ctdByEsn: config.ctdByEsn || {},
    severityMatrices: config.severityMatrices || {},
    reserveOwnership: config.reserveOwnership,
    cycleAssignments: config.cycleAssignments || [],
    reportingCurrency: normalize(pick(config, ["reportingCurrency"])) || "INR",
    fxRates: Array.isArray(config.fxRates) ? config.fxRates : [],
    allocationTable: normalizeAllocationTable(config.allocationTable || config.costAllocation || []),
    fuelConsum: normalizeFuelConsum(config.fuelConsum || []),
    fuelConsumIndex: normalizeFuelConsumIndex(config.fuelConsumIndex || []),
    apuUsage: normalizeApuUsage(config.apuUsage || []),
    plfEffect: normalizePlfEffect(config.plfEffect || []),
    ccyFuel: normalizeFuelPrice(config.ccyFuel || []),
    leasedReserve,
    schMxEvents: normalizeSchMxEvents(config.schMxEvents || []),
    transitMx: normalizeTransitMx(config.transitMx || []),
    otherMx: normalizeOtherMx(config.otherMx || []),
    otherDoc: normalizeOtherDoc(config.otherDoc || []),
    rotableChanges: normalizeRotableChanges(config.rotableChanges || []),
    navMtowTiers,
    navEnr: normalizeNavigationCost(config.navEnr || [], "sector", navMtowTiers),
    navTerm: normalizeNavigationCost(config.navTerm || [], "arrStn", navMtowTiers),
    airportLanding: normalizeAirportMtowCost(config.airportLanding || [], "arrStn", navMtowTiers),
    airportAvsec: normalizeStationCost(config.airportAvsec || [], "arrStn"),
    airportDom: normalizeStationCost(config.airportDom || [], "arrStn"),
    airportIntl: normalizeStationCost(config.airportIntl || [], "arrStn"),
    airportOther: normalizeAirportMtowCost(config.airportOther || [], "arrStn", navMtowTiers),
    aircraftOnwing: normalizeAircraftOnwing(config.aircraftOnwing || []),
    maintenanceReserveSchedule,
    fleet: normalizeFleetRows(config.fleet || []),
  };
};

const getBasisValue = (flight, basis) => {
  switch (normalizeMetric(basis)) {
    case "BH":
      return toNumber(flight.bh);
    case "FH":
      return toNumber(flight.fh);
    case "FT":
      return getFlightEffectiveFt(flight);
    case "MONTH":
      return 1;
    case "DEPARTURES":
    default:
      return 1;
  }
};

const getDefaultAllocationBasis = (costCode) => {
  switch (costCode) {
    case "APUFUELCOST":
      return "DEPARTURES";
    case "MRMONTHLY":
      return "BH";
    case "QUALIFYINGSCHMXEVENTS":
      return "BH";
    case "OTHERMXEXPENSES":
      return "FH";
    case "ROTABLECHANGES":
      return "DEPARTURES";
    case "OTHERDOC":
      return "DEPARTURES";
    default:
      return "DEPARTURES";
  }
};

const getAllocationBasis = (config, costCode) => {
  const match = (config.allocationTable || []).find((row) => row.costCode === normalizeCostCodeId(costCode));
  return match?.basis || getDefaultAllocationBasis(normalize(costCode));
};

const getPricePerKg = (row) => {
  const rate = toNumber(row?.intoPlaneRate);
  const kgPerLtr = toNumber(row?.kgPerLtr);
  if (rate <= 0) return 0;
  if (kgPerLtr > 0) return rate / (kgPerLtr * 1000);
  return rate;
};

const calculateFuelCost = (fuelConsumptionKg, fuelPriceRow) => {
  const consumption = toNumber(fuelConsumptionKg);
  const kgPerLtr = toNumber(fuelPriceRow?.kgPerLtr);
  const intoPlanePerKLtr = toNumber(fuelPriceRow?.intoPlaneRate);

  if (consumption <= 0 || kgPerLtr <= 0 || intoPlanePerKLtr <= 0) return 0;

  return round2((consumption / kgPerLtr) * (intoPlanePerKLtr / 1000));
};

const normalizeFxRates = (rates = []) => (Array.isArray(rates) ? rates : []).map((row) => {
  const from = normalize(pick(row, ["from", "ccy", "currency", "source"]));
  const to = normalize(pick(row, ["to", "rccy", "reportingCurrency", "target"]));
  const pair = normalize(pick(row, ["pair"]));
  const rawDateKey = pick(row, ["dateKey", "date", "effectiveDate", "period"]);
  const exactDate = toDayKey(rawDateKey);
  return {
    pair: pair || (from && to ? `${from}/${to}` : ""),
    dateKey: normalizeMonthKey(pick(row, ["month", "period"]) || rawDateKey),
    exactDate,
    rate: toNumber(pick(row, ["rate", "fxRate", "value"])),
  };
}).filter((row) => row.pair && row.rate > 0);

const findFxRate = (fxRates, currency, reportingCurrency, date) => {
  const pair = `${normalize(currency)}/${normalize(reportingCurrency)}`;
  const carriedRate = getCarriedForwardFxRate(fxRates, pair, normalizeFxDateKey(date));
  if (carriedRate > 0 && (Array.isArray(fxRates) ? fxRates : []).some((row) => {
    const rowPair = normalize(row?.pair);
    const rowDateKey = normalizeFxDateKey(row?.dateKey || row?.date || row?.effectiveDate);
    return rowPair === pair && rowDateKey && rowDateKey <= normalizeFxDateKey(date);
  })) {
    return carriedRate;
  }
  const dayKey = toDayKey(date);
  const monthKey = normalizeMonthKey(date);
  const rates = normalizeFxRates(fxRates)
    .filter((row) => row.pair === pair)
    .sort((a, b) => String(a.exactDate || a.dateKey).localeCompare(String(b.exactDate || b.dateKey)));
  const carriedForward = [...rates]
    .filter((row) => row.exactDate && dayKey && row.exactDate <= dayKey)
    .pop();
  return (
    rates.find((row) => row.exactDate && row.exactDate === dayKey)?.rate ||
    carriedForward?.rate ||
    rates.find((row) => row.dateKey && row.dateKey === monthKey)?.rate ||
    rates.find((row) => !row.dateKey && !row.exactDate)?.rate ||
    1
  );
};

const addMissingFxPair = (flight, currency, reportingCurrency) => {
  if (!flight || !currency || normalize(currency) === normalize(reportingCurrency)) return;
  const pair = `${normalize(currency)}/${normalize(reportingCurrency)}`;
  if (!flight.missingFxPairs) flight.missingFxPairs = [];
  if (!flight.missingFxPairs.includes(pair)) flight.missingFxPairs.push(pair);
  if (flight.costDebug?.missingLookups && !flight.costDebug.missingLookups.includes(`No FX rate for ${pair}`)) {
    flight.costDebug.missingLookups.push(`No FX rate for ${pair}`);
  }
};

const convertToRccy = (amount, currency, reportingCurrency, explicitRccy, fxRates = [], date, flight) => {
  const numeric = round2(amount);
  if (toNumber(explicitRccy) > 0) return round2(explicitRccy);
  if (!currency || normalizeFxCurrencyCode(currency) === normalizeFxCurrencyCode(reportingCurrency)) return numeric;
  const rate = findFxRate(fxRates, currency, reportingCurrency, date);
  if (rate > 0) return round2(numeric * rate);
  addMissingFxPair(flight, currency, reportingCurrency);
  return numeric;
};

const scoreSpecificity = (pairs) => pairs.reduce((sum, entry) => sum + (entry ? 1 : 0), 0);

const matchesOptional = (target, actual) => !target || target === actual;
const matchesOptionalNumber = (target, actual) => {
  if (target === undefined || target === null || target === "") return true;
  return toNumber(target) === toNumber(actual);
};

const isAdditionalApuUseRow = (row) => normalize(row?.addlnUse) === "Y";

const getFirstDayOfNextMonth = (value) => {
  const date = parseDate(value);
  if (!date) return null;
  return new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 1));
};

const getUtcMonthEnd = (date) => new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0));

const getMonthKeyFromDate = (date) => `${String(date.getUTCMonth() + 1).padStart(2, "0")}/${String(date.getUTCFullYear()).slice(-2)}`;

const getApuUsageDateRange = (row = {}) => {
  const from = parseDate(row.fromDate);
  const to = parseDate(row.toDate);
  if (from && to) return from <= to ? { from, to } : { from: to, to: from };
  if (from) return { from, to: getUtcMonthEnd(from) };
  if (to) return { from: getUtcMonthStart(to), to };
  return { from: null, to: null };
};

const getOverlappedApuUsageMonths = (row = {}, flights = []) => {
  const range = getApuUsageDateRange(row);
  const fallbackDate = range.from || range.to || flights.map(getFlightDate).find(Boolean);
  if (!fallbackDate) return [];

  const start = getUtcMonthStart(range.from || fallbackDate);
  const end = getUtcMonthStart(range.to || fallbackDate);
  const months = [];
  for (
    let cursor = new Date(start);
    cursor <= end;
    cursor = new Date(Date.UTC(cursor.getUTCFullYear(), cursor.getUTCMonth() + 1, 1))
  ) {
    const monthStart = getUtcMonthStart(cursor);
    const monthEnd = getUtcMonthEnd(cursor);
    const overlapStart = range.from && range.from > monthStart ? range.from : monthStart;
    const overlapEnd = range.to && range.to < monthEnd ? range.to : monthEnd;
    if (overlapStart <= overlapEnd) {
      months.push({
        monthKey: getMonthKeyFromDate(cursor),
        monthStart,
        days: Math.floor((overlapEnd - overlapStart) / 86400000) + 1,
      });
    }
  }
  return months;
};

const getLatestAircraftOnwingForFlight = (flight, onwingRows = []) => {
  const flightDate = getFlightDate(flight);
  const aircraftMsn = getFlightMsn(flight);
  const aircraftRegn = getFlightRegistration(flight);
  if (!flightDate || (!aircraftMsn && !aircraftRegn) || !Array.isArray(onwingRows) || onwingRows.length === 0) return null;

  let latest = null;
  onwingRows.forEach((row) => {
    const rowRegn = normalize(row?.acftRegn || row?.acftReg || row?.registration);
    const rowMsn = normalize(row?.msn);
    const regnMatches = aircraftRegn && rowRegn && rowRegn === aircraftRegn;
    const msnMatches = aircraftMsn && rowMsn && rowMsn === aircraftMsn;
    if (aircraftMsn && rowMsn ? !msnMatches : !regnMatches) return;
    const rowDate = parseDate(row?.date);
    if (!rowDate || rowDate > flightDate) return;

    if (!latest) {
      latest = row;
      return;
    }

    const latestDate = parseDate(latest?.date);
    if (!latestDate || rowDate > latestDate) {
      latest = row;
    }
  });

  return latest;
};

const getFlightSnContext = (flight, onwingRows = []) => {
  const onwing = getLatestAircraftOnwingForFlight(flight, onwingRows);
  const msn = normalize(getFlightMsn(flight) || onwing?.msn);
  const eng1Esn = normalize(onwing?.pos1Esn || onwing?.eng1Esn || flight?.eng1Esn);
  const eng2Esn = normalize(onwing?.pos2Esn || onwing?.eng2Esn || flight?.eng2Esn);
  const apun = normalize(onwing?.apun || flight?.apun);
  return {
    msn,
    eng1Esn,
    eng2Esn,
    apun,
    snList: [msn, eng1Esn, eng2Esn, apun].filter(Boolean),
  };
};

const applySnContext = (flight, config = {}) => {
  const context = getFlightSnContext(flight, config.aircraftOnwing || []);
  flight.msn = context.msn;
  flight.eng1Esn = context.eng1Esn;
  flight.eng2Esn = context.eng2Esn;
  flight.apun = context.apun;
  flight.sn = context.snList.join(", ");
  flight.snList = context.snList;
};

const normalizeReserveSerial = value => normalize(value).replace(/^0+(?=\d+$)/, "");

const buildReserveUtilisationContext = (config) => {
  const storedOwnership = config.reserveOwnership;
  const aircraftByRegistration = new Map();
  for (const asset of storedOwnership?.fleet || []) {
    if (!asset.regn || !asset.sn || (asset.category && asset.category !== "Aircraft")) continue;
    const regn = normalize(asset.regn);
    if (!aircraftByRegistration.has(regn)) aircraftByRegistration.set(regn, []);
    aircraftByRegistration.get(regn).push(asset);
  }
  const msnForRegistration = (registration, date) => {
    const candidates = (aircraftByRegistration.get(registration) || []).filter(asset =>
      (!asset.entry || toDayKey(asset.entry) <= date) && (!asset.exit || toDayKey(asset.exit) >= date));
    const msns = new Set(candidates.map(asset => normalizeReserveSerial(asset.sn)));
    return msns.size === 1 ? msns.values().next().value : "";
  };
  const flightMsn = (flight, date) => normalizeReserveSerial(getFlightMsn(flight))
    || msnForRegistration(getFlightRegistration(flight), date);
  const ownership = storedOwnership && config.aircraftOnwing?.length
    ? buildOwnershipCache({
      ...storedOwnership,
      onwings: config.aircraftOnwing.map(row => ({
        ...row, msn: row.msn || msnForRegistration(row.acftRegn, toDayKey(row.date)),
      })),
    })
    : storedOwnership;
  const cyclesByFlight = new Map();
  const assignmentKey = (date, msn, flight, source) => JSON.stringify([date, msn, normalize(flight), source]);
  for (const row of config.cycleAssignments || []) {
    const key = assignmentKey(toDayKey(row.date), flightMsn(row, toDayKey(row.date)), row.flightNumber, row.source === "ACTUALS" ? "Actual" : "Planned");
    cyclesByFlight.set(key, row.metrics.cycles);
  }
  const cycles = flight => {
    const date = toDayKey(flight.date);
    return cyclesByFlight.get(assignmentKey(date, flightMsn(flight, date), flight.flight, flight.category === "Actual" ? "Actual" : "Planned"));
  };
  const owner = (setting, date) => {
    const sn = normalizeReserveSerial(setting.sn);
    if (!ownership || !sn) return null;
    const identities = ownership.partNumbersBySn.get(sn);
    const hasPart = identities?.has(partKey(setting.pn, sn));
    if (identities?.size && !hasPart && (setting.pn || identities.size > 1)
      && !ownership.aircraftMsns.has(sn)) return { status: "unresolved" };
    if (!hasPart && !ownership.aircraftMsns.has(sn) && !ownership.eventsBySn.has(sn)
      && !ownership.resetsBySn.has(sn) && !ownership.hostsByWingSerial.has(sn)) return null;
    return resolveFromCache({ sn, pn: setting.pn, date, cache: ownership });
  };
  return { owner, flightMsn, cycles };
};

const reserveSettingMatchesFlight = (row, flight, onwing, utilisation, date = toDayKey(flight.date), owner = utilisation.owner(row, date)) => {
  const rowSn = normalize(row?.sn);
  const acftReg = getFlightRegistration(flight);
  const pn = getFlightPartNumber(flight);
  const from = toDayKey(row.asOnDate), to = toDayKey(row.endDate);
  if (!date || (from && date < from) || (to && date > to)) return false;
  if (owner) return owner.status === "installed" && owner.rootMsn === utilisation.flightMsn(flight, date);
  if (rowSn) {
    return getFlightSnContext(flight, onwing).snList.some(sn => normalizeReserveSerial(sn) === normalizeReserveSerial(rowSn));
  }
  if (!matchesOptional(row?.acftRegn, acftReg)) return false;
  if (!matchesOptional(row?.pn, pn)) return false;
  return Boolean(row?.acftRegn || row?.pn || row?.mrAccId);
};

const getMaintenanceReserveDriverValue = (driverValue, flight, utilisation) => {
  const driver = normalizeReserveDriver(driverValue);
  if (driver === "DEPARTURES") return 1;
  if (driver === "CYCLES") return utilisation.cycles(flight) ?? null;
  const field = { BH: ["bh"], FH: ["fh"], APUHR: ["apuHours", "apuHr", "apuHrs"] }[driver];
  if (field) {
    const raw = pick(flight, field);
    return raw !== "" && Number.isFinite(Number(raw)) ? Number(raw) : null;
  }
  return getFlightEffectiveFt(flight);
};

const findScheduleRowForSetting = (setting = {}, scheduleRows = [], rateDate, flightSnList = []) => {
  if (!rateDate) return null;
  const rateTime = rateDate.getTime();
  const settingMrAccId = normalize(setting.mrAccId);
  const settingSn = normalize(setting.sn);
  const exactDateRows = scheduleRows.filter((row) => {
    const rowDate = parseDate(row.date);
    if (!rowDate || rowDate.getTime() !== rateTime) return false;
    if (settingMrAccId && normalize(row.mrAccId) !== settingMrAccId) return false;
    return true;
  });

  const rowSnMatchesSetting = (row) => {
    const rowSn = normalize(row.sn || row.msn);
    if (!rowSn) return false;
    return (settingSn && rowSn === settingSn) || flightSnList.includes(rowSn);
  };

  return (
    exactDateRows.find(rowSnMatchesSetting) ||
    exactDateRows.find((row) => normalize(row.mrAccId) === settingMrAccId) ||
    [...scheduleRows]
      .filter((row) => {
        const rowDate = parseDate(row.date);
        if (!rowDate || rowDate > rateDate) return false;
        if (settingMrAccId && normalize(row.mrAccId) !== settingMrAccId) return false;
        return rowSnMatchesSetting(row);
      })
      .sort((a, b) => (parseDate(b.date)?.getTime() || 0) - (parseDate(a.date)?.getTime() || 0))[0] ||
    null
  );
};

const scheduleRowMatchesReserveSetting = (row = {}, setting = {}) => {
  const settingMrAccId = normalize(setting.mrAccId);
  const rowMrAccId = normalize(row.mrAccId);
  if (settingMrAccId && rowMrAccId && settingMrAccId !== rowMrAccId) return false;

  const settingSn = normalize(setting.sn);
  const rowSn = normalize(row.sn || row.msn);
  if (settingSn || rowSn) return settingSn === rowSn;

  if (setting.acftRegn && row.acftRegn && normalize(setting.acftRegn) !== normalize(row.acftRegn)) return false;
  return Boolean(settingMrAccId || setting.acftRegn || settingSn);
};

const getOpeningBalanceExpenseRows = (settings = [], scheduleRows = []) => {
  const openingRows = [];
  const rows = Array.isArray(scheduleRows) ? scheduleRows : [];

  (Array.isArray(settings) ? settings : []).forEach((setting) => {
    const activeRows = rows
      .filter((row) => (
        isGeneratedScheduleRow(row) &&
        normalizeMetric(row.driver || setting.driver) !== "MONTH" &&
        toNumber(row.contribution) > 0 &&
        toNumber(row.openingBalance || row.openingBal) > 0 &&
        scheduleRowMatchesReserveSetting(row, setting)
      ))
      .sort((a, b) => (parseDate(a.date)?.getTime() || 0) - (parseDate(b.date)?.getTime() || 0));

    if (activeRows.length > 0) {
      openingRows.push({ setting, row: activeRows[0] });
    }
  });

  return openingRows;
};

const indexReserveFlights = (flights, utilisation) => {
  const byDay = new Map(), seen = new Set();
  for (const flight of flights) {
    const date = toDayKey(flight.date);
    if (!date || normalize(flight.category) === "INVOICED") continue;
    const msn = utilisation.flightMsn(flight, date);
    const aircraft = msn || getFlightRegistration(flight);
    const key = flight.flight && aircraft && JSON.stringify([date, aircraft, normalize(flight.flight),
      normalize(flight.depStn), normalize(flight.arrStn), normalize(flight.std)]);
    if (key && seen.has(key)) continue;
    if (key) seen.add(key);
    if (!byDay.has(date)) byDay.set(date, { flights: [], byMsn: new Map() });
    const day = byDay.get(date);
    day.flights.push(flight);
    if (!day.byMsn.has(msn)) day.byMsn.set(msn, []);
    day.byMsn.get(msn).push(flight);
  }
  return byDay;
};

const getFlightsForReserveScheduleRow = (flightIndex, setting, period, onwing, utilisation) => {
  const matched = [], ownershipStatuses = new Set();
  for (const cursor = new Date(period.from); period.from && cursor <= period.to; cursor.setUTCDate(cursor.getUTCDate() + 1)) {
    const date = toDayKey(cursor);
    const owner = utilisation.owner(setting, date);
    if (owner) ownershipStatuses.add(owner.status);
    const day = flightIndex.get(date);
    if (!day || (owner && owner.status !== "installed")) continue;
    const candidates = owner?.status === "installed" ? day.byMsn.get(owner.rootMsn) || [] : day.flights;
    for (const flight of candidates) {
      if (reserveSettingMatchesFlight(setting, flight, onwing, utilisation, date, owner)) matched.push(flight);
    }
  }
  return { matched, ownershipStatuses };
};

const generateMaintenanceReserveScheduleWithContributions = (
  leasedReserveRows = [],
  existingScheduleRows = [],
  flights = [],
  config = {}
) => {
  const settings = normalizeLeasedReserve(leasedReserveRows);
  const schedule = generateMaintenanceReserveSchedule(settings, existingScheduleRows, config.schMxEvents || config.maintenanceEvents || []);
  const aircraftOnwing = normalizeAircraftOnwing(config.aircraftOnwing || []);
  const utilisation = buildReserveUtilisationContext(config);
  const flightIndex = indexReserveFlights(flights, utilisation);
  const scheduleByAccount = new Map();
  for (const row of schedule) {
    const id = normalize(row.mrAccId);
    if (!scheduleByAccount.has(id)) scheduleByAccount.set(id, []);
    scheduleByAccount.get(id).push(row);
  }

  settings.forEach((setting) => {
    let previousClosing = toNumber(setting.setBalance);
    const settingRows = (scheduleByAccount.get(normalize(setting.mrAccId)) || [])
      .filter((row) => scheduleRowMatchesReserveSetting(row, setting));

    settingRows.forEach((row) => {
      const source = normalize(row.source);
      if (source && source !== "GENERATED") {
        const contribution = toNumber(row.contribution);
        const drawdown = toNumber(row.drawdown || row.mrDrawdown);
        const openingBalance = previousClosing;
        const closingBalance = round2(openingBalance + contribution - drawdown);
        Object.assign(row, { openingBalance, openingBal: openingBalance, closingBalance, closingBal: closingBalance, balance: closingBalance });
        previousClosing = closingBalance;
        return;
      }

      if (normalize(row.transactionType) === "OPENING BALANCE") {
        const openingBalance = toNumber(row.openingBalance || row.openingBal || row.balance || previousClosing);
        Object.assign(row, {
          contribution: null,
          drawdown: null,
          mrDrawdown: null,
          openingBalance,
          openingBal: openingBalance,
          closingBalance: openingBalance,
          closingBal: openingBalance,
          balance: openingBalance,
          source: row.source || "generated",
        });
        previousClosing = openingBalance;
        return;
      }

      if (normalize(row.transactionType) === "DRAWDOWN" || toNumber(row.drawdown || row.mrDrawdown) > 0) {
        const drawdown = toNumber(row.drawdown || row.mrDrawdown);
        const openingBalance = previousClosing;
        const closingBalance = round2(openingBalance - drawdown);
        Object.assign(row, {
          driver: "",
          rate: null,
          driverValue: null,
          monthNumber: null,
          contribution: null,
          openingBalance,
          openingBal: openingBalance,
          drawdown,
          mrDrawdown: drawdown,
          closingBalance,
          closingBal: closingBalance,
          balance: closingBalance,
          source: row.source || "generated",
          transactionType: row.transactionType || "Drawdown",
        });
        previousClosing = closingBalance;
        return;
      }

      const driver = normalizeReserveDriver(row.driver || setting.driver);
      const period = getPreviousUtilisationPeriod(row.date, setting.asOnDate, setting.endDate);
      const { matched, ownershipStatuses } = driver === "MONTH" ? { matched: [] }
        : getFlightsForReserveScheduleRow(flightIndex, setting, period, aircraftOnwing, utilisation);
      let matchedFlights = matched;
      let rate = getEscalatedReserveRate(setting, row.date);
      if (setting.setRateType === "SM") {
        const dateKey = toDayKey(period.to);
        const timeline = config.ctdByEsn instanceof Map ? config.ctdByEsn.get(setting.sn) : config.ctdByEsn?.[setting.sn];
        const entries = timeline instanceof Map ? [...timeline] : Object.entries(timeline || {});
        const effectiveSetting = entries.filter(([date, value]) => value && date >= toDayKey(period.from) && date <= dateKey)
          .sort(([a], [b]) => a.localeCompare(b)).at(-1);
        if (effectiveSetting) {
          const inServiceDates = new Map(entries);
          matchedFlights = matchedFlights.filter(flight => !inServiceDates.has(toDayKey(flight.date)) || inServiceDates.get(toDayKey(flight.date)) != null);
        }
        const ctd = effectiveSetting?.[1];
        const matrix = config.severityMatrices instanceof Map ? config.severityMatrices.get(normalize(setting.mrAccId)) : config.severityMatrices?.[normalize(setting.mrAccId)];
        row.smDetail = lookupSeverityRate(matrix, ctd,
          matchedFlights.reduce((sum, flight) => sum + toNumber(flight.fh), 0), matchedFlights.length);
        row.smDetail.effectiveDate = effectiveSetting?.[0] || null;
        row.smDetail.escalationFactor = getEscalationFactor(setting, row.date);
        rate = round2(row.smDetail.baseRate * row.smDetail.escalationFactor);
        row.smDetail.finalRate = rate;
      }
      const driverValues = matchedFlights.map(flight => getMaintenanceReserveDriverValue(driver, flight, utilisation));
      const recordedValues = driverValues.filter(value => value !== null);
      const driverValue = driver === "MONTH"
        ? getExactExampleMonthlyFactor(
            new Date(Date.UTC(
              parseDate(row.date).getUTCFullYear(),
              parseDate(row.date).getUTCMonth() - 1,
              1
            )),
            setting.asOnDate,
            setting.endDate
          )
        : recordedValues.reduce((sum, value) => sum + value, 0);
      if (ownershipStatuses) {
        if (recordedValues.length) {
          row.utilisationStatus = recordedValues.length < driverValues.length || ownershipStatuses.has("unresolved")
            ? "partial" : driverValue === 0 ? "zero" : "recorded";
        } else if (ownershipStatuses.size === 1 && ownershipStatuses.has("spare")) {
          row.utilisationStatus = "spare";
        } else {
          row.utilisationStatus = ownershipStatuses.has("unresolved") || (setting.sn && !ownershipStatuses.size)
            ? "unresolved" : "missing";
        }
      }
      // Sum the same currency-rounded flight charges used by Cost reporting.
      // Keep the duration driver exact through pricing.
      const generatedContribution = driver === "MONTH" ? round2(rate * driverValue)
        : round2(recordedValues.reduce((sum, value) => sum + round2(rate * value), 0));
      row.generatedRate = rate;
      row.generatedDriverValue = driverValue;
      row.generatedContribution = generatedContribution;
      const contribution = row.invoiceLocked ? toNumber(row.contribution) : generatedContribution;
      const effectiveRate = row.invoiceLocked ? toNumber(row.rate) : rate;
      const effectiveDriverValue = row.invoiceLocked ? toNumber(row.driverValue) : driverValue;
      const drawdown = toNumber(row.drawdown || row.mrDrawdown);
      const openingBalance = previousClosing;
      const closingBalance = round2(openingBalance + contribution - drawdown);

      Object.assign(row, {
        driver,
        rate: effectiveRate,
        driverValue: effectiveDriverValue,
        monthNumber: effectiveDriverValue,
        contribution,
        openingBalance,
        openingBal: openingBalance,
        drawdown,
        mrDrawdown: drawdown,
        closingBalance,
        closingBal: closingBalance,
        balance: closingBalance,
        source: row.source || "generated",
      });
      previousClosing = closingBalance;
    });
  });

  return schedule;
};

const resolveMaintenanceReserveRate = (flight, config = {}) => {
  const flightDate = getFlightDate(flight);
  if (!flightDate) {
    return { amount: 0, currency: "", reportingAmount: 0, details: [], warnings: ["Missing flight date"] };
  }

  const snContext = getFlightSnContext(flight, config.aircraftOnwing || []);
  const snList = snContext.snList || [];

  const reserveSettings = Array.isArray(config.leasedReserve) ? config.leasedReserve : [];
  const scheduleRows = Array.isArray(config.maintenanceReserveSchedule) ? config.maintenanceReserveSchedule : [];
  const rateDate = getFirstDayOfNextMonth(flightDate);
  const utilisation = config.reserveUtilisation || buildReserveUtilisationContext(config);

  const settingsMatches = reserveSettings.filter((row) => {
    const driver = normalizeMetric(row?.driver);
    if (driver === "MONTH") return false;
    return reserveSettingMatchesFlight(row, flight, config.aircraftOnwing || [], utilisation);
  });

  const details = [];
  const warnings = [];
  let amount = 0;
  let reportingAmount = 0;
  const currencies = new Set();

  settingsMatches.forEach((setting) => {
    const schedule = findScheduleRowForSetting(setting, scheduleRows, rateDate, snList);
    if (setting.setRateType === "SM" && schedule?.smDetail?.effectiveDate
      && toDayKey(flightDate) > schedule.smDetail.effectiveDate) return;
    if (schedule?.smDetail?.warning) warnings.push(`MR account ${setting.mrAccId}: ${schedule.smDetail.warning}`);
    const driver = normalizeReserveDriver(schedule?.driver || setting?.driver);
    const scheduleRate = toNumber(schedule?.invoiceLocked && flight.category !== "Invoiced" ? schedule.generatedRate : schedule?.rate);
    const rate = schedule && (schedule.invoiceLocked || setting.setRateType === "SM") ? scheduleRate
      : scheduleRate > 0 ? scheduleRate : getEscalatedReserveRate(setting, rateDate || flightDate);
    const currency = schedule?.ccy || setting?.ccy || "";
    const driverValue = getMaintenanceReserveDriverValue(driver, flight, utilisation);
    if (driverValue === null) {
      warnings.push(`Missing ${driver} utilisation for MR account ${setting.mrAccId}`);
      return;
    }
    const localAmount = round2(rate * driverValue);
    const explicitRccy = toNumber(schedule?.costRCCY || setting?.costRCCY);
    const rccyContribution = convertToRccy(
      localAmount,
      currency,
      config.reportingCurrency,
      explicitRccy,
      config.fxRates || [],
      rateDate || flightDate,
      flight
    );
    amount = round2(amount + localAmount);
    reportingAmount = round2(reportingAmount + rccyContribution);
    if (currency) currencies.add(currency);
    details.push({
      mrAccId: setting.mrAccId,
      sn: setting.sn,
      scheduleDate: rateDate ? toDayKey(rateDate) : "",
      scheduleRow: schedule || null,
      rate: round2(rate),
      driver,
      driverValue,
      localContribution: localAmount,
      rccyContribution,
      ccy: currency,
    });
  });

  if (settingsMatches.length === 0) warnings.push("No qualifying maintenance reserve account");

  return {
    amount,
    rate: details.length === 1 ? details[0].rate : 0,
    currency: currencies.size > 1 ? "MIXED" : [...currencies][0] || "",
    reportingAmount,
    details,
    warnings,
  };
};

const resolveMaintenanceReserveMonthlyContribution = (flight, config = {}) => {
  const flightMonthNumber = getFlightMonthNumber(flight);
  const flightDate = getFlightDate(flight);
  if (!flightMonthNumber || !flightDate) return 0;

  const onwing = getLatestAircraftOnwingForFlight(flight, config.aircraftOnwing || []);
  if (!onwing) return 0;

  const engineSns = [onwing?.pos1Esn, onwing?.pos2Esn]
    .map((value) => normalize(value))
    .filter(Boolean);
  if (engineSns.length === 0) return 0;

  const monthlyReserveRows = (Array.isArray(config.maintenanceReserveSchedule) ? config.maintenanceReserveSchedule : [])
    .filter((row) => normalizeMetric(row?.driver) === "MONTH" && toNumber(row?.invoiceLocked && flight.category !== "Invoiced" ? row.generatedContribution : row?.contribution) > 0);
  if (monthlyReserveRows.length === 0) return 0;

  return monthlyReserveRows.reduce((sum, row) => {
    const rowMonthNumber = toNumber(row?.monthNumber) || (parseDate(row?.date)?.getUTCMonth() + 1 || 0);
    if (rowMonthNumber !== flightMonthNumber) return sum;
    if (row?.msn && !engineSns.includes(normalize(row.msn))) return sum;
    if (row?.acftReg && normalize(row.acftReg) && normalize(row.acftReg) !== getFlightRegistration(flight)) return sum;
    return sum + toNumber(row.invoiceLocked && flight.category !== "Invoiced" ? row.generatedContribution : row.contribution);
  }, 0);
};

const getNavigationTieredCost = (row, mtow) => {
  const tierValue = toNumber(mtow);
  if (!row) return 0;

  const converted = toNumber(row.costRCCY);
  if (converted > 0) return round2(converted);

  const rates = Object.entries(row.tierRates || {})
    .map(([tier, cost]) => ({ tier: toNumber(tier), cost: toNumber(cost) }))
    .filter((entry) => entry.tier > 0 && entry.cost !== 0)
    .sort((a, b) => a.tier - b.tier);

  if (tierValue > 0 && rates.length > 0) {
    const exact = rates.find((entry) => entry.tier === tierValue);
    const nearestHigher = rates.find((entry) => entry.tier >= tierValue);
    return round2((exact || nearestHigher || rates[rates.length - 1]).cost);
  }

  return round2(row.cost || 0);
};

const getAirportMtowTieredCost = (row, mtow) => {
  const tierValue = toNumber(mtow);
  if (!row) return null;

  if (toNumber(row.costRCCY) > 0) {
    return round2(row.costRCCY);
  }

  const rates = Object.entries(row.tierRates || {})
    .map(([tier, cost]) => ({ tier: toNumber(tier), cost: toNumber(cost) }))
    .filter((entry) => entry.tier > 0 && entry.cost !== 0)
    .sort((a, b) => a.tier - b.tier);

  if (tierValue > 0 && rates.length > 0) {
    const exact = rates.find((entry) => entry.tier === tierValue);
    const nearestHigher = rates.find((entry) => entry.tier >= tierValue);
    return round2((exact || nearestHigher || rates[rates.length - 1]).cost);
  }

  if (tierValue > 0 && toNumber(row.mtow) > 0 && toNumber(row.mtow) === tierValue) {
    return round2(row.cost || 0);
  }

  if (tierValue > 0 && row[String(tierValue)] !== undefined && row[String(tierValue)] !== "") {
    return round2(row[String(tierValue)]);
  }

  if (row.cost !== undefined && row.cost !== null && row.cost !== "") {
    return round2(row.cost);
  }

  return null;
};

const pickBest = (rows, scorer) => {
  let best = null;
  let bestScore = -1;
  rows.forEach((row, index) => {
    const score = scorer(row, index);
    if (score > bestScore) {
      best = row;
      bestScore = score;
    }
  });
  return bestScore >= 0 ? best : null;
};

const applyCostField = (flight, field, amount, currency, reportingCurrency, explicitRccy, fxRates = [], date) => {
  const numeric = round2(amount);
  const effectiveFxRates = fxRates.length ? fxRates : (flight.__costFxRates || []);
  flight[field] = numeric;
  flight[`${field}CCY`] = currency || "";
  flight[`${field}RCCY`] = convertToRccy(numeric, currency, reportingCurrency, explicitRccy, effectiveFxRates, date || flight?.date, flight);
};

const preserveFlightCostField = (target, source, field, reportingCurrency, fxRates = []) => {
  const sourceAmount = source?.[field];
  const sourceCurrency = source?.[`${field}CCY`];
  const sourceRccy = source?.[`${field}RCCY`];
  const hasStoredValue = [sourceAmount, sourceCurrency, sourceRccy].some((value) => value !== undefined && value !== null && value !== "");
  if (!hasStoredValue) return;

  const amount = round2(sourceAmount);
  const currency = sourceCurrency || (amount ? reportingCurrency : "");
  target[field] = amount;
  target[`${field}CCY`] = currency || "";
  target[`${field}RCCY`] = sourceRccy !== undefined && sourceRccy !== null && sourceRccy !== ""
    ? round2(sourceRccy)
    : convertToRccy(amount, currency, reportingCurrency, 0, fxRates, source?.date, source);
};

const initializeFlight = (flight, config) => {
  const reportingCurrency = config.reportingCurrency;
  const next = { ...flight };

  COST_FIELDS.forEach((field) => {
    next[field] = 0;
    next[`${field}CCY`] = "";
    next[`${field}RCCY`] = 0;
  });

  PRESERVED_FLIGHT_COST_FIELDS.forEach((field) => {
    preserveFlightCostField(next, flight, field, reportingCurrency, config.fxRates || []);
  });

  next.engineFuel = 0;
  next.engineFuelConsumption = 0;
  next.mrContribution = 0;
  next.transitMx = 0;
  next.otherMx = 0;
  next.majorSchMx = 0;
  next.apuFuel = 0;
  next.apuFuelConsumptionKg = 0;
  next.apuFuelKg = 0;
  next.apuFuelLitres = 0;
  next.apuFuelCostDirect = 0;
  next.apuFuelCostAllocated = 0;
  next.engineFuelKg = 0;
  next.engineFuelConsumptionKg = 0;
  next.engineFuelLitres = 0;
  next.ftEffective = getFlightEffectiveFt(next);
  next.mtowUsed = 0;
  next.otherMaintenance1 = 0;
  next.otherMaintenance2 = 0;
  next.otherMaintenance3 = 0;
  next.navEnr = 0;
  next.navTrml = 0;
  next.aptLandingCost = 0;
  next.aptHandlingCost = 0;
  next.aptAvsecCost = 0;
  next.aptOtherCost = 0;
  next.otherDoc1 = 0;
  next.otherDoc2 = 0;
  next.otherDoc3 = 0;
  for (const field of COST_COMPONENTS) {
    next[field] = 0;
    next[`${field}CCY`] = "";
    next[`${field}RCCY`] = 0;
  }
  next.crewOverlay = 0;
  next.crewPositioning = 0;
  next.reportingCurrency = reportingCurrency;

  return next;
};

const addAllocation = (flight, field, amount, currency, reportingCurrency, explicitRccy, fxRates = [], date) => {
  const effectiveFxRates = fxRates.length ? fxRates : (flight.__costFxRates || []);
  const numeric = round2((flight[field] || 0) + amount);
  flight[field] = numeric;
  const previousCurrency = flight[`${field}CCY`];
  flight[`${field}CCY`] = previousCurrency && currency && previousCurrency !== currency ? "MIXED" : currency || previousCurrency || "";
  flight[`${field}RCCY`] = round2((flight[`${field}RCCY`] || 0) + convertToRccy(amount, currency, reportingCurrency, explicitRccy, effectiveFxRates, date || flight?.date, flight));
};

const distributePool = (eligibleFlights, field, totalAmount, currency, reportingCurrency, basis, explicitRccy, fxRates = [], date) => {
  const amount = round2(totalAmount);
  if (!eligibleFlights.length || amount === 0) return;

  const weights = eligibleFlights.map((flight) => Math.max(getBasisValue(flight, basis), 0));
  const totalWeight = weights.reduce((sum, value) => sum + value, 0);
  const safeWeights = totalWeight > 0 ? weights : eligibleFlights.map(() => 1);
  const safeTotal = safeWeights.reduce((sum, value) => sum + value, 0);

  let allocated = 0;
  eligibleFlights.forEach((flight, index) => {
    const share = index === eligibleFlights.length - 1
      ? round2(amount - allocated)
      : round2((amount * safeWeights[index]) / safeTotal);
    allocated = round2(allocated + share);
    addAllocation(flight, field, share, currency, reportingCurrency, explicitRccy, fxRates, date);
  });
};

const distributeMonthlyPoolByBasis = (eligibleFlights, field, totalAmount, currency, reportingCurrency, basis, explicitRccy, fxRates = [], amountForMonth = null) => {
  const amount = round2(totalAmount);
  if (!eligibleFlights.length || amount === 0) return;

  const groupedFlights = new Map();
  eligibleFlights.forEach((flight) => {
    const monthKey = getFlightMonthKey(flight);
    const aircraftKey = getFlightAircraftKey(flight);
    if (!monthKey || !aircraftKey) return;
    const groupKey = `${aircraftKey}|${monthKey}`;
    if (!groupedFlights.has(groupKey)) groupedFlights.set(groupKey, []);
    groupedFlights.get(groupKey).push(flight);
  });

  groupedFlights.forEach((flightsInGroup) => {
    const sampleFlight = flightsInGroup[0];
    const monthAmount = round2(typeof amountForMonth === "function"
      ? amountForMonth(getFlightDate(sampleFlight), amount)
      : amount);
    if (monthAmount === 0) return;

    const weights = flightsInGroup.map((flight) => Math.max(getBasisValue(flight, basis), 0));
    const totalWeight = weights.reduce((sum, value) => sum + value, 0);
    const safeWeights = totalWeight > 0 ? weights : flightsInGroup.map(() => 1);
    const safeTotal = safeWeights.reduce((sum, value) => sum + value, 0);

    let allocated = 0;
    flightsInGroup.forEach((flight, index) => {
      const share = index === flightsInGroup.length - 1
        ? round2(monthAmount - allocated)
        : round2((monthAmount * safeWeights[index]) / safeTotal);
      allocated = round2(allocated + share);
      addAllocation(flight, field, share, currency, reportingCurrency, explicitRccy, fxRates);
    });
  });
};

const distributeMonthlyPoolByMonth = (eligibleFlights, field, totalAmount, currency, reportingCurrency, basis, explicitRccy, fxRates = [], amountForMonth = null) => {
  const amount = round2(totalAmount);
  if (!eligibleFlights.length || amount === 0) return;

  const groupedFlights = new Map();
  eligibleFlights.forEach((flight) => {
    const monthKey = getFlightMonthKey(flight);
    if (!monthKey) return;
    if (!groupedFlights.has(monthKey)) groupedFlights.set(monthKey, []);
    groupedFlights.get(monthKey).push(flight);
  });

  groupedFlights.forEach((flightsInGroup) => {
    const sampleFlight = flightsInGroup[0];
    const monthAmount = round2(typeof amountForMonth === "function"
      ? amountForMonth(getFlightDate(sampleFlight), amount, flightsInGroup)
      : amount);
    if (monthAmount === 0) return;

    const weights = flightsInGroup.map((flight) => Math.max(getBasisValue(flight, basis), 0));
    const totalWeight = weights.reduce((sum, value) => sum + value, 0);
    const safeWeights = totalWeight > 0 ? weights : flightsInGroup.map(() => 1);
    const safeTotal = safeWeights.reduce((sum, value) => sum + value, 0);

    let allocated = 0;
    flightsInGroup.forEach((flight, index) => {
      const share = index === flightsInGroup.length - 1
        ? round2(monthAmount - allocated)
        : round2((monthAmount * safeWeights[index]) / safeTotal);
      allocated = round2(allocated + share);
      addAllocation(flight, field, share, currency, reportingCurrency, explicitRccy, fxRates);
    });
  });
};

const selectPlfFactor = (rule, paxLf) => {
  if (!rule?.thresholds?.length) return 1;
  const pct = toNumber(paxLf);
  if (pct <= 0) return 1;

  const sorted = [...rule.thresholds].sort((a, b) => a.threshold - b.threshold);
  const nextThreshold = sorted.find((entry) => pct <= entry.threshold);
  const selected = nextThreshold || sorted[sorted.length - 1];
  return selected?.factor || 1;
};

const selectTransitRule = (rows = [], { flightDate, depStn, variant, acftReg, pn, msn }) => {
  const candidates = [];

  rows.forEach((row, index) => {
    if (!row) return;
    if (!matchesOptional(row.depStn, depStn)) return;
    if (!matchesOptional(row.pn, pn)) return;
    if (!matchesOptional(row.sn, msn)) return;
    if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return;

    if (!matchesOptional(row.acftRegn, acftReg)) return;
    if (!matchesOptional(row.variant, variant)) return;

    candidates.push({
      row,
      identifierRank: getTransitIdentifierRank(row),
      effectiveFrom: parseDate(row.fromDate)?.getTime() || 0,
      effectiveTo: parseDate(row.toDate)?.getTime() || 0,
      specificity: scoreSpecificity([row.depStn, row.sn, row.acftRegn, row.pn, row.variant, row.fromDate || row.toDate]),
      index,
    });
  });

  if (candidates.length === 0) return null;

  candidates.sort((a, b) => (
    b.identifierRank - a.identifierRank ||
    b.effectiveFrom - a.effectiveFrom ||
    b.effectiveTo - a.effectiveTo ||
    b.specificity - a.specificity ||
    b.index - a.index
  ));

  return candidates[0].row;
};

const addDebugMissing = (flight, message) => {
  if (!flight?.costDebug) return;
  if (!flight.costDebug.missingLookups.includes(message)) {
    flight.costDebug.missingLookups.push(message);
  }
};

const scoreApuUsageRule = (row, flight) => {
  if (!row || isAdditionalApuUseRow(row)) return -1;
  const flightDate = getFlightDate(flight);
  const rowStation = row.stn || row.arrStn;
  if (!matchesOptional(rowStation, getFlightArr(flight))) return -1;
  if (!matchesOptional(row.variant, getFlightVariant(flight))) return -1;
  if (!matchesOptional(row.acftRegn, getFlightRegistration(flight))) return -1;
  if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
  return scoreSpecificity([rowStation, row.acftRegn, row.variant, row.fromDate || row.toDate]) * 10;
};

const findFuelPriceForStations = (config, stations = [], monthKey) => {
  for (const station of stations.map(normalize).filter(Boolean)) {
    const match = pickBest(config.ccyFuel, (row) => {
      if (!matchesOptional(row.station, station)) return -1;
      if (row.month && row.month !== monthKey) return -1;
      return scoreSpecificity([row.station, row.month]);
    });
    if (match) return match;
  }
  return null;
};

const enrichDirectCosts = (flights, config) => {
  flights.forEach((flight) => {
    const flightDate = getFlightDate(flight);
    const flightMonthKey = getFlightMonthKey(flight);
    const acftReg = getFlightRegistration(flight);
    const msn = getFlightMsn(flight);
    const pn = getFlightPartNumber(flight);
    const sector = getFlightSector(flight);
    const depStn = getFlightDep(flight);
    const arrStn = getFlightArr(flight);
    const variant = getFlightVariant(flight);
    const domIntl = getFlightDomIntl(flight);
    const bh = toNumber(flight.bh);
    const fh = toNumber(flight.fh);
    const ftEffective = getFlightEffectiveFt(flight);
    const mtow = getFlightMtow(flight, config.fleet);
    const departures = 1;
    flight.ftEffective = ftEffective;
    flight.mtowUsed = mtow;

    const fuelRule = pickBest(config.fuelConsum, (row) => {
      const rowSector = normalize(row.sectorOrGcd);
      const sectorMatch = rowSector && rowSector === sector;
      const gcdMatch = rowSector && rowSector === normalize(flight.dist);
      if (!sectorMatch && !gcdMatch) return -1;
      if (row.acftRegn && row.acftRegn !== acftReg) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      return (sectorMatch ? 1000 : 500) + scoreSpecificity([row.acftRegn, row.month]) * 10;
    });

    const fuelIndexRule = pickBest(config.fuelConsumIndex, (row) => {
      if (!matchesOptional(row.acftRegn, acftReg)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      return scoreSpecificity([row.acftRegn, row.month]) * 10;
    });

    const plfRule = pickBest(config.plfEffect, (row) => {
      if (!matchesOptional(row.sectorOrGcd, sector) && !matchesOptional(row.sectorOrGcd, normalize(flight.dist))) return -1;
      if (!matchesOptional(row.acftRegn, acftReg)) return -1;
      return scoreSpecificity([row.sectorOrGcd, row.acftRegn]);
    });

    const fuelPriceRule = findFuelPriceForStations(config, [depStn, arrStn], flightMonthKey);

    const plfFactor = selectPlfFactor(plfRule, getFlightLoadFactor(flight));
    const fuelIndexFactor = toNumber(fuelIndexRule?.fuelConsumptionIndex) || 1;
    const baseFuelConsumption = round2((fuelRule?.fuelConsumptionKg || 0) * fuelIndexFactor * plfFactor);
    const engineFuelCost = fuelPriceRule
      ? calculateFuelCost(baseFuelConsumption, fuelPriceRule)
      : baseFuelConsumption;

    flight.engineFuelConsumption = baseFuelConsumption;
    flight.engineFuel = baseFuelConsumption;
    flight.engineFuelConsumptionKg = baseFuelConsumption;
    flight.engineFuelKg = baseFuelConsumption;
    flight.engineFuelLitres = fuelPriceRule?.kgPerLtr ? round2(baseFuelConsumption / toNumber(fuelPriceRule.kgPerLtr)) : 0;
    if (flight.costDebug) {
      flight.costDebug.fuel = {
        baseFuelRow: fuelRule || null,
        fuelIndexRow: fuelIndexRule || null,
        plfEffectRow: plfRule || null,
        fuelPriceRow: fuelPriceRule || null,
        baseFuelKg: round2(fuelRule?.fuelConsumptionKg || 0),
        fuelIndex: fuelIndexFactor,
        plfEffect: plfFactor,
        engineFuelKg: baseFuelConsumption,
      };
      if (!fuelRule) addDebugMissing(flight, `No fuel consumption row for ${sector} / ${acftReg} / ${flightMonthKey}`);
      if (baseFuelConsumption > 0 && !fuelPriceRule) addDebugMissing(flight, `No fuel price row for ${depStn} / ${flightMonthKey}`);
    }
    applyCostField(
      flight,
      "engineFuelCost",
      engineFuelCost,
      fuelPriceRule?.ccy || "",
      config.reportingCurrency,
      fuelPriceRule?.costRCCY || 0
    );

    const apuRule = pickBest(config.apuUsage || [], (row) => scoreApuUsageRule(row, flight));
    if (apuRule) {
      const apuStation = apuRule.stn || apuRule.arrStn;
      const apuPriceRule = findFuelPriceForStations(config, [apuStation], flightMonthKey);
      if (flight.costDebug) {
        flight.costDebug.apu = {
          matchedApuRow: apuRule,
          fuelPriceRow: apuPriceRule || null,
          apuFuelKg: 0,
          apuFuelLitres: 0,
          directCost: 0,
          allocatedCost: flight.apuFuelCostAllocated || 0,
        };
        if (!apuPriceRule) addDebugMissing(flight, `No APU fuel price row for ${apuStation} / ${flightMonthKey}`);
      }
    } else if (flight.costDebug) {
      flight.costDebug.apu = { matchedApuRow: null, fuelPriceRow: null, apuFuelKg: 0, apuFuelLitres: 0, directCost: 0, allocatedCost: 0 };
      addDebugMissing(flight, `No APU usage row for ${arrStn} / ${acftReg}`);
    }

    const mrDerived = resolveMaintenanceReserveRate(flight, config);
    if (flight.costDebug) {
      flight.mrDebug = {
        qualifyingAccounts: mrDerived.details || [],
        warnings: mrDerived.warnings || [],
      };
      flight.costDebug.maintenance = {
        ...(flight.costDebug.maintenance || {}),
        mrReserve: flight.mrDebug,
      };
      (mrDerived.warnings || []).forEach((message) => addDebugMissing(flight, message));
    }
    if (mrDerived.amount > 0) {
      applyCostField(
        flight,
        "maintenanceReserveContribution",
        mrDerived.amount,
        mrDerived.currency,
        config.reportingCurrency,
        mrDerived.reportingAmount
      );
    }

    const mrDirectRule = pickBest(config.leasedReserve, (row) => {
      if (!["BH", "FH", "DEPARTURES"].includes(row.driver)) return -1;
      if (row.endDate && !isWithinRange(flightDate, null, row.endDate)) return -1;
      if (!matchesOptional(row.acftRegn, acftReg)) return -1;
      if (!matchesOptional(row.sn, msn) && !matchesOptional(row.sn, acftReg)) return -1;
      return scoreSpecificity([row.acftRegn, row.sn, row.pn, row.endDate]) * 10;
    });
    if (mrDirectRule && mrDerived.details.length === 0) {
      let mrAmount = mrDirectRule.setRate;
      if (mrDirectRule.driver === "BH") mrAmount *= bh;
      else if (mrDirectRule.driver === "FH") mrAmount *= fh;
      else mrAmount *= departures;
      applyCostField(
        flight,
        "maintenanceReserveContribution",
        mrAmount,
        mrDirectRule.ccy,
        config.reportingCurrency,
        mrDirectRule.costRCCY
      );
    }

    const transitRule = selectTransitRule(config.transitMx, {
      flightDate,
      depStn,
      variant,
      acftReg,
      pn,
      msn,
    });
    if (transitRule) {
      applyCostField(
        flight,
        "transitMaintenance",
        transitRule.costPerDeparture * departures,
        transitRule.ccy,
        config.reportingCurrency,
        transitRule.costRCCY
      );
    }

    const matchingOtherMxRows = (config.otherMx || []).filter((row) => (
      matchesOtherMxRow(row, { flightDate, depStn, variant, acftReg, pn, msn }) &&
      (row.costPerBh || row.costPerFh || row.costPerDeparture || row.costPerMonth)
    ));
    if (matchingOtherMxRows.length > 0) {
      const perBhTotal = matchingOtherMxRows.reduce(
        (sum, row) => sum + ((row.costPerBh || 0) * bh),
        0
      );
      const perFhTotal = matchingOtherMxRows.reduce(
        (sum, row) => sum + ((row.costPerFh || 0) * fh),
        0
      );
      const perDepTotal = matchingOtherMxRows.reduce(
        (sum, row) => sum + ((row.costPerDeparture || 0) * departures),
        0
      );
      const perMonthTotal = matchingOtherMxRows.reduce(
        (sum, row) => sum + (row.costPerMonth || 0),
        0
      );
      const ccy = matchingOtherMxRows.find((row) => row.ccy)?.ccy || "";
      const costRCCY = matchingOtherMxRows.find((row) => row.costRCCY)?.costRCCY || 0;
      flight.otherMaintenance1 = round2(perBhTotal + perFhTotal);
      flight.otherMaintenance2 = round2(perDepTotal);
      flight.otherMaintenance3 = round2(perMonthTotal);
      for (const [field, amountFor] of [["otherMaintenance1", row => row.costPerBh * bh + row.costPerFh * fh],
        ["otherMaintenance2", row => row.costPerDeparture * departures], ["otherMaintenance3", row => row.costPerMonth]]) {
        flight[field] = 0;
        for (const row of matchingOtherMxRows) addAllocation(flight, field, amountFor(row) || 0, row.ccy, config.reportingCurrency, 0);
      }
      applyCostField(
        flight,
        "otherMaintenance",
        perBhTotal + perFhTotal + perDepTotal,
        ccy,
        config.reportingCurrency,
        costRCCY
      );
    }

    const enrRule = pickBest(config.navEnr, (row) => {
      if (!matchesOptional(row.sector, sector)) return -1;
      if (!matchesOptional(row.variant, variant)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
      return scoreSpecificity([row.sector, row.variant, row.month, row.fromDate || row.toDate]) * 10;
    });
    const termRule = pickBest(config.navTerm, (row) => {
      if (!matchesOptional(row.arrStn, arrStn)) return -1;
      if (!matchesOptional(row.variant, variant)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
      return scoreSpecificity([row.arrStn, row.variant, row.month, row.fromDate || row.toDate]) * 10;
    });
    flight.navEnr = round2(getNavigationTieredCost(enrRule, mtow));
    flight.navTrml = round2(getNavigationTieredCost(termRule, mtow));
    applyCostField(flight, "navEnr", flight.navEnr, enrRule?.ccy, config.reportingCurrency, enrRule?.costRCCY);
    applyCostField(flight, "navTrml", flight.navTrml, termRule?.ccy, config.reportingCurrency, termRule?.costRCCY);
    applyCostField(
      flight,
      "navigation",
      flight.navEnr + flight.navTrml,
      enrRule?.ccy || termRule?.ccy || "",
      config.reportingCurrency,
      enrRule?.costRCCY || termRule?.costRCCY
    );

    const landingRule = pickBest(config.airportLanding, (row) => {
      if (!matchesOptional(row.arrStn, arrStn)) return -1;
      if (!matchesOptionalNumber(row.mtow, mtow)) return -1;
      if (!matchesOptional(row.variant, variant)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
      return scoreSpecificity([row.arrStn, row.mtow, row.variant, row.month, row.fromDate || row.toDate]) * 10;
    });
    const avsecRule = pickBest(config.airportAvsec, (row) => {
      if (!matchesOptional(row.arrStn, arrStn)) return -1;
      if (!matchesOptional(row.variant, variant)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
      return scoreSpecificity([row.arrStn, row.variant, row.month, row.fromDate || row.toDate]) * 10;
    });
    const otherAirportRule = pickBest(config.airportOther || [], (row) => {
      if (!matchesOptional(row.arrStn, arrStn)) return -1;
      if (!matchesOptionalNumber(row.mtow, mtow)) return -1;
      if (!matchesOptional(row.variant, variant)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
      return scoreSpecificity([row.arrStn, row.mtow, row.variant, row.month, row.fromDate || row.toDate]) * 10;
    });
    const handlingSource = domIntl === "INTL" ? config.airportIntl : config.airportDom;
    const handlingRule = pickBest(handlingSource, (row) => {
      if (!matchesOptional(row.arrStn, arrStn)) return -1;
      if (!matchesOptionalNumber(row.mtow, mtow)) return -1;
      if (!matchesOptional(row.variant, variant)) return -1;
      if (row.month && row.month !== flightMonthKey) return -1;
      if (!isWithinRange(flightDate, row.fromDate, row.toDate)) return -1;
      return scoreSpecificity([row.arrStn, row.mtow, row.variant, row.month, row.fromDate || row.toDate]) * 10;
    });
    const landingCost = getAirportMtowTieredCost(landingRule, mtow);
    const otherAirportCost = getAirportMtowTieredCost(otherAirportRule, mtow);
    flight.aptLandingCost = round2(landingCost ?? 0);
    flight.aptHandlingCost = round2(handlingRule?.cost || 0);
    flight.aptAvsecCost = round2(avsecRule?.cost || 0);
    flight.aptOtherCost = round2(otherAirportCost ?? 0);
    for (const [field, rule] of [["aptLandingCost", landingRule], ["aptHandlingCost", handlingRule], ["aptAvsecCost", avsecRule], ["aptOtherCost", otherAirportRule]]) {
      applyCostField(flight, field, flight[field], rule?.ccy, config.reportingCurrency, rule?.costRCCY);
    }
    applyCostField(
      flight,
      "airport",
      flight.aptLandingCost + flight.aptHandlingCost + flight.aptAvsecCost + flight.aptOtherCost,
      landingRule?.ccy || handlingRule?.ccy || otherAirportRule?.ccy || avsecRule?.ccy || "",
      config.reportingCurrency,
      landingRule?.costRCCY || handlingRule?.costRCCY || otherAirportRule?.costRCCY || avsecRule?.costRCCY
    );
    if (flight.costDebug) {
      flight.costDebug.navigation = { enrRule: enrRule || null, termRule: termRule || null, mtowUsed: mtow, navEnr: flight.navEnr, navTrml: flight.navTrml };
      flight.costDebug.airport = { landingRule: landingRule || null, handlingRule: handlingRule || null, avsecRule: avsecRule || null, otherAirportRule: otherAirportRule || null, mtowUsed: mtow };
      if (!mtow) addDebugMissing(flight, `No MTOW found for ${acftReg || msn || variant} on ${flight.date}`);
      if (!enrRule) addDebugMissing(flight, `No nav ENR row for sector ${sector}`);
      if (!termRule) addDebugMissing(flight, `No nav terminal row for ${arrStn}`);
      if (!landingRule) addDebugMissing(flight, `No airport landing row for ${arrStn} / MTOW ${mtow}`);
    }

    const matchingOtherDocs = (config.otherDoc || []).filter((row) => {
      if (!matchesOptional(row.sector, sector)) return false;
      if (!matchesOptional(row.depStn, depStn)) return false;
      if (!matchesOptional(row.arrStn, arrStn)) return false;
      if (!matchesOtherDocAircraft(row, { variant, acftRegn: acftReg })) return false;
      return isWithinRange(flightDate, row.fromDate, row.toDate);
    }).sort((a, b) => {
      const scoreA = scoreSpecificity([a.sector, a.depStn, a.arrStn, a.variantOrAcftRegn || a.variant || a.acftRegn, a.fromDate || a.toDate]);
      const scoreB = scoreSpecificity([b.sector, b.depStn, b.arrStn, b.variantOrAcftRegn || b.variant || b.acftRegn, b.fromDate || b.toDate]);
      return scoreB - scoreA;
    });

    const calcOtherDoc = (row) => {
      if (!row || row.per === "MONTH") return 0;
      if (row.per === "BH") return row.cost * bh;
      if (row.per === "FH") return row.cost * fh;
      if (row.per === "FT") return row.cost * ftEffective;
      return row.cost * departures;
    };
    const directOtherDocRows = matchingOtherDocs.filter((row) => row.per !== "MONTH");
    const directOtherDocAmounts = directOtherDocRows.map(calcOtherDoc);
    flight.otherDoc1 = round2(directOtherDocAmounts[0] || 0);
    flight.otherDoc2 = round2(directOtherDocAmounts[1] || 0);
    flight.otherDoc3 = round2(directOtherDocAmounts[2] || 0);
    for (let index = 0; index < 3; index += 1) {
      const rule = directOtherDocRows[index];
      applyCostField(flight, `otherDoc${index + 1}`, directOtherDocAmounts[index] || 0, rule?.ccy, config.reportingCurrency, rule?.costRCCY);
    }
    applyCostField(
      flight,
      "otherDoc",
      directOtherDocAmounts.reduce((sum, value) => sum + value, 0),
      directOtherDocRows[0]?.ccy || "",
      config.reportingCurrency,
      directOtherDocRows[0]?.costRCCY
    );
    if (flight.costDebug) {
      flight.costDebug.otherDoc = { matchingRows: directOtherDocRows, amounts: directOtherDocAmounts.map(round2) };
    }

  });
};

const enrichAllocatedCosts = (flights, config) => {
  const masterStart = flights.reduce((min, flight) => {
    const date = getFlightDate(flight);
    if (!date) return min;
    return !min || date < min ? date : min;
  }, null);
  const masterEnd = flights.reduce((max, flight) => {
    const date = getFlightDate(flight);
    if (!date) return max;
    return !max || date > max ? date : max;
  }, null);

  config.apuUsage.forEach((row) => {
    const apuStation = row.stn || row.arrStn;
    const apuHrPerDay = toNumber(row.apuHrPerDay || row.apuHours);
    const kgPerApuHr = toNumber(row.kgPerApuHr || row.consumptionPerApuHour);
    if (!apuStation || apuHrPerDay <= 0 || kgPerApuHr <= 0) return;

    getOverlappedApuUsageMonths(row, flights).forEach(({ monthKey, monthStart, days }) => {
      const priceRule = findFuelPriceForStations(config, [apuStation], monthKey);
      const totalKg = round2(apuHrPerDay * days * kgPerApuHr);
      const explicitPoolAmount = row.fromDate || row.toDate
        ? 0
        : toNumber(row.costRCCY || row.reportingAmount);
      const poolAmount = priceRule ? calculateFuelCost(totalKg, priceRule) : explicitPoolAmount;
      const basis = row.basis || getAllocationBasis(config, "APUFUELCOST");

      const candidateFlights = flights.filter((flight) => {
        if (getFlightMonthKey(flight) !== monthKey) return false;
        if (!matchesOptional(row.variant, getFlightVariant(flight))) return false;
        if (row.acftRegn) return row.acftRegn === getFlightRegistration(flight);
        if (!isAdditionalApuUseRow(row) && apuStation !== getFlightArr(flight)) return false;
        return true;
      });

      const aircraftGroups = new Map();
      candidateFlights.forEach((flight) => {
        const aircraftKey = getFlightRegistration(flight);
        if (!aircraftKey) return;
        if (!aircraftGroups.has(aircraftKey)) aircraftGroups.set(aircraftKey, []);
        aircraftGroups.get(aircraftKey).push(flight);
      });

      aircraftGroups.forEach((monthFlights) => {
        if (!monthFlights.length) return;
        const weights = monthFlights.map((flight) => Math.max(getBasisValue(flight, basis), 0));
        const totalWeight = weights.reduce((sum, value) => sum + value, 0);
        if (totalWeight <= 0) {
          monthFlights.forEach((flight) => addDebugMissing(flight, `No positive APU allocation driver for ${getFlightRegistration(flight)} / ${monthKey}`));
          return;
        }

        const beforeValues = new Map(monthFlights.map((flight) => [flight, flight.apuFuelCostAllocated || 0]));
        let allocated = 0;
        monthFlights.forEach((flight, index) => {
          const share = index === monthFlights.length - 1
            ? round2(poolAmount - allocated)
            : round2((poolAmount * weights[index]) / totalWeight);
          allocated = round2(allocated + share);
          if (share > 0) {
            addAllocation(flight, "apuFuelCost", share, priceRule?.ccy || row.ccy, config.reportingCurrency, 0, config.fxRates || [], monthStart);
          }
        });

        monthFlights.forEach((flight) => {
          flight.apuFuelCostAllocated = round2((flight.apuFuelCost || 0) - (flight.apuFuelCostDirect || 0));
          const allocatedCost = round2((flight.apuFuelCostAllocated || 0) - (beforeValues.get(flight) || 0));
          const kgShare = poolAmount > 0 && allocatedCost > 0 ? round2((totalKg * allocatedCost) / poolAmount) : 0;
          if (kgShare > 0) {
            flight.apuFuelConsumptionKg = round2((flight.apuFuelConsumptionKg || 0) + kgShare);
            flight.apuFuelKg = round2((flight.apuFuelKg || 0) + kgShare);
            flight.apuFuelLitres = round2((flight.apuFuelLitres || 0) + (priceRule?.kgPerLtr ? kgShare / toNumber(priceRule.kgPerLtr) : 0));
          }
          if (flight.costDebug?.apu) {
            flight.costDebug.apu.matchedApuRow = row;
            flight.costDebug.apu.fuelPriceRow = priceRule || null;
            flight.costDebug.apu.apuFuelKg = round2((flight.costDebug.apu.apuFuelKg || 0) + kgShare);
            flight.costDebug.apu.apuFuelLitres = round2((flight.costDebug.apu.apuFuelLitres || 0) + (priceRule?.kgPerLtr && kgShare > 0 ? kgShare / toNumber(priceRule.kgPerLtr) : 0));
            flight.costDebug.apu.allocatedCost = flight.apuFuelCostAllocated;
            if (!priceRule) addDebugMissing(flight, `No APU fuel price row for ${apuStation} / ${monthKey}`);
          }
        });
      });
    });
  });

  getOpeningBalanceExpenseRows(config.leasedReserve, config.maintenanceReserveSchedule).forEach(({ setting, row }) => {
    const matchedFlights = getFlightsForReserveScheduleRow(flights, setting, row, config.aircraftOnwing || []);
    distributePool(
      matchedFlights,
      "maintenanceReserveContribution",
      toNumber(row.openingBalance || row.openingBal),
      row.ccy || setting.ccy,
      config.reportingCurrency,
      normalizeMetric(row.driver || setting.driver) || getAllocationBasis(config, "MRMONTHLY"),
      0,
      config.fxRates || [],
      parseDate(row.date) || undefined
    );
  });

  const monthlyReserveRows = (config.maintenanceReserveSchedule || []).map((row) => row.invoiceLocked && flights[0]?.category !== "Invoiced"
    ? { ...row, contribution: row.generatedContribution ?? 0 } : row)
    .filter((row) => normalizeMetric(row.driver) === "MONTH" && toNumber(row.contribution) > 0);
  if (monthlyReserveRows.length > 0) {
    const monthlyReserveGroups = new Map();

    monthlyReserveRows.forEach((row) => {
      const rowDate = parseDate(row.date);
      if (!rowDate) return;
      const rowTime = rowDate.getTime();

      const matchedFlights = [];
      flights.forEach((flight) => {
        const lookupDate = getFirstDayOfNextMonth(getFlightDate(flight));
        if (!lookupDate || lookupDate.getTime() !== rowTime) return;
        const snContext = getFlightSnContext(flight, config.aircraftOnwing || []);
        const rowSn = normalize(row.sn || row.msn);
        if (rowSn && !snContext.snList.includes(rowSn)) return;
        if (row.acftReg && normalize(row.acftReg) && normalize(row.acftReg) !== getFlightRegistration(flight)) return;
        matchedFlights.push(flight);
      });

      if (matchedFlights.length === 0) return;

      const groupMonthKey = toDayKey(rowDate);
      const groupKey = `${row.mrAccId || getFlightAircraftKey(matchedFlights[0])}|${row.sn || row.msn || ""}|${groupMonthKey}`;
      if (!monthlyReserveGroups.has(groupKey)) {
        monthlyReserveGroups.set(groupKey, {
          flights: new Map(),
          amount: 0,
          currency: row.ccy || "",
          reportingAmount: row.costRCCY || 0,
        });
      }

      const group = monthlyReserveGroups.get(groupKey);
      matchedFlights.forEach((flight) => {
        const flightKey = `${String(flight.flight || "")}|${String(flight.date || "")}`;
        group.flights.set(flightKey, flight);
      });
      group.amount = round2(group.amount + (toNumber(row.contribution) * getExactExampleMonthlyFactor(rowDate, row.fromDate, row.toDate)));
      if (!group.currency && row.ccy) group.currency = row.ccy;
      if (!group.reportingAmount && row.costRCCY) group.reportingAmount = row.costRCCY;
      group.date = rowDate;
    });

    monthlyReserveGroups.forEach((group) => {
      distributePool(
        Array.from(group.flights.values()),
        "mrMonthly",
        group.amount,
        group.currency,
        config.reportingCurrency,
        getAllocationBasis(config, "MRMONTHLY"),
        group.reportingAmount,
        config.fxRates || [],
        group.date
      );
    });
  } else {
    config.leasedReserve.forEach((row) => {
      if (normalizeMetric(row.driver) !== "MONTH") return;
      const eligibleFlights = flights.filter((flight) => {
        const flightDate = getFlightDate(flight);
        if (!isWithinRange(flightDate, row.asOnDate, row.endDate)) return false;
        return matchesOptional(row.acftRegn, getFlightRegistration(flight)) &&
          matchesOptional(row.sn, getFlightMsn(flight));
      });
      distributeMonthlyPoolByBasis(
        eligibleFlights,
        "mrMonthly",
        row.setRate,
        row.ccy,
        config.reportingCurrency,
        row.basis || getAllocationBasis(config, "MRMONTHLY"),
        row.costRCCY,
        [],
        (monthDate, amount) => round2(amount * getExactExampleMonthlyFactor(monthDate, row.asOnDate, row.endDate))
      );
    });
  }

  const schGroups = {};
  config.schMxEvents.forEach((row) => {
    const key = [row.event, row.msnEsnApun || row.snBn || ""].join("|");
    if (!schGroups[key]) schGroups[key] = [];
    schGroups[key].push(row);
  });

  Object.values(schGroups).forEach((events) => {
    const sorted = [...events].sort((a, b) => (parseDate(a.date)?.getTime() || 0) - (parseDate(b.date)?.getTime() || 0));
    sorted.forEach((event, index) => {
      const previousDate = parseDate(sorted[index - 1]?.date);
      const eventDate = parseDate(event.date);
      const startDate = previousDate || masterStart || eventDate;
      const endDate = eventDate || masterEnd;
      const eligibleFlights = flights.filter((flight) => {
        const flightDate = getFlightDate(flight);
        if (!flightDate || !startDate || !endDate) return false;
        if (flightDate < startDate || flightDate > endDate) return false;
        if (!matchesOptional(event.pn, getFlightPartNumber(flight))) return false;
        return matchesOptional(event.msnEsnApun, getFlightMsn(flight)) ||
          matchesOptional(event.msnEsnApun, getFlightRegistration(flight)) ||
          (flight.snList || []).includes(normalize(event.msnEsnApun));
      });
      const qualifyingAmount = toNumber(event.remaining) > 0
        ? toNumber(event.remaining)
        : Math.max(toNumber(event.cost) - toNumber(event.mrDrawdown), 0) || toNumber(event.cost);
      distributePool(
        eligibleFlights,
        "qualifyingSchMxEvents",
        qualifyingAmount,
        event.ccy,
        config.reportingCurrency,
        getAllocationBasis(config, "QUALIFYINGSCHMXEVENTS"),
        event.costRCCY
      );
    });
  });

  config.otherMx.forEach((row) => {
    if (!row.costPerMonth) return;
    const requiresAircraftIdentity = !row.acftRegn && !row.sn;
    const eligibleFlights = flights.filter((flight) => {
      const flightDate = getFlightDate(flight);
      if (requiresAircraftIdentity && !getFlightAircraftIdentityKey(flight)) return false;
      return matchesOtherMxRow(row, {
        flightDate,
        depStn: getFlightDep(flight),
        variant: getFlightVariant(flight),
        acftReg: getFlightRegistration(flight),
        pn: getFlightPartNumber(flight),
        msn: getFlightMsn(flight),
      });
    });
    const distributeMonthlyOtherMx = (row.acftRegn || row.sn)
      ? distributeMonthlyPoolByBasis
      : distributeMonthlyPoolByMonth;
    distributeMonthlyOtherMx(
      eligibleFlights,
      "otherMxExpenses",
      row.costPerMonth,
      row.ccy,
      config.reportingCurrency,
      row.basis || getAllocationBasis(config, "OTHERMXEXPENSES"),
      row.costRCCY,
      [],
      (monthDate, amount, monthFlights) => {
        const monthFactor = getExactExampleMonthlyFactor(monthDate, row.fromDate, row.toDate);
        const aircraftCount = row.acftRegn || row.sn
          ? 1
          : getOtherMxMonthlyAircraftCount(row, monthDate, monthFlights, config.fleet || []);
        return round2(amount * aircraftCount * monthFactor);
      }
    );
  });

  config.otherDoc.forEach((row) => {
    if (row.per !== "MONTH") return;
    const eligibleFlights = flights.filter((flight) => {
      const flightDate = getFlightDate(flight);
      if (!matchesOptional(row.sector, getFlightSector(flight))) return false;
      if (!matchesOptional(row.depStn, getFlightDep(flight))) return false;
      if (!matchesOptional(row.arrStn, getFlightArr(flight))) return false;
      if (!matchesOtherDocAircraft(row, { variant: getFlightVariant(flight), acftRegn: getFlightRegistration(flight) })) return false;
      return isWithinRange(flightDate, row.fromDate, row.toDate);
    });
    distributeMonthlyPoolByBasis(
      eligibleFlights,
      "otherDoc",
      row.cost,
      row.ccy,
      config.reportingCurrency,
      getAllocationBasis(config, "OTHERDOC"),
      row.costRCCY
    );
  });

  config.rotableChanges.forEach((row) => {
    const rowMonth = row.month || normalizeMonthKey(row.date);
    const eligibleFlights = flights.filter((flight) => {
      return matchesOptional(row.acftRegn, getFlightRegistration(flight)) &&
        (!rowMonth || getFlightMonthKey(flight) === rowMonth);
    });
    distributePool(
      eligibleFlights,
      "rotableChanges",
      row.cost,
      row.ccy,
      config.reportingCurrency,
      getAllocationBasis(config, "ROTABLECHANGES"),
      row.costRCCY
    );
  });
};

const applyCompatibilityAliases = (flight) => {
  flight.mrContribution = flight.maintenanceReserveContribution;
  flight.mrContributionCCY = flight.maintenanceReserveContributionCCY;
  flight.mrContributionRCCY = flight.maintenanceReserveContributionRCCY;
  flight.transitMx = flight.transitMaintenance;
  flight.otherMx = flight.otherMaintenance;
  flight.majorSchMx = flight.qualifyingSchMxEvents;
  flight.apuFuel = flight.apuFuelCost;
  flight.crewPositioning = flight.crewPositioningCost;
};

const applyTotals = (flight, reportingCurrency) => {
  const total = COST_FIELDS
    .filter((field) => field !== "totalCost")
    .reduce((sum, field) => sum + toNumber(flight[field]), 0);
  const totalRccy = COST_FIELDS
    .filter((field) => field !== "totalCost")
    .reduce((sum, field) => sum + toNumber(flight[`${field}RCCY`]), 0);
  flight.totalCost = round2(total);
  flight.totalCostCCY = reportingCurrency || "";
  flight.totalCostRCCY = round2(totalRccy);
};

const computeFlightCostsBatch = (inputFlights = [], rawConfig = {}) => {
  const normalized = rawConfig?.__normalized ? rawConfig : normalizeCostConfig(rawConfig);
  const config = { ...normalized, reserveUtilisation: buildReserveUtilisationContext(normalized) };

  const debugCosts = Boolean(rawConfig?.debugCosts || rawConfig?.debug);
  const flights = (inputFlights || []).map((flight) => {
    const next = initializeFlight(flight, config);
    next.__costFxRates = config.fxRates || [];
    if (debugCosts) {
      next.costDebug = {
        fuel: {},
        apu: {},
        maintenance: {},
        navigation: {},
        airport: {},
        otherDoc: {},
        missingLookups: [],
      };
    }
    return next;
  });

  flights.forEach((flight) => applySnContext(flight, config));
  enrichDirectCosts(flights, config);
  enrichAllocatedCosts(flights, config);
  flights.forEach((flight) => {
    // Direct and monthly Other Mx expense components are shown separately;
    // the existing total-cost buckets count each source amount once.
    for (const [field, source] of [["otherMxExpenses1", "otherMaintenance1"], ["otherMxExpenses2", "otherMaintenance2"], ["otherMxExpenses3", "otherMxExpenses"]]) {
      for (const suffix of ["", "CCY", "RCCY"]) flight[field + suffix] = flight[source + suffix] || (suffix === "CCY" ? "" : 0);
    }
    applyCompatibilityAliases(flight);
    applyTotals(flight, config.reportingCurrency);
    delete flight.__costFxRates;
  });

  return flights;
};

const computeFlightCosts = (flight, rawConfig = {}) => computeFlightCostsBatch([flight], rawConfig)[0];
const computeCategoryFlightCostsBatch = (flights = [], config = {}) => {
  const planned = flights.filter((row) => !row.category || row.category === "Planned");
  const computed = computeFlightCostsBatch(planned, config);
  const byRow = new Map(planned.map((row, index) => [row, computed[index]]));
  return flights.map((row) => byRow.get(row) || row);
};

module.exports = {
  normalizeCostConfig,
  normalizeAllocationTable,
  flattenFuelConsumRows,
  flattenFuelConsumIndexRows,
  flattenPlfEffectRows,
  flattenFuelPriceRows,
  normalizeApuUsage,
  normalizeOtherMx,
  normalizeOtherDoc,
  normalizeFleetRows,
  groupFuelConsumRows,
  groupFuelConsumIndexRows,
  groupPlfEffectRows,
  groupFuelPriceRows,
  normalizeTransitMx,
  normalizeAircraftOnwing,
  normalizeMaintenanceReserveSchedule,
  generateMaintenanceReserveSchedule,
  generateMaintenanceReserveScheduleWithContributions,
  normalizeNavMtowTiers,
  serializeNavigationCostRows,
  serializeAirportMtowCostRows,
  hydrateSchMxEvents,
  getFlightSnContext,
  getEscalationFactor,
  resolveMaintenanceReserveRate,
  resolveMaintenanceReserveMonthlyContribution,
  getLatestFlightForAircraft,
  getApuFuelPriceSourceFlight,
  computeFlightCostsBatch,
  computeCategoryFlightCostsBatch,
  computeFlightCosts,
};

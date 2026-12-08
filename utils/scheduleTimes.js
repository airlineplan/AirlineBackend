const moment = require("moment-timezone");
const { occurrenceDates } = require("./rotationDates");

const DAY = "YYYY-MM-DD";
const MINUTE = 60_000;
const normalizeStationCode = (value) => String(value ?? "").trim().toUpperCase();
const owns = (object, key) => Object.prototype.hasOwnProperty.call(object, key);

class ScheduleValidationError extends Error {
  constructor(message, field) {
    super(message);
    this.name = "ScheduleValidationError";
    this.field = field;
  }
}

function dateKey(value) {
  const formats = [DAY, "D-MMM-YYYY", "D/M/YYYY", "D-M-YYYY"];
  const parsed = value instanceof Date
    ? moment.utc(value)
    : moment.utc(String(value ?? "").trim(), [...formats, moment.ISO_8601], true);
  return parsed.isValid() ? parsed.format(DAY) : null;
}

function parseUtcOffset(value) {
  const text = String(value ?? "").trim();
  if (/^UTC$/i.test(text)) return 0;
  const match = /^UTC\s*([+-])\s*(\d{1,2})(?::([0-5]\d))?$/i.exec(text);
  if (!match) return null;
  const minutes = Number(match[2]) * 60 + Number(match[3] || 0);
  return minutes <= 840 ? (match[1] === "-" ? -minutes : minutes) : null;
}

function parseClock(value) {
  const match = /^([01]?\d|2[0-3]):([0-5]\d)$/.exec(String(value ?? "").trim());
  return match ? Number(match[1]) * 60 + Number(match[2]) : null;
}

function parseBlock(value) {
  const match = /^(\d{1,2}):([0-5]\d)$/.exec(String(value ?? "").trim());
  const minutes = match ? Number(match[1]) * 60 + Number(match[2]) : 0;
  return minutes > 0 && minutes < 1440 ? minutes : null;
}

function formatMinutes(minutes) {
  return `${String(Math.floor(minutes / 60)).padStart(2, "0")}:${String(minutes % 60).padStart(2, "0")}`;
}

function stationZone(station, code = station?.stationName, field) {
  if (!station) throw new ScheduleValidationError(`Station ${code} is missing from the station master.`, field);
  const invalid = () => new ScheduleValidationError(`Station ${code} has an invalid or missing time zone. Check the station master.`, field);
  const iana = String(station.ianaTimeZone ?? "").trim();
  if (iana) {
    const zone = moment.tz.zone(iana);
    if (!zone) throw invalid();
    return { iana: zone.name };
  }

  const standard = parseUtcOffset(station.stdtz);
  if (standard === null) throw invalid();
  const startText = String(station.nextDSTStart ?? "").trim();
  const endText = String(station.nextDSTEnd ?? "").trim();
  if (!startText && !endText) return { standard };
  const start = dateKey(startText);
  const end = dateKey(endText);
  const daylight = parseUtcOffset(station.dsttz);
  if (!start || !end || daylight === null) throw invalid();
  return { standard, daylight, start, end };
}

function offsetOnLocalDate(zone, day) {
  if (!zone.start) return zone.standard;
  const isDaylight = zone.start <= zone.end
    ? day >= zone.start && day <= zone.end
    : day >= zone.start || day <= zone.end;
  return isDaylight ? zone.daylight : zone.standard;
}

function stationLocalInstant(day, clock, zone) {
  const local = `${day} ${clock}`;
  const format = `${DAY} HH:mm`;
  if (zone.iana) {
    // Moment Timezone selects the earlier occurrence when the clock repeats.
    const instant = moment.tz(local, format, true, zone.iana);
    return instant.isValid() && instant.format(format) === local ? instant : null;
  }
  const instant = moment.utc(local, format, true);
  return instant.isValid() ? instant.utcOffset(offsetOnLocalDate(zone, day), true, true) : null;
}

function instantAtStation(utcMilliseconds, zone) {
  const utc = moment.utc(utcMilliseconds);
  if (zone.iana) return utc.tz(zone.iana);
  // Legacy data has inclusive local dates and no transition clock. Resolve
  // the date at the destination instant, including arrivals around midnight.
  if (zone.start) {
    const daylight = utc.clone().utcOffset(zone.daylight, false, true);
    if (offsetOnLocalDate(zone, daylight.format(DAY)) === zone.daylight) return daylight;
  }
  return utc.utcOffset(zone.standard, false, true);
}

function calculateOccurrence({ date, std, bt }, departureZone, arrivalZone) {
  const day = dateKey(date);
  const departureMinutes = parseClock(std);
  const blockMinutes = parseBlock(bt);
  if (!day) throw new ScheduleValidationError("Enter a valid operating date.", "effFromDt");
  if (departureMinutes === null) throw new ScheduleValidationError("Enter a valid STD in HH:MM.", "std");
  if (blockMinutes === null) throw new ScheduleValidationError("Enter a block duration from 00:01 to 23:59.", "bt");
  const departure = stationLocalInstant(day, formatMinutes(departureMinutes), departureZone);
  if (!departure) throw new ScheduleValidationError(`STD ${std} does not exist on ${day} in the departure time zone.`, "std");
  const departureUtc = departure.toDate();
  const arrivalUtc = new Date(departureUtc.getTime() + blockMinutes * MINUTE);
  const arrival = instantAtStation(arrivalUtc.getTime(), arrivalZone);
  const arrivalDate = arrival.format(DAY);
  return {
    sta: arrival.format("HH:mm"),
    arrivalDate,
    arrivalDayOffset: moment.utc(arrivalDate, DAY, true).diff(moment.utc(day, DAY, true), "days"),
    departureUtc,
    arrivalUtc,
  };
}

function planSchedule(schedule, departureZone, arrivalZone, submitted = {}, occurrenceLimit = 100_000) {
  const effFromDt = dateKey(schedule.effFromDt);
  const effToDt = dateKey(schedule.effToDt);
  if (!effFromDt || !effToDt || effFromDt > effToDt) {
    throw new ScheduleValidationError("Enter a valid effective date range.", "effToDt");
  }
  const dow = String(schedule.dow ?? "").trim();
  if (!/^[1-7]{1,7}$/.test(dow) || new Set(dow).size !== dow.length) {
    throw new ScheduleValidationError("Enter distinct operating days from 1 (Monday) to 7 (Sunday).", "dow");
  }
  const fullWeeks = Math.floor((moment.utc(effToDt).diff(moment.utc(effFromDt), "days") + 1) / 7);
  if (fullWeeks * dow.length > occurrenceLimit) {
    throw new ScheduleValidationError(`This schedule exceeds the flight limit of ${occurrenceLimit}.`, "effToDt");
  }
  const dates = occurrenceDates(effFromDt, effToDt, dow);
  if (dates.length > occurrenceLimit) {
    throw new ScheduleValidationError(`This schedule exceeds the flight limit of ${occurrenceLimit}.`, "effToDt");
  }
  if (!dates.length) throw new ScheduleValidationError("No selected operating days fall within the effective dates.", "dow");
  const occurrences = dates.map((date) => {
    const timing = calculateOccurrence({ date, std: schedule.std, bt: schedule.bt }, departureZone, arrivalZone);
    return { date, day: moment.utc(date).format("ddd"), ...timing };
  });
  const first = occurrences[0];
  if (owns(submitted, "sta") && submitted.sta !== undefined && submitted.sta !== null && submitted.sta !== "") {
    const supplied = parseClock(submitted.sta);
    if (supplied === null || formatMinutes(supplied) !== first.sta) {
      throw new ScheduleValidationError(`STA must be ${first.sta} on ${dateKey(first.date)} for the route, STD and block duration supplied.`, "sta");
    }
  }
  if (owns(submitted, "arrivalDayOffset") && submitted.arrivalDayOffset != null
      && (!/^-?\d+$/.test(String(submitted.arrivalDayOffset)) || Number(submitted.arrivalDayOffset) !== first.arrivalDayOffset)) {
    throw new ScheduleValidationError(`The calculated arrival day offset is ${first.arrivalDayOffset}.`, "arrivalDayOffset");
  }
  return { first, occurrences };
}

function scheduleTimingFields({ sta, arrivalDate, arrivalDayOffset, departureUtc, arrivalUtc }) {
  return { sta, arrivalDate, arrivalDayOffset, departureUtc, arrivalUtc };
}

module.exports = {
  ScheduleValidationError, calculateOccurrence, dateKey, formatMinutes, instantAtStation,
  normalizeStationCode, parseBlock, parseClock, parseUtcOffset, planSchedule,
  scheduleTimingFields, stationLocalInstant, stationZone,
};

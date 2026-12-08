const assert = require("node:assert/strict");
const { test } = require("node:test");
const { calculateOccurrence, planSchedule, stationZone } = require("../utils/scheduleTimes");
const { indexStations, prepareSchedule } = require("../services/plannedSchedule");
const { flightTrafficMetrics, summarizeTraffic } = require("../utils/trafficMetrics");
const { indexConnectionFlights, findConnectionsAtArrival } = require("../helper/createConnections");
const { repairGroup } = require("../scripts/repairPlannedArrivalTimes");

const fixed = {
  DEL: "UTC+05:30", BOM: "UTC+5:30", DXB: "UTC+04:00", SIN: "UTC+08:00", KTM: "UTC+05:45",
};
const fixedZone = (code) => stationZone({ stationName: code, stdtz: fixed[code] });
const ianaZone = (ianaTimeZone) => stationZone({ ianaTimeZone });
const cases = [
  ["A101", "DEL", "BOM", "08:30", "02:30", "11:00", 0],
  ["A102", "BOM", "DXB", "12:30", "03:30", "14:30", 0],
  ["A102", "BOM", "DXB", "12:30", "03:45", "14:45", 0],
  ["A103", "DXB", "BOM", "18:00", "03:20", "22:50", 0],
  ["B200", "DEL", "SIN", "09:00", "05:00", "16:30", 0],
  ["B201", "SIN", "BOM", "18:00", "04:30", "20:00", 0],
  ["Overnight domestic", "DEL", "BOM", "23:30", "02:30", "02:00", 1],
  ["Overnight international", "DEL", "SIN", "22:00", "05:00", "05:30", 1],
  ["Quarter-hour offset", "DEL", "KTM", "08:00", "01:00", "09:15", 0],
];

for (const [flight, dep, arr, std, bt, sta, offset] of cases) {
  test(`${flight} ${dep}–${arr} at ${std} with ${bt} block has STA ${sta}`, () => {
    const row = calculateOccurrence({ date: "2026-12-31", std, bt }, fixedZone(dep), fixedZone(arr));
    assert.equal(row.sta, sta);
    assert.equal(row.arrivalDayOffset, offset);
    assert.equal(row.arrivalDate, offset ? "2027-01-01" : "2026-12-31");
    const [hours, minutes] = bt.split(":").map(Number);
    assert.equal(row.arrivalUtc - row.departureUtc, (hours * 60 + minutes) * 60_000);
  });
}

test("the international date line can produce a previous-day arrival", () => {
  const result = calculateOccurrence({ date: "2026-01-01", std: "01:00", bt: "05:00" },
    ianaZone("Pacific/Auckland"), ianaZone("Pacific/Honolulu"));
  assert.equal(result.sta, "07:00");
  assert.equal(result.arrivalDate, "2025-12-31");
  assert.equal(result.arrivalDayOffset, -1);
});

test("IANA schedule expansion uses the actual operating date across a DST transition", () => {
  const result = planSchedule({
    effFromDt: "2026-03-07", effToDt: "2026-03-09", dow: "167", std: "08:00", bt: "07:00",
  }, ianaZone("America/New_York"), ianaZone("Europe/London"));
  assert.deepEqual(result.occurrences.map((row) => row.sta), ["20:00", "19:00", "19:00"]);
  assert.throws(() => calculateOccurrence({ date: "2026-03-08", std: "02:15", bt: "01:00" },
    ianaZone("America/New_York"), ianaZone("Europe/London")), /does not exist/);
  const repeated = calculateOccurrence({ date: "2026-11-01", std: "01:30", bt: "02:00" },
    ianaZone("America/New_York"), ianaZone("America/New_York"));
  assert.equal(repeated.departureUtc.toISOString(), "2026-11-01T05:30:00.000Z");
  assert.equal(repeated.sta, "02:30");
});

test("legacy date windows use the destination arrival date, including leap day", () => {
  const result = calculateOccurrence({ date: "2028-02-28", std: "23:55", bt: "00:10" },
    ianaZone("Etc/UTC"), stationZone({ stdtz: "UTC", dsttz: "UTC+1:00", nextDSTStart: "2028-02-29", nextDSTEnd: "2028-03-01" }));
  assert.equal(result.arrivalDate, "2028-02-29");
  assert.equal(result.sta, "01:05");
});

const base = {
  _id: "network", flight: "B200", variant: "737-8", depStn: "DEL", arrStn: "SIN",
  std: "09:00", bt: "05:00", effFromDt: "2026-11-01", effToDt: "2026-11-02", dow: "1",
};
const stations = indexStations(Object.entries(fixed).map(([stationName, stdtz]) => ({ stationName, stdtz })));

test("validation rejects bad station, missing zone, clocks, dates, operating days and conflicting STA", () => {
  for (const [patch, message] of [
    [{ arrStn: "XXX" }, /missing from the station master/],
    [{ std: "24:00" }, /valid STD/],
    [{ bt: "00:00" }, /block duration/],
    [{ bt: "03:60" }, /block duration/],
    [{ effFromDt: "2026-02-30" }, /valid effective date/],
    [{ effToDt: "2026-10-01" }, /valid effective date/],
    [{ dow: "11" }, /distinct operating days/],
    [{ dow: "8" }, /distinct operating days/],
    [{ dow: "2" }, /No selected operating days/],
    [{ variant: "" }, /variant/],
  ]) assert.throws(() => prepareSchedule({ ...base, ...patch }, stations), message);
  assert.throws(() => prepareSchedule(base, stations, { sta: "14:00" }), /16:30 on 2026-11-02/);
  assert.throws(() => prepareSchedule(base, stations, { arrivalDayOffset: -1 }), /offset is 0/);
  assert.throws(() => stationZone({ stationName: "DEL" }), /missing time zone/);
  assert.throws(() => stationZone({ stdtz: "UTC+15:30" }), /invalid/);
  assert.throws(() => stationZone({ ianaTimeZone: "Invalid/Station", stdtz: "UTC" }), /invalid/);
  assert.equal(prepareSchedule({ ...base, depStn: " del " }, stations).fields.sta, "16:30");
});

test("traffic uses per-flight whole planned pax, authoritative actual pax, and independent weighted ratios", () => {
  const short = { seats: 186, paxLF: 90, dist: 500, arrStn: "BOM", depStn: "DEL" };
  const long = { seats: 180, pax: 172, revenuePax: 171, dist: 4250, arrStn: "SIN", depStn: "BOM" };
  const totals = summarizeTraffic([...Array(5).fill(short), long]);
  assert.equal(totals.pax, 5 * 167 + 172);
  assert.equal(totals.seats, 5 * 186 + 180);
  assert.equal(totals.sumOfask, 5 * 186 * 500 + 180 * 4250);
  assert.equal(totals.sumOfrsk, 5 * 167 * 500 + 171 * 4250);
  assert.equal(totals.paxSF, totals.pax / totals.seats * 100);
  assert.equal(totals.paxLF, totals.sumOfrsk / totals.sumOfask * 100);
  assert.notEqual(totals.paxSF, totals.paxLF);
  assert.equal(totals.destinations, 3);
  assert.equal(flightTrafficMetrics({ ...short, category: "Actual", pax: 163 }).pax, 163);
  assert.equal(flightTrafficMetrics({ ...short, pax: 0 }).pax, 0);
  assert.equal(summarizeTraffic([{ ...short, dist: 0 }, long]).paxLF, null);
  assert.equal(flightTrafficMetrics({ seats: 100, pax: 80, dist: null, rsk: 999 }).rsk, null);
  assert.equal(summarizeTraffic([]).paxSF, null);
});

test("connection matching uses elapsed UTC minutes and the configured traffic pairing", () => {
  const outbound = {
    _id: "in", depStn: "DEL", arrStn: "SIN", std: "22:00", bt: "05:00", date: "2026-12-31", domIntl: "intl",
  };
  const connection = { _id: "out", depStn: "SIN", arrStn: "KTM", std: "06:45", bt: "05:00", date: "2027-01-01", domIntl: "dom" };
  const localStations = new Map(stations);
  localStations.set("SIN", { ...stations.get("SIN"), inDMinCT: "01:00", inDMaxCT: "02:00", ddMinCT: "03:00", ddMaxCT: "04:00" });
  const index = indexConnectionFlights([outbound, connection, { ...connection, _id: "early", std: "06:15" }], localStations);
  assert.deepEqual(findConnectionsAtArrival(index.scheduledFlights[0], index.flightsByStation), ["out"]);
});

test("repair audit distinguishes the unadjusted signature from independent STA overrides", () => {
  const correct = { ...base, sta: "14:00" };
  const sectors = [{ _id: "sector", sta: "14:00" }];
  const flights = [{ ...correct, _id: "instance", date: "2026-11-02" }];
  const proposed = repairGroup(correct, sectors, flights, stations);
  assert.equal(proposed.status, "eligible");
  assert.deepEqual(proposed.changes.map((row) => row.after.sta), ["16:30", "16:30", "16:30"]);
  const manual = repairGroup({ ...correct, sta: "15:20" }, sectors, flights, stations);
  assert.equal(manual.status, "review-required");
});

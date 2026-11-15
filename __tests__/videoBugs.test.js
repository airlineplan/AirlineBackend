const assert = require("node:assert/strict");
const { before, after, beforeEach, test } = require("node:test");
const { PassThrough } = require("node:stream");
const mongoose = require("mongoose");
const ExcelJS = require("exceljs");
const Flight = require("../model/flight");
const Fleet = require("../model/fleet");
const Sector = require("../model/sectorSchema");
const Assignment = require("../model/assignment");
const Reset = require("../model/maintenanceReset");
const Setting = require("../model/engineOperatingSettingSchema");
const CostConfig = require("../model/costConfigSchema");
const { importActuals } = require("../services/actualsService");
const { parseActualRows } = require("../utils/actualsFormat");
const { generateMaintenanceReserveScheduleWithContributions, computeFlightCostsBatch } = require("../utils/costLogic");
const { loadSeverityContext } = require("../services/maintenanceReserveRecalculation");
const assignments = require("../controller/assignmentController");
const maintenance = require("../controller/maintenanceController");
const engineSettings = require("../controller/engineOperatingController");
const dataController = require("../controller/dataController");
const masterController = require("../controller/masterController");
const { startMongoTestServer } = require("./helpers/mongoTestServer");
const fixture = require("./fixtures/actuals/nov-dec-2026.json");

const USER = "65f000000000000000000011";
const OTHER = "65f000000000000000000012";
const date = value => new Date(`${value}T00:00:00.000Z`);
const response = () => ({ statusCode: 200, status(code) { this.statusCode = code; return this; }, json(body) { this.body = body; return this; } });
let close;
before(async () => { close = await startMongoTestServer({ replicaSet: true }); });
after(async () => { if (close) await close(); });
beforeEach(async () => { await Promise.all(Object.values(mongoose.connection.collections).map(collection => collection.deleteMany({}))); });

async function seedAircraft() {
  await Fleet.create({ userId: USER, category: "Aircraft", type: "A320", variant: "A320", sn: "5000", regn: "VT-ABC", entry: date("2026-10-26"), exit: date("2027-01-06") });
  await Sector.collection.insertOne({ userId: USER, sector1: "DEL", sector2: "BOM", variant: "A320", gcd: "1382" });
}

test("recorded workbook imports 23 flights, reports five blank registrations and preserves off-plan identities", async () => {
  await seedAircraft();
  const result = await importActuals({ userId: USER, rawRows: fixture.rows });
  assert.equal(result.flights, 23);
  assert.equal(result.inserted, 46);
  assert.deepEqual(result.rejected.map(row => row.rowNumber), [25, 26, 27, 28, 29]);
  assert.ok(result.rejected.every(row => row.reasons.some(reason => /ACFT is blank/.test(reason))));
  assert.equal(result.warnings.length, 2);
  const actuals = await Flight.find({ userId: USER, category: "Actual" }).lean();
  for (const [month, expected] of [["2026-11", [17, 2810, 3883420, 40243.84, 20564.16]], ["2026-12", [6, 974, 939760, 9964.22, 7089.66]]]) {
    const flights = actuals.filter(row => row.date.toISOString().startsWith(month));
    assert.equal(flights.length, expected[0]);
    for (const [index, field] of ["pax", "rsk", "cargoAtk", "cargoRtk"].entries()) {
      assert.ok(Math.abs(flights.reduce((sum, row) => sum + (row[field] || 0), 0) - expected[index + 1]) < 1e-6, `${month} ${field}`);
    }
  }
  const offPlan = actuals.filter(row => row.flight === "Z200");
  assert.ok(offPlan.every(row => row.aircraft.registration === "VT-DEF" && row.dist === null && row.rsk === null));
  assert.ok(offPlan.every(row => row.importWarnings.length === 2));

  const weekly = response();
  await assignments.getWeeklyAssignments({ user: { id: USER }, query: { weekEnding: "2026-12-20" } }, weekly);
  assert.deepEqual(weekly.body.data.map(row => row.date.toISOString().slice(0, 10)), ["2026-12-18", "2026-12-19", "2026-12-20"]);
  const nextWeek = response();
  await assignments.getWeeklyAssignments({ user: { id: USER }, query: { weekEnding: "2026-12-27" } }, nextWeek);
  assert.equal(nextWeek.body.data[0].date.toISOString().slice(0, 10), "2026-12-21");

  const weeks = response();
  await masterController.getMasterWeeks({ user: { id: USER } }, weeks);
  assert.ok(weeks.body.weeks.includes("2026-12-27"));
  const view = response();
  await dataController.getViewData({ user: { id: USER }, query: { mode: "Station", station: "MAA", category: "Actual", weekStart: "2026-11-30", viewTimezone: "UTC+0:00" } }, view);
  assert.deepEqual(view.body.stations, ["BOM", "MAA"]);
  assert.equal(view.body.rows[0].flights.length, 2);
});

test("FLGTs Excel export retains cargo decimals, registration and unavailable distance", async () => {
  await seedAircraft();
  await importActuals({ userId: USER, rawRows: fixture.rows });
  await Flight.updateMany({ userId: USER, category: "Actual", flight: "Z200" }, {
    $set: { dist: 0, ask: 0, rsk: 0, cargoAtk: 0, cargoRtk: 0 }, $unset: { importWarnings: 1 },
  });
  const stream = new PassThrough();
  const chunks = [];
  stream.on("data", chunk => chunks.push(chunk));
  stream.setHeader = () => {};
  await dataController.downloadExpenses({ user: { id: USER }, query: { category: "Actual" } }, stream);
  const workbook = new ExcelJS.Workbook();
  await workbook.xlsx.load(Buffer.concat(chunks));
  const sheet = workbook.worksheets[0];
  const keys = new Map();
  sheet.getRow(1).eachCell((cell, index) => keys.set(cell.value, index));
  assert.ok(keys.has("ATD(LT)."));
  assert.ok(keys.has("ATA(LT)"));
  const rows = sheet.getRows(2, sheet.rowCount - 1);
  const total = header => rows.reduce((sum, row) => sum + (Number(row.getCell(keys.get(header)).value) || 0), 0);
  assert.ok(Math.abs(total("Cargo ATK") - 50208.06) < 1e-6);
  assert.ok(Math.abs(total("Cargo RTK") - 27653.82) < 1e-6);
  const offPlan = rows.filter(row => row.getCell(keys.get("Flight #.")).value === "Z200");
  assert.ok(offPlan.every(row => row.getCell(keys.get("ACFT")).value === "VT-DEF"));
  assert.ok(offPlan.every(row => row.getCell(keys.get("Dist")).value === null));
});

test("unknown, known off-plan and out-of-fleet registrations have distinct import warnings", async () => {
  await seedAircraft();
  const outside = { ...fixture.rows[0], Date: "2027-01-07" };
  const result = await importActuals({ userId: USER, rawRows: [fixture.rows[0], outside, fixture.rows[17]] });
  assert.equal(result.flights, 3);
  assert.ok(result.warnings.find(row => row.date === "2027-01-07").reasons.some(reason => /outside its Fleet/.test(reason)));
  assert.ok(result.warnings.find(row => row.flight === "Z200").reasons.some(reason => /not registered/.test(reason)));
  const known = await Flight.findOne({ userId: USER, category: "Actual", date: date("2026-11-06") }).lean();
  assert.equal(known.variant, "A320");
  assert.equal(known.dist, 1382);
  assert.deepEqual(known.importWarnings, []);
  assert.equal(parseActualRows([{ ...fixture.rows[0], __rowNum__: 49, ACFT: "" }])[0].rowNumber, 50);
});

test("month-end CTD and reserve pricing retain the last in-service settings after early exit", async () => {
  await seedAircraft();
  await Fleet.create({ userId: USER, category: "Engine", type: "CFM56", variant: "5B4", sn: "783021", entry: date("2026-11-01"), exit: date("2026-12-06") });
  await Setting.insertMany([...["condition", "thrust", "derate"].map((metric, index) => ({ userId: USER, esn: "783021", metric, value: ["Severe", 32, 10][index], effectiveDate: date("2026-11-01") }))]);
  const flights = [1, 3, 5].map(day => ({ userId: USER, date: date(`2026-12-0${day}`), flight: `Z${day}`, fh: 1.7, eng1Esn: "783021", aircraft: { registration: "VT-ABC", msn: 5000 } }));
  flights.push({ ...flights[0], date: date("2026-12-09"), flight: "AFTER-EXIT", fh: 9 });
  await Flight.insertMany(flights);
  const settings = response();
  await engineSettings.get({ user: { id: USER }, query: { periodicity: "monthly" } }, settings);
  assert.deepEqual(settings.body.dates, ["2026-12-31"]);
  assert.equal(settings.body.rows[0].values.condition["2026-12-31"], "Severe");
  const config = { leasedReserve: [{ mrAccId: "1", sn: "783021", setRateType: "SM", driver: "FH", asOnDate: "2026-11-01", endDate: "2027-01-01", annualEscalation: 3, anniversaryDate: "2027-01-01" }] };
  const context = await loadSeverityContext(USER, config, flights);
  context.severityMatrices = { "1": { columns: [{ condition: "Severe", thrust: 32, derate: 10 }], rows: [{ hc: 1.5, rates: [200] }, { hc: 2, rates: [300] }] } };
  const schedule = generateMaintenanceReserveScheduleWithContributions(config.leasedReserve, [], flights, context);
  const december = schedule.find(row => row.date === "2027-01-01");
  assert.ok(Math.abs(december.driverValue - 5.1) < 1e-9);
  assert.equal(december.rate, 257.5);
  assert.equal(december.contribution, 1313.25);
  assert.equal(december.smDetail.baseRate, 250);
  assert.equal(december.smDetail.escalationFactor, 1.03);
  assert.equal(december.smDetail.effectiveDate, "2026-12-06");
  const priced = computeFlightCostsBatch(flights, { ...config, maintenanceReserveSchedule: schedule });
  assert.equal(priced.find(row => row.flight === "AFTER-EXIT").maintenanceReserveContribution, 0);
  assert.equal(priced.reduce((sum, row) => sum + row.maintenanceReserveContribution, 0), 1313.25);
  const missing = generateMaintenanceReserveScheduleWithContributions(config.leasedReserve, [], flights, { ctdByEsn: context.ctdByEsn })
    .find(row => row.date === "2027-01-01");
  assert.match(missing.smDetail.warning, /Matrix is missing/);
  const isolated = response();
  await engineSettings.get({ user: { id: OTHER }, query: { periodicity: "monthly" } }, isolated);
  assert.deepEqual(isolated.body.rows, []);
});

test("reserve schedule prices exact FH and reconciles to flight cost before FX display rounding", () => {
  const setting = { mrAccId: "3", acftRegn: "VT-ABC", asOnDate: "2026-11-01", endDate: "2026-12-01", driver: "FH", setRate: 130, ccy: "SAR" };
  const flights = [1, 2, 3].map((day, index) => ({ date: `2026-11-0${day}`, aircraft: { registration: "VT-ABC" }, fh: [163, 162, 163][index] / 60 }));
  const schedule = generateMaintenanceReserveScheduleWithContributions([setting], [], flights);
  const november = schedule.find(row => row.date === "2026-12-01");
  assert.ok(Math.abs(november.driverValue - 488 / 60) < 1e-9);
  assert.equal(november.contribution, 1057.34);
  const costs = computeFlightCostsBatch(flights, { leasedReserve: [setting], maintenanceReserveSchedule: schedule, reportingCurrency: "INR", fxRates: [{ pair: "SAR/INR", dateKey: "2026-11-01", rate: 24.97 }] });
  assert.ok(Math.abs(costs.reduce((sum, row) => sum + row.maintenanceReserveContribution, 0) - november.contribution) < 1e-6);
  assert.ok(Math.abs(costs.reduce((sum, row) => sum + row.maintenanceReserveContributionRCCY, 0) - november.contribution * 24.97) < 0.02);
});

test("maintenance as-of keeps part identities with unavailable counters before their first baseline", async () => {
  await seedAircraft();
  await Flight.create({ userId: USER, date: date("2026-11-01"), flight: "Z100" });
  await Flight.create({ userId: USER, date: date("2026-11-30"), flight: "Z100" });
  await Reset.insertMany([{ userId: USER, date: date("2026-11-14"), msnEsn: "783021", pn: "IJK", snBn: "111", tsn: 300, csn: 200 }, { userId: USER, date: date("2026-11-18"), msnEsn: "", pn: "IJK", snBn: "112", tsn: 600, csn: 500 }]);
  for (const day of [13, 14, 17, 18, 23]) {
    const result = response();
    await maintenance.getMaintenanceDashboard({ user: { id: USER }, query: { date: `2026-11-${day}` } }, result);
    assert.equal(result.statusCode, 200);
    const parts = new Map(result.body.data.maintenanceData.map(row => [row.snBn, row]));
    assert.equal(parts.size, 2);
    for (const [sn, first, hours] of [["111", 14, 300], ["112", 18, 600]]) {
      assert.equal(parts.get(sn).baselineAvailable, day >= first);
      if (day < first) assert.equal(parts.get(sn).tsn, "");
      if (day === first) assert.equal(parts.get(sn).tsn, hours);
    }
  }
});

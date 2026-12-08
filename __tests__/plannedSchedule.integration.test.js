const assert = require("node:assert/strict");
const { before, after, test } = require("node:test");
const Excel = require("exceljs");
const mongoose = require("mongoose");
const XLSX = require("xlsx");
const Data = require("../model/dataSchema");
const Flight = require("../model/flight");
const Sector = require("../model/sectorSchema");
const { buildPlannedFlight, loadStations, prepareSchedule, writePlannedFlights } = require("../services/plannedSchedule");
const { applyChanges, repairGroup } = require("../scripts/repairPlannedArrivalTimes");
const { flight, setFlightCapacity, startScheduleTestApp } = require("./helpers/scheduleTestApp");

let app;
before(async () => { app = await startScheduleTestApp(); });
after(async () => { await app?.close(); });

test("create, reopen, validate and update an international flight through the production API", async () => {
  const mismatch = await app.request("/add-Data", "POST", { ...flight, sta: "14:00" });
  assert.equal(mismatch.status, 400);
  assert.match((await mismatch.json()).message, /16:30/);
  assert.equal(await Data.countDocuments({ userId: app.userId }), 0);
  const missingZone = await app.request("/schedule/preview", "POST", { ...flight, arrStn: "XXX" });
  assert.equal(missingZone.status, 400);
  assert.match((await missingZone.json()).message, /missing time zone/);

  const preview = await (await app.request("/schedule/preview", "POST", flight)).json();
  assert.equal(preview.sta, "16:30");
  assert.equal(preview.operatingDate, "2026-11-02");
  const saved = await app.request("/add-Data", "POST", { ...flight, timeZone: "Pacific/Honolulu", sta: preview.sta });
  const savedBody = await saved.json();
  assert.equal(saved.status, 201, JSON.stringify(savedBody));
  const { _id } = savedBody.data;
  const reopen = async () => (await app.request(`/products/${_id}`)).json();
  assert.equal((await reopen()).sta, "16:30");
  assert.equal((await reopen()).effFromDt, "2026-11-01T00:00:00.000Z");
  const duplicate = await app.request("/add-Data", "POST", { ...flight, sta: "16:30" });
  assert.equal(duplicate.status, 409);
  const before = await Flight.find({ networkId: _id }).sort("date").lean();
  assert.equal(before.length, 10);
  assert.ok(before.every((row) => row.sta === "16:30" && row.arrivalDayOffset === 0));

  await setFlightCapacity(app.userId, flight.flight, { paxCapacity: "186", paxLF: "90", gcd: "4150", acftType: "737-8" });
  const invalidUpdate = await app.request(`/update-data/${_id}`, "PUT", { bt: "05:30", sta: "16:30" });
  assert.equal(invalidUpdate.status, 400);
  assert.equal((await reopen()).bt, "05:00");
  const edit = await app.request(`/update-data/${_id}`, "PUT", {
    bt: "05:30", std: "22:00", arrStn: "BOM", depStn: "DXB", variant: "737-9",
    arrivalDayOffset: 1,
  });
  const editBody = await edit.json();
  assert.equal(edit.status, 200, JSON.stringify(editBody));
  assert.equal((await reopen()).sta, "05:00");
  const after = await Flight.find({ networkId: _id }).sort("date").lean();
  assert.deepEqual(after.map((row) => String(row._id)), before.map((row) => String(row._id)));
  assert.ok(after.every((row) => row.sta === "05:00" && row.arrivalDayOffset === 1 && row.variant === "737-9"));

  await setFlightCapacity(app.userId, flight.flight, { paxCapacity: "190", paxLF: "95", gcd: "2000", acftType: "737-9" });
  const configured = await Flight.findOne({ networkId: _id }).lean();
  assert.equal(configured.seats, 190);
  assert.equal(configured.pax, 180);
  assert.equal(configured.rsk, 360000);
  const doc = await reopen();
  const plan = prepareSchedule(doc, await loadStations(app.userId));
  const generated = plan.occurrences.map((row) => buildPlannedFlight(doc, row, plan.hours));
  await writePlannedFlights(generated);
  await writePlannedFlights(generated);
  assert.equal(await Flight.countDocuments({ networkId: _id }), 10);
});

test("rotation ground time shifts the next leg to the correct operating date", async () => {
  const first = {
    rotationNumber: "83", depNumber: 1, flightNumber: "R100", depStn: "DEL", arrStn: "SIN",
    variant: "737-8", std: "22:00", bt: "05:00", gt: "01:15", dow: "1", domIntl: "intl",
    effFromDate: "2026-11-02", effToDate: "2026-11-09",
  };
  const initial = await app.request("/addRotationDetailsFlgtChange", "POST", first);
  const { data: firstDetail } = await initial.json();
  assert.equal(initial.status, 200);
  assert.equal(firstDetail.sta, "05:30");
  assert.equal(firstDetail.nextDepartureLocal, "06:45");
  const second = { ...first, depNumber: 2, flightNumber: "R101", depStn: "SIN", arrStn: "BOM", std: "07:00", bt: "04:30" };
  const preview = await (await app.request("/schedule/preview", "POST", second)).json();
  assert.equal(preview.operatingDate, "2026-11-03");
  assert.equal(preview.sta, "09:00");
  const response = await app.request("/addRotationDetailsFlgtChange", "POST", second);
  assert.equal(response.status, 200, await response.text());
  const rows = await Flight.find({ userId: app.userId, flight: "R101" }).sort("date").lean();
  assert.deepEqual(rows.map((row) => row.date.toISOString().slice(0, 10)), ["2026-11-03", "2026-11-10"]);
});

test("schedule workbook import calculates per-date arrival, reports bad rows and skips an identical reupload", async () => {
  process.env.MONGO_URI = `mongodb://127.0.0.1:${mongoose.connection.port}/${mongoose.connection.name}?directConnection=true`;
  const good = { "Flight #": "W100", "Dep Stn": "JFK", "Arr Stn": "LHR", Variant: "787-8",
    STD: "08:00", BT: "07:00", "Eff from Dt": "2026-03-07", "Eff to Dt": "2026-03-09", DoW: "167",
    "Pax Capacity": 186, "Pax SF%": 90, GCD: 5540, "Dom / INTL": "Intl" };
  const workbook = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(workbook, XLSX.utils.json_to_sheet([good, { ...good, "Flight #": "W101", "Arr Stn": "XXX" }]));
  const buffer = XLSX.write(workbook, { type: "buffer", bookType: "xlsx" });
  async function upload() {
    const form = new FormData();
    form.append("file", new Blob([buffer]), "schedule.xlsx");
    const start = await fetch(app.baseURL + "/importUser", { method: "POST", headers: { "x-access-token": app.token }, body: form });
    assert.equal(start.status, 200);
    const { jobId } = await start.json();
    const end = Date.now() + 10000;
    while (Date.now() < end) {
      const job = await (await app.request(`/importUser/${jobId}`)).json();
      if (job.status !== "processing") return job;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.fail("Schedule import did not finish.");
  }
  const first = await upload();
  assert.equal(first.status, "completed", first.error);
  assert.equal(first.successRows, 1);
  assert.equal(first.failedRows, 1);
  assert.match(first.error, /XXX.*time zone/);
  const rows = await Flight.find({ userId: app.userId, flight: "W100" }).sort("date").lean();
  assert.deepEqual(rows.map((row) => row.sta), ["20:00", "19:00", "19:00"]);
  assert.ok(rows.every((row) => row.pax === 167 && row.rsk === 167 * 5540));
  const repeat = await upload();
  assert.equal(repeat.status, "completed", repeat.error);
  assert.equal(repeat.successRows, 0);
  assert.match(repeat.error, /Schedule already exists/);
  assert.equal(await Flight.countDocuments({ userId: app.userId, flight: "W100" }), 3);
});

test("weekly, monthly, quarterly and annual reports reconcile with the generated My-Product workbook", async () => {
  const routes = [
    { ...flight, flight: "T100", effFromDt: "2026-10-31", effToDt: "2026-11-08", dow: "67", arrStn: "BOM", bt: "02:30", domINTL: "dom", seats: "186", factor: "90", km: "1100" },
    { ...flight, flight: "T101", effFromDt: "2026-11-01", effToDt: "2026-11-15", dow: "7", seats: "180", factor: "95", km: "4150" },
  ];
  for (const { seats, factor, km, ...row } of routes) {
    const response = await app.request("/add-Data", "POST", { ...row, userTag1: "reconcile" });
    assert.equal(response.status, 201, await response.text());
    await setFlightCapacity(app.userId, row.flight, { paxCapacity: seats, paxLF: factor, gcd: km });
  }
  const response = await app.request("/downloadFLGTs");
  assert.equal(response.status, 200);
  const workbook = new Excel.Workbook();
  await workbook.xlsx.load(Buffer.from(await response.arrayBuffer()));
  const sheet = workbook.getWorksheet("My-Product");
  const headers = sheet.getRow(1).values;
  const col = (name) => headers.indexOf(name);
  const rows = sheet.getRows(2, sheet.rowCount - 1).filter((row) => row.getCell(col("User Tag 1")).value === "reconcile");
  assert.equal(rows.length, 7);
  const sin = rows.find((row) => row.getCell(col("Flight #.")).value === "T101");
  assert.equal(sin.getCell(col("STA(LT)")).value, "16:30");
  assert.equal(sin.getCell(col("Arrival day offset")).value, 0);

  for (const periodicity of ["weekly", "monthly", "quarterly", "annually"]) {
    const report = await (await app.request(`/dashboard?periodicity=${periodicity}&userTag1=reconcile&fromDate=2026-10-31&toDate=2026-11-15`)).json();
    assert.ok(report.periods.length, periodicity);
    for (const [field, column] of [["departures", null], ["pax", "Pax"], ["seats", "Seats."], ["sumOfask", "ASK"], ["sumOfrsk", "RSK"]]) {
      const dashboard = report.periods.reduce((total, period) => total + period.data[field], 0);
      const exportValue = column ? rows.reduce((total, row) => total + row.getCell(col(column)).value, 0) : rows.length;
      assert.equal(dashboard, exportValue, `${periodicity} ${field}`);
    }
    for (const { data } of report.periods.filter((period) => period.data.departures)) {
      assert.equal(data.paxSF, data.pax / data.seats * 100);
      assert.equal(data.paxLF, data.sumOfrsk / data.sumOfask * 100);
    }
    if (periodicity === "monthly") assert.deepEqual(report.periods.map((period) => period.data.departures), [1, 6]);
  }
});

test("repair apply and rollback are idempotent and preserve unrelated and nonplanned data", async () => {
  const original = { ...flight, flight: "OLD01", userId: app.userId, sta: "14:00", dow: "7", effToDt: "2026-11-01" };
  const date = new Date("2026-11-01");
  const { insertedId } = await Data.collection.insertOne({ ...original, effFromDt: date, effToDt: date, remarks1: "keep" });
  const id = String(insertedId);
  const { insertedId: sectorId } = await Sector.collection.insertOne({ networkId: id, userId: app.userId, sta: original.sta });
  const { insertedId: flightId } = await Flight.collection.insertOne({
    networkId: id, userId: app.userId, flight: original.flight, depStn: "DEL", arrStn: "SIN", std: "09:00", bt: "05:00",
    date, sta: original.sta, pax: 167.4, category: "Planned",
  });
  const { insertedId: actualId } = await Flight.collection.insertOne({
    userId: app.userId, date, flight: original.flight, sta: "15:30", category: "Actual",
  });
  const plan = repairGroup(await Data.findById(id).lean(), [await Sector.findById(sectorId).lean()],
    [await Flight.findById(flightId).lean()], await loadStations(app.userId));
  assert.equal(plan.status, "eligible");
  for (let run = 0; run < 2; run++) await applyChanges(app.userId, [plan]);
  assert.equal((await Data.findById(id).lean()).sta, "16:30");
  assert.equal((await Data.findById(id).lean()).remarks1, "keep");
  assert.equal((await Flight.findById(flightId).lean()).pax, 167.4);
  assert.equal((await Flight.collection.findOne({ _id: actualId })).sta, "15:30");
  for (let run = 0; run < 2; run++) await applyChanges(app.userId, [plan], true);
  assert.equal((await Data.findById(id).lean()).sta, "14:00");
  assert.equal((await Flight.findById(flightId).lean()).arrivalUtc, undefined);
});

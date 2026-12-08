const assert = require("node:assert/strict");
const { test } = require("node:test");
const { startScheduleTestApp } = require("./helpers/scheduleTestApp");
const Assignment = require("../model/assignment");
const Fleet = require("../model/fleet");
const Flight = require("../model/flight");
const GroundDay = require("../model/groundDay");
const Calendar = require("../model/maintenanceCalendarSchema");
const Reset = require("../model/maintenanceReset");
const Movement = require("../model/rotableMovementSchema");
const UtilisationAssumption = require("../model/utilisationAssumptionSchema");

const date = day => `2026-11-${String(day).padStart(2, "0")}`;

test("as-of status reconstructs supported lifetime counters and preserves dated baselines", async () => {
  const app = await startScheduleTestApp();
  try {
    const { userId } = app;
    const host = msn => ({ msn, registration: `VT-${msn}` });
    const flight = (day, msn, number, fh, category = "Actual") => ({
      userId, date: date(day), aircraft: host(msn), flight: number, fh, category
    });
    const reset = (msnEsn, extra = {}) => ({
      userId, date: date(5), msnEsn: String(msnEsn), pn: "A320", snBn: String(msnEsn),
      tsn: 100, csn: 50, dsn: 20, tsoTsr: 23, timeMetric: "FH", ...extra
    });
    await Promise.all([
      Fleet.insertMany([5001, 5002, 5003, 5004, 5005, 5006, 5007].map(msn => ({
        userId, sn: String(msn), regn: host(msn).registration, category: "Aircraft", type: "A320"
      }))),
      Reset.insertMany([
        reset(5001), reset(5002), reset(5003), reset(5004), reset(5005), reset(5006), reset(5007),
        reset(5002, { msnEsn: "", pn: "GEAR", snBn: "GEAR-01", tsn: 60, csn: 25, dsn: 8 }),
        reset(5001, { pn: "GEAR", snBn: "GEAR-02" }),
      ]),
      Movement.insertMany([
        { userId, date: date(2), msn: "5001", pn: "GEAR", installedSN: "GEAR-01" },
        { userId, date: date(3), msn: "5001", pn: "GEAR", removedSN: "GEAR-01" },
        { userId, date: date(3), msn: "5002", pn: "GEAR", installedSN: "GEAR-01" },
        { userId, date: date(4), msn: "5002", pn: "GEAR", removedSN: "GEAR-01" },
        { userId, date: date(3), msn: "5001", pn: "GEAR", installedSN: "GEAR-02" },
      ]),
      Flight.insertMany([
        flight(1, 5001, "F01", 0),
        flight(3, 5001, "F03-P", 30, "Planned"), flight(3, 5001, "F03", 2), flight(3, 5001, "F03", 2),
        flight(4, 5001, "F04-P", 25, "Planned"), flight(4, 5002, "G04", 5),
        flight(5, 5001, "F05", 3), flight(5, 5002, "G05", 9),
        flight(5, 5003, "NO-FH"), flight(5, 5005, "EVENT-FLIGHT", 0),
        ...[3, 4, 5].map(day => flight(day, 5006, `PROJECTED-${day}`, 1, "Planned")),
        flight(6, 5001, "F06", 4), flight(8, 5001, "F08", 2), flight(9, 5001, "F09", 5)
      ]),
      Assignment.insertMany([
        { date: date(5), flightNumber: "F05", metrics: { flightHours: 3, cycles: 2 } },
        { date: date(6), flightNumber: "F06", metrics: { flightHours: 4, cycles: 1 } },
        { date: date(9), flightNumber: "F09", metrics: { flightHours: 5, cycles: 1 } },
      ].map(row => ({ ...row, userId, aircraft: host(5001), source: "ACTUALS" }))),
      GroundDay.insertMany([
        { date: date(4), msn: "5001" },
        ...[3, 4].flatMap(day => ["5003", "5005"].map(msn => ({ date: date(day), msn }))),
        ...[3, 4, 5].map(day => ({ date: date(day), msn: "5007" })),
      ].map(row => ({ ...row, userId }))),
      Calendar.create({ userId, calMsn: "5005", calPn: "A320", snBn: "5005", schEvent: "OH", lastOccurre: date(4) }),
      UtilisationAssumption.create({ userId, msn: "5004", fromDate: date(3), toDate: date(5), hours: 12, cycles: 8 }),
    ]);

    const read = async (day, msn) => {
      const response = await app.request(`/maintenance/dashboard?date=${date(day)}${msn ? `&msnEsn=${msn}` : ""}`);
      assert.equal(response.status, 200, await response.clone().text());
      return (await response.json()).data;
    };
    const values = row => [row.tsn, row.csn, row.dsn, row.tso, row.statusSource, row.resetDate];
    const before = (await read(2)).maintenanceData;
    assert.deepEqual(values(before.find(row => row.snBn === "5001")), [95, 47, 17, "", "historical", date(5)]);
    assert.deepEqual(values(before.find(row => row.snBn === "GEAR-01")), [53, 23, 5, "", "historical", date(5)]);
    assert.deepEqual(values(before.find(row => row.snBn === "GEAR-02")), [97, 48, 17, "", "historical", date(5)]);
    assert.deepEqual(values(before.find(row => row.snBn === "5003")), ["", 49, 17, "", "historical", date(5)]);
    assert.match(before.find(row => row.snBn === "5004").statusMessage, /utilisation or baseline values are incomplete/i);
    assert.match(before.find(row => row.snBn === "5005").statusMessage, /across a maintenance event/i);
    assert.deepEqual(values(before.find(row => row.snBn === "5006")), [97, 47, 17, "", "historical-planned", date(5)]);
    assert.deepEqual(values(before.find(row => row.snBn === "5007")), [100, 50, 17, "", "historical", date(5)]);
    assert.deepEqual(values((await read(4)).maintenanceData.find(row => row.snBn === "GEAR-01")), [60, 25, 7, "", "historical", date(5)]);
    assert.deepEqual(values((await read(6)).maintenanceData.find(row => row.snBn === "GEAR-01")), [60, 25, 9, 23, "projected", date(5)]);
    assert.deepEqual(values((await read(5, "5001")).maintenanceData.find(row => row.snBn === "5001")), [100, 50, 20, 23, "recorded", date(5)]);
    assert.deepEqual(values((await read(6, "5001")).maintenanceData.find(row => row.snBn === "5001")), [104, 51, 21, 27, "projected", date(5)]);
    assert.match((await read(2, "NO-BASELINE")).statusMessage, /no maintenance baseline/i);

    const saved = await app.request("/maintenance/reset-records", "POST", {
      resetDate: date(8),
      resetData: [{ msnEsn: "5001", pn: "A320", snBn: "5001", tsn: 200, csn: 70, dsn: 23, tso: 0, metric: "FH" }]
    });
    assert.equal(saved.status, 200, await saved.clone().text());
    const resetResponse = await app.request("/maintenance/reset-records?msnEsn=5001");
    const resetHistory = (await resetResponse.json()).data.filter(row => row.pn === "A320");
    assert.deepEqual(resetHistory.map(row => [row.date, row.tso]), [[date(8), 0], [date(5), 23]]);
    assert.equal((await read(6, "5001")).maintenanceData.find(row => row.snBn === "5001").resetDate, date(5));
    assert.deepEqual(values((await read(9, "5001")).maintenanceData.find(row => row.snBn === "5001")), [205, 71, 24, 5, "recorded", date(8)]);
  } finally {
    await app.close();
  }
});

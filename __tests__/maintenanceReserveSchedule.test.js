const assert = require("node:assert/strict");
const { test } = require("node:test");
const { generateMaintenanceReserveScheduleWithContributions, computeFlightCostsBatch } = require("../utils/costLogic");
const { buildOwnershipCache } = require("../services/utilisationOwnership");
const { startScheduleTestApp } = require("./helpers/scheduleTestApp");
const { account, drawdown, flight, seedMaintenanceReserveFixture } = require("./helpers/maintenanceReserveFixture");
const Flight = require("../model/flight");
const Reset = require("../model/maintenanceReset");

const byPosting = (rows, posting, mrAccId = "4") => rows.find(row =>
  row.date === posting && String(row.mrAccId).toUpperCase() === mrAccId && row.transactionType === "Monthly Contribution");

test("T01–T03, T05–T09, T18: PN-SN history follows its hosts, with one charge per eligible departure", () => {
  const reserveOwnership = buildOwnershipCache({
    fleet: [
      { sn: "4833", regn: "VT-PQR", category: "Aircraft" },
      { sn: "4834", regn: "VT-XYZ", category: "Aircraft" },
      { sn: "11", category: "Other", titled: "Spare" },
    ],
    resets: [{ date: "2026-12-01", pn: "OTHER", snBn: "11", msnEsn: "4834" }],
    onwings: [
      { date: "2026-12-01", msn: "4833", pos1Esn: "ENG", apun: "APU-1" },
      { date: "2026-12-23", msn: "4833", pos1Esn: "", apun: "APU-1" },
    ],
    movements: [
      { date: "2026-12-08", msn: "4833", pn: "RMG", installedSN: "11" },
      { date: "2026-12-08", msn: "4833", pn: "RMG", installedSN: "11" },
      { date: "2026-12-17", msn: "4833", pn: "RMG", removedSN: "11" },
      { date: "2026-12-17", msn: "4834", pn: "RMG", installedSN: "11" },
      { date: "2026-12-21", msn: "4834", pn: "RMG", removedSN: "11" },
    ],
  });
  const flights = [
    flight("2026-12-08", "A"), flight("2026-12-09", "B", 4833, { aircraft: { registration: " vt-pqr " }, apuHours: 2 }),
    flight("2026-12-09", "B"), flight("2026-12-17", "C"), flight("2026-12-18", "D"),
    flight("2026-12-18", "E", 4834), flight("2026-12-21", "F", 4834), flight("2026-12-22", "G", 4834),
    flight("2026-12-24", "H", 4833, { eng1Esn: "ENG" }),
  ];
  const settings = [
    account,
    { ...account, mrAccId: "HOURS", driver: "FH", setRate: 100 },
    { ...account, mrAccId: "ENGINE", pn: "ENGINE-PN", sn: "ENG", driver: "FH" },
    { ...account, mrAccId: "APU", pn: "APU-PN", sn: "APU-1", driver: "APUHR" },
    { ...account, mrAccId: "AIRFRAME", pn: "A320", sn: "4833", driver: "DEPARTURES" },
    { ...account, mrAccId: "WRONG-PN", pn: "UNKNOWN" },
  ];
  const rows = generateMaintenanceReserveScheduleWithContributions(settings, [], flights, { reserveOwnership });
  for (const [id, driver, amount] of [
    ["4", 4, 50], ["HOURS", 10, 1000], ["ENGINE", 10, 125], ["APU", 2, 25], ["AIRFRAME", 5, 62.5],
  ]) {
    const row = byPosting(rows, "2027-01-01", id);
    assert.equal(row.driverValue, driver, id);
    assert.equal(row.contribution, amount, id);
  }
  assert.equal(byPosting(rows, "2027-01-01", "WRONG-PN").utilisationStatus, "unresolved");
  assert.equal(byPosting(rows, "2027-01-01", "APU").utilisationStatus, "partial");
  assert.equal(byPosting(rows, "2027-02-01").utilisationStatus, "spare");
  const [cost] = computeFlightCostsBatch([flights[5]], { leasedReserve: [account], reserveOwnership });
  assert.equal(cost.maintenanceReserveContribution, 12.50);
});

test("T04, T10–T11: known spare, missing data, unresolved mapping and genuine FH zero differ", () => {
  const reserveOwnership = buildOwnershipCache({
    fleet: [{ sn: "4833", category: "Aircraft" }],
    resets: [
      { date: "2026-12-01", pn: "RMG", snBn: "11", msnEsn: "4833" },
      { date: "2026-12-01", pn: "RMG", snBn: "12", msnEsn: "" },
    ],
  });
  const settings = [
    { ...account, mrAccId: "ZERO", driver: "FH" },
    { ...account, mrAccId: "SPARE", sn: "12" },
    { ...account, mrAccId: "INVALID", sn: "13" },
  ];
  const flightWithZero = flight("2026-12-08", "A", 4833, { fh: 0 });
  const rows = generateMaintenanceReserveScheduleWithContributions(settings, [], [flightWithZero], { reserveOwnership });
  assert.equal(byPosting(rows, "2027-01-01", "ZERO").utilisationStatus, "zero");
  assert.equal(byPosting(rows, "2027-01-01", "ZERO").contribution, 0);
  assert.equal(byPosting(rows, "2027-01-01", "SPARE").utilisationStatus, "spare");
  assert.equal(byPosting(rows, "2027-01-01", "INVALID").utilisationStatus, "unresolved");
  assert.equal(byPosting(rows, "2027-02-01", "ZERO").utilisationStatus, "missing");
});

test("Cycles use explicit assignment cycles, while departures count flight legs", () => {
  const flights = [flight("2026-12-08", "A"), flight("2026-12-09", "B")];
  const rows = generateMaintenanceReserveScheduleWithContributions([
    { ...account, sn: "4833" },
    { ...account, sn: "4833", mrAccId: "CYC", driver: "CYCLES" },
  ], [], flights, { cycleAssignments: [{ ...flights[0], flightNumber: "A", metrics: { cycles: 3 } }] });
  assert.equal(byPosting(rows, "2027-01-01").driverValue, 2);
  assert.equal(byPosting(rows, "2027-01-01", "CYC").driverValue, 3);
  assert.equal(byPosting(rows, "2027-01-01", "CYC").utilisationStatus, "partial");
});

test("T15, T19–T21: UTC leap-day boundaries, first-of-month posting, and reference amounts", () => {
  const settings = [
    { ...account, sn: "4833", asOnDate: "2028-02-15", endDate: "2028-02-29" },
    ...[
      ["E1PR", 281, 42.55, "FH"], ["E2LLP-16", 301.12, 16, "DEPARTURES"],
      ["E2LLP-12", 301.12, 12, "DEPARTURES"], ["LGOH-6", 25.5, 6, "DEPARTURES"],
      ["LGOH-15", 25.5, 15, "DEPARTURES"],
    ].map(([mrAccId, setRate, units, driver]) => ({
      ...account, mrAccId, setRate, units, driver, pn: "", sn: "", acftRegn: mrAccId,
    })),
  ];
  const flights = [
    flight("2028-02-14", "A"), flight("2028-02-15", "B"), flight("2028-02-29T21:00:00Z", "C"), flight("2028-03-01", "D"),
    ...settings.slice(1).flatMap(({ mrAccId, driver, units }) =>
      Array.from({ length: driver === "FH" ? 1 : units }, (_, index) =>
        flight("2026-12-01", String(index + 1), 4833, { aircraft: { registration: mrAccId }, fh: units }))),
  ];
  const rows = generateMaintenanceReserveScheduleWithContributions(settings, [], flights);
  assert.equal(byPosting(rows, "2028-03-01").driverValue, 2);
  assert.equal(byPosting(rows, "2028-04-01"), undefined);
  assert.deepEqual(settings.slice(1).map(setting => byPosting(rows, "2027-01-01", setting.mrAccId).contribution),
    [11956.55, 4817.92, 3613.44, 153, 382.50]);
});

test("T03, T12–T18, T22: authenticated save, preview and reload regenerate the same tenant-scoped ledger", async () => {
  const app = await startScheduleTestApp();
  try {
    await seedMaintenanceReserveFixture(app.userId);
    await Reset.create({ userId: "different-test-tenant", date: "2026-12-01", pn: "RMG", snBn: "999", msnEsn: "4833" });
    const read = async (path, method, body) => {
      const response = await app.request(path, method, body);
      assert.equal(response.status, 200, await response.clone().text());
      return (await response.json()).data;
    };
    const settings = await read("/cost-config");
    const initial = settings.maintenanceReserveSchedule;
    const before = generateMaintenanceReserveScheduleWithContributions([account], [], await Flight.find({ userId: app.userId }).lean());
    assert.equal(byPosting(before, "2027-01-01").driverValue, 0);
    assert.equal(byPosting(before, "2027-01-01").balance, 196845);
    assert.deepEqual(["2027-01-01", "2027-02-01", "2027-03-01", "2027-04-01"].map(date => {
      const row = byPosting(initial, date);
      return [row.driverValue, row.rate, row.contribution, row.balance];
    }), [[4, 12.5, 50, 196895], [0, 13.13, 0, 196895], [2, 13.13, 26.26, 196896.26], [1, 13.13, 13.13, 196909.39]]);
    assert.equal(initial.find(row => row.transactionType === "Drawdown").balance, 196870);
    assert.equal(byPosting(initial, "2027-01-01", "MISSING").utilisationStatus, "unresolved");
    const saved = await read("/cost-config", "POST", { ...settings, schMxEvents: [drawdown] });
    const preview = await read("/cost-config/maintenance-reserve-schedule/generate", "POST", saved);
    const reloaded = (await read("/cost-config")).maintenanceReserveSchedule;
    const values = rows => rows.map(({ date, mrAccId, transactionType, driverValue, contribution, drawdown, balance, utilisationStatus }) =>
      [date, mrAccId, transactionType, driverValue ?? 0, contribution ?? 0, drawdown ?? 0, balance, utilisationStatus ?? ""]);
    assert.deepEqual(values(preview), values(reloaded));
    assert.equal(preview.filter(row => row.transactionType === "Drawdown").length, 1);
    await Flight.deleteOne({ userId: app.userId, flight: "Z100" });
    const updated = (await read("/cost-config")).maintenanceReserveSchedule;
    assert.equal(byPosting(updated, "2027-01-01").driverValue, 3);
    assert.equal(byPosting(updated, "2027-04-01").balance, 196896.89);
  } finally {
    await app.close();
  }
});

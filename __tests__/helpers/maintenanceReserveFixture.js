const Flight = require("../../model/flight");
const Fleet = require("../../model/fleet");
const Reset = require("../../model/maintenanceReset");
const Movement = require("../../model/rotableMovementSchema");
const CostConfig = require("../../model/costConfigSchema");

const account = {
  mrAccId: "4", schMxEvent: "MGOH", acftRegn: "VT-PQR", pn: "RMG", sn: "11",
  setBalance: 196845, setRate: 12.50, ccy: "USD", driver: "DEPARTURES",
  annualEscalation: 5, anniversaryDate: "2027-02-01", asOnDate: "2026-12-01", endDate: "2027-03-02",
};
const drawdown = { id: "gear-overhaul", mrAccId: "4", drawdownDate: "2027-02-15", mrDrawdown: 25, pn: "RMG", snBn: "11" };
const flight = (date, number, msn = 4833, extra = {}) => ({
  date, flight: number, fh: 2.5, bh: 3, depStn: "DEL", arrStn: "BOM", std: "10:00",
  aircraft: { msn, registration: msn === 4833 ? "VT-PQR" : "VT-XYZ" }, ...extra,
});

async function seedMaintenanceReserveFixture(userId) {
  await Promise.all([
    Fleet.insertMany([
      { userId, sn: "4833", regn: "VT-PQR", type: "A320", category: "Aircraft" },
      { userId, sn: "4834", regn: "VT-XYZ", type: "A320", category: "Aircraft" },
      { userId, sn: "11", type: "Landing gear", category: "Other", titled: "Spare" },
    ]),
    Reset.insertMany([
      { userId, date: "2026-12-01", msnEsn: "4833", pn: " rmg ", snBn: "0011", tsn: 300, csn: 200 },
      { userId, date: "2026-12-01", msnEsn: "4834", pn: "OTHER-PN", snBn: "11" },
    ]),
    Movement.insertMany([
      { userId, date: "2026-12-31", msn: "4833", pn: "RMG", removedSN: "11" },
      { userId, date: "2027-02-08", msn: "4834", pn: "RMG", installedSN: "11" },
    ]),
    Flight.insertMany([
      flight("2026-12-01", "Z000", 4834),
      flight("2026-12-06", "Z100"),
      flight("2026-12-10", "Z200"),
      flight("2026-12-10", "Z201", 4833, { category: "Actual" }),
      flight("2026-12-10", "Z202", 4833, { category: "Invoiced" }),
      flight("2026-12-18", "Z300"),
      flight("2026-12-18", "Z300"),
      flight("2026-12-31T21:00:00Z", "Z400"),
      flight("2027-01-10", "Z500"),
      flight("2027-02-08", "Z600", 4834),
      flight("2027-02-09", "Z700", 4834),
      flight("2027-02-28", "Z800", 4834),
      flight("2027-03-02T21:00:00Z", "Z900", 4834),
      flight("2027-03-03", "Z901", 4834),
    ].map(row => ({ ...row, userId }))),
    CostConfig.updateOne({ userId }, { $set: {
      leasedReserve: [account, { ...account, mrAccId: "missing", pn: "UNKNOWN", sn: "999" }],
      schMxEvents: [drawdown],
    } }, { upsert: true }),
  ]);
}

module.exports = { account, drawdown, flight, seedMaintenanceReserveFixture };

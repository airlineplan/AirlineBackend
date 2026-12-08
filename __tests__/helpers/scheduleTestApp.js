const { once } = require("node:events");
const jwt = require("jsonwebtoken");
const { createApp } = require("../../app");
const User = require("../../model/userSchema");
const Station = require("../../model/stationSchema");
const Sector = require("../../model/sectorSchema");
const Data = require("../../model/dataSchema");
const Fleet = require("../../model/fleet");
const Flight = require("../../model/flight");
const Reset = require("../../model/maintenanceReset");
const Assignment = require("../../model/assignment");
const { startMongoTestServer } = require("./mongoTestServer");

const testSecret = "schedule-tests-local-synthetic-secret";
const flight = {
  flight: "B200", depStn: "DEL", arrStn: "SIN", variant: "737-8", std: "09:00", bt: "05:00",
  effFromDt: "2026-11-01", effToDt: "2026-11-15", dow: "12345", domINTL: "intl",
};

async function startScheduleTestApp() {
  Object.assign(process.env, {
    NODE_ENV: "test", APP_MODE: "tenant", TENANT_DOMAIN: "127.0.0.1",
    TENANT_ID: "schedule-regression", JWT_SECRET: testSecret, TENANT_FEATURES_JSON: "{}",
    TENANT_BRANDING_JSON: "{}", REDIS_URL: "",
  });
  const app = createApp();
  const closeMongo = await startMongoTestServer({ replicaSet: true });
  let server;
  try {
    const user = await User.create({
      email: "schedule-qa@example.invalid", password: "unused-synthetic-password", role: "tenant_admin",
    });
    const userId = String(user._id);
    await Station.insertMany([
      { stationName: "DEL", stdtz: "UTC+05:30" },
      { stationName: "BOM", stdtz: "UTC+05:30" },
      { stationName: "SIN", ianaTimeZone: "Asia/Singapore" },
      { stationName: "DXB", ianaTimeZone: "Asia/Dubai" },
      { stationName: "JFK", ianaTimeZone: "America/New_York" },
      { stationName: "LHR", ianaTimeZone: "Europe/London" },
      { stationName: "XXX" },
    ].map((row) => ({ ...row, userId })));
    server = app.listen(0, "127.0.0.1");
    await once(server, "listening");
    const baseURL = `http://127.0.0.1:${server.address().port}`;
    const token = jwt.sign({ id: userId, tokenType: "tenant_user" }, testSecret, { audience: "airlineplan-tenant" });
    const request = (url, method = "GET", body) => fetch(baseURL + url, {
      method,
      headers: { "x-access-token": token, "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const close = async () => {
      await new Promise((resolve) => server.close(resolve));
      await closeMongo();
    };
    return { baseURL, token, userId, request, close };
  } catch (error) {
    server?.close();
    await closeMongo();
    throw error;
  }
}

async function setFlightCapacity(userId, flightNumber, configuration) {
  const network = await Data.findOne({ userId, flight: flightNumber }).lean();
  const sector = await Sector.findOne({ userId, networkId: String(network._id) });
  Object.assign(sector, configuration);
  await sector.save();
}

module.exports = { flight, setFlightCapacity, startScheduleTestApp };

async function seedMaintenanceStatusBrowserFixture(userId) {
  const aircraft = { msn: 6111, registration: "VT-HST" };
  await Promise.all([
    Fleet.create({ userId, sn: "6111", regn: "VT-HST", category: "Aircraft", type: "A320" }),
    Reset.create({ userId, date: "2026-12-03", msnEsn: "6111", pn: "A320", snBn: "6111", tsn: 100, csn: 50, dsn: 20, tsoTsr: 10, timeMetric: "FH" }),
    Flight.insertMany([1, 2, 3, 4].map(day => ({
      userId, date: `2026-12-0${day}`, aircraft, category: "Actual", flight: `HS0${day}`, fh: day,
    }))),
    Assignment.create({ userId, date: "2026-12-04", aircraft, source: "ACTUALS", flightNumber: "HS04", metrics: { flightHours: 4, cycles: 1 } }),
  ]);
}

if (require.main === module) {
  startScheduleTestApp().then(async (fixture) => {
    try {
      if (process.env.MR_BROWSER_FIXTURE === "1") {
        await require("./maintenanceReserveFixture").seedMaintenanceReserveFixture(fixture.userId);
      }
      if (process.env.MAINTENANCE_STATUS_BROWSER_FIXTURE === "1") {
        await seedMaintenanceStatusBrowserFixture(fixture.userId);
      }
    } catch (error) {
      await fixture.close();
      throw error;
    }
    process.send({ baseURL: fixture.baseURL, token: fixture.token });
    process.on("message", async (message) => {
      if (message === "close") {
        await fixture.close();
        process.disconnect();
      }
    });
  }).catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}

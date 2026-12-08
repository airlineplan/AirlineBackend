const assert = require("node:assert/strict");
const { once } = require("node:events");
const { test } = require("node:test");
const mongoose = require("mongoose");
const { isStarRuntime, validateStarDatabaseConfig } = require("../config/starDatabase");
const { connectDatabase, disconnectDatabase } = require("../config/db");
const { createApp } = require("../app");
const { createUserRecord } = require("../controller/tenantUserController");
const { registerModels } = require("../services/migrations/registerModels");
const { runMigrations } = require("../services/migrations/runMigrations");
const { startMongoTestServer } = require("./helpers/mongoTestServer");
const { seedMaintenanceReserveFixture } = require("./helpers/maintenanceReserveFixture");
const ActualsImportJob = require("../model/actualsImportJob");
const User = require("../model/userSchema");

test("Star rejects missing, mismatched and invalid database connection targets", () => {
  assert.equal(isStarRuntime({ TENANT_DOMAIN: "STAR.AIRLINEPLAN.COM." }), true);
  assert.equal(isStarRuntime({ TENANT_SUBDOMAIN: "star" }), true);
  assert.equal(isStarRuntime({ TENANT_DOMAIN: "airlineplan.com" }), false);
  const star = { MONGO_DB_NAME: "airlineplan_star", MONGO_URI: "mongodb://local-user:local-only@127.0.0.1/airlineplan_star" };
  assert.doesNotThrow(() => validateStarDatabaseConfig(star));
  for (const env of [
    { ...star, MONGO_DB_NAME: "" },
    { ...star, MONGO_DB_NAME: "airlineplan_main" },
    { ...star, MONGO_URI: "mongodb://local-user:local-only@127.0.0.1/airlineplan_main" },
    { ...star, MONGO_URI: "mongodb://127.0.0.1/airlineplan_star" },
    { ...star, MONGO_URI_STANDARD: "mongodb://local-user:local-only@127.0.0.1/airlineplan_main" },
    { ...star, MONGO_URI: "https://local-user:local-only@127.0.0.1/airlineplan_star" },
  ]) {
    assert.throws(() => validateStarDatabaseConfig(env), error =>
      error.code === "INVALID_STAR_DATABASE_CONFIG" && !error.message.includes("local-only"));
  }
});

test("Star bootstraps and serves its own data, with MongoDB enforcing read and write isolation", async () => {
  const localAdmin = { username: "local-test-admin", password: "local-test-admin-password" };
  const close = await startMongoTestServer({ localAdmin });
  const environment = {
    APP_MODE: "tenant", NODE_ENV: "test", TENANT_DOMAIN: "star.airlineplan.com", TENANT_SLUG: "star",
    TENANT_ID: "star-isolation-test", TENANT_FEATURES_JSON: "{}",
    JWT_SECRET: "different-jwt-secret-for-isolated-local-tests", SERVE_FRONTEND: "false",
    MONGO_DB_NAME: "airlineplan_star", MONGO_URI_STANDARD: "",
  };
  const priorEnv = Object.fromEntries([...Object.keys(environment), "MONGO_URI"].map(key => [key, process.env[key]]));
  let server, mainClient;
  try {
    const port = mongoose.connection.port;
    const admin = mongoose.connection.db.admin();
    const dbRole = db => ({ db, role: "readWrite" });
    const password = "test-application-password";
    for (const [username, roles] of [
      ["star_app", [dbRole("airlineplan_star")]],
      ["main_app", [dbRole("airlineplan_main")]],
      ["shared_app", [dbRole("airlineplan_star"), dbRole("airlineplan_main")]],
    ]) {
      await admin.command({ createUser: username, pwd: password, roles });
    }
    const uri = (username, database) => `mongodb://${username}:${password}@127.0.0.1:${port}/${database}?authSource=admin`;
    mainClient = new mongoose.mongo.MongoClient(uri("main_app", "airlineplan_main"));
    await mainClient.connect();
    const main = mainClient.db();
    await main.collection("fleets").insertOne({ _id: "main-only", sn: "MAIN", regn: "MAIN" });

    await disconnectDatabase();
    Object.assign(process.env, environment, { MONGO_URI: uri("shared_app", "airlineplan_star") });
    await assert.rejects(connectDatabase, { code: "INVALID_STAR_DATABASE_CONFIG" });
    assert.equal(mongoose.connection.readyState, 0);
    process.env.MONGO_URI = uri("main_app", "airlineplan_star");
    await assert.rejects(connectDatabase, { code: "INVALID_STAR_DATABASE_CONFIG" });

    process.env.MONGO_URI = uri("star_app", "airlineplan_star");
    await connectDatabase();
    registerModels();
    assert.ok((await runMigrations()).length > 0);
    assert.deepEqual(await runMigrations(), []);
    assert.ok((await mongoose.connection.db.collection("fleets").indexes()).some(index => index.unique && index.key.sn === 1));
    const adminUser = await createUserRecord({
      firstName: "Star", lastName: "Operator", email: "star-admin@example.invalid", password, role: "tenant_admin",
    });
    const user = await User.findOne({ email: adminUser.email }).lean();
    const userId = String(user._id);
    await seedMaintenanceReserveFixture(userId);
    await ActualsImportJob.create({ userId, fileName: "local-fixture.xlsx" });

    server = createApp().listen(0, "127.0.0.1");
    await once(server, "listening");
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const request = async (path, { method = "GET", body, token } = {}) => {
      const response = await fetch(baseUrl + path, {
        method,
        headers: {
          "x-forwarded-host": "star.airlineplan.com", "content-type": "application/json",
          ...(token ? { "x-access-token": token } : {}),
        },
        ...(body ? { body: JSON.stringify(body) } : {}),
      });
      assert.equal(response.status, 200, `${path} returned ${response.status}`);
      return response.json();
    };
    const login = await request("/user-login", { method: "POST", body: { email: adminUser.email, password } });
    assert.equal(typeof login.token, "string");
    const auth = { token: login.token };
    assert.match(JSON.stringify(await request("/fleet", auth)), /VT-PQR/);
    assert.match(JSON.stringify(await request("/maintenance/dashboard?date=2026-12-01", auth)), /RMG/);
    const config = await request("/cost-config", auth);
    assert.equal(config.data.maintenanceReserveSchedule.find(row => row.mrAccId === "4" && row.date === "2027-01-01").driverValue, 4);

    const starClient = mongoose.connection.getClient();
    const mainThroughStar = starClient.db("airlineplan_main").collection("fleets");
    await assert.rejects(mainThroughStar.findOne({ _id: "main-only" }), { code: 13 });
    await assert.rejects(mainThroughStar.insertOne({ _id: "blocked-write" }), { code: 13 });
    assert.deepEqual(await main.collection("fleets").find({}).project({ _id: 1 }).toArray(), [{ _id: "main-only" }]);
    assert.equal(await main.collection("users").countDocuments(), 0);
    assert.equal(await main.collection("actualsimportjobs").countDocuments(), 0);

    await disconnectDatabase();
    await connectDatabase();
    assert.equal(await ActualsImportJob.countDocuments({ userId }), 1);
    assert.match(JSON.stringify(await request("/fleet", auth)), /VT-PQR/);
  } finally {
    if (server) await new Promise(resolve => server.close(resolve));
    await mainClient?.close();
    await close();
    for (const [key, value] of Object.entries(priorEnv)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});

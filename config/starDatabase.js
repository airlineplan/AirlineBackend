
const { mongo } = require("mongoose");

const STAR_DATABASE = "airlineplan_star";

// Database isolation is enabled by default.
// Explicitly set STAR_DATABASE_ISOLATION=false
// to temporarily allow a shared database.
const isStarDatabaseIsolationEnabled = (env = process.env) => {
  return String(env.STAR_DATABASE_ISOLATION || "true")
    .trim()
    .toLowerCase() !== "false";
};

const isStarRuntime = (env = process.env) => {
  const domain = String(env.TENANT_DOMAIN || "")
    .trim()
    .toLowerCase()
    .replace(/\.$/, "");

  const slug = String(
    env.TENANT_SLUG || env.TENANT_SUBDOMAIN || ""
  )
    .trim()
    .toLowerCase();

  return domain === "star.airlineplan.com" || slug === "star";
};

const starConfigError = (message) =>
  Object.assign(new Error(message), {
    code: "INVALID_STAR_DATABASE_CONFIG"
  });

const validateStarDatabaseConfig = (env = process.env) => {

  // Allow shared database when isolation is disabled.
  if (!isStarDatabaseIsolationEnabled(env)) {
    console.warn(
      "[WARNING] Star database isolation is disabled. Shared database mode is active."
    );
    return;
  }

  if (String(env.MONGO_DB_NAME || "").trim() !== STAR_DATABASE) {
    throw starConfigError(
      `Star requires MONGO_DB_NAME=${STAR_DATABASE}.`
    );
  }

  for (const key of ["MONGO_URI", "MONGO_URI_STANDARD"]) {
    const uri = String(env[key] || "").trim();

    if (!uri && key === "MONGO_URI_STANDARD") continue;

    if (
      key === "MONGO_URI_STANDARD" &&
      !/^mongodb:\/\//i.test(uri)
    ) {
      throw starConfigError(
        "MONGO_URI_STANDARD must be a standard MongoDB URI."
      );
    }

    let options;

    try {
      options = new mongo.MongoClient(uri).options;
    } catch {
      throw starConfigError(
        `${key} must be a valid Star MongoDB URI.`
      );
    }

    if (
      options.dbName !== STAR_DATABASE ||
      !options.credentials?.username
    ) {
      throw starConfigError(
        `${key} must select ${STAR_DATABASE} and use dedicated database credentials.`
      );
    }
  }
};

const verifyStarDatabase = async (db) => {

  // Skip Star-specific permission checks in shared mode.
  if (!isStarDatabaseIsolationEnabled()) {
    return;
  }

  if (db.databaseName !== STAR_DATABASE) {
    throw starConfigError(
      `Star must be connected to ${STAR_DATABASE}.`
    );
  }

  const { authInfo } = await db.command({
    connectionStatus: 1
  });

  const users = authInfo?.authenticatedUsers || [];
  const roles = authInfo?.authenticatedUserRoles || [];

  if (
    users.length !== 1 ||
    roles.length !== 1 ||
    roles[0].db !== STAR_DATABASE ||
    roles[0].role !== "readWrite"
  ) {
    throw starConfigError(
      `Star credentials must have only the readWrite role on ${STAR_DATABASE}.`
    );
  }
};

module.exports = {
  isStarRuntime,
  validateStarDatabaseConfig,
  verifyStarDatabase,
  isStarDatabaseIsolationEnabled
};


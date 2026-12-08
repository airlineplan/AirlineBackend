require("dotenv").config();

const { connectDatabase, disconnectDatabase, formatMongoError } = require("../config/db");
const { isStarRuntime } = require("../config/starDatabase");

async function main() {
  if (!isStarRuntime()) throw new Error("Set TENANT_DOMAIN or TENANT_SLUG to the Star tenant.");
  await connectDatabase();
  console.log("Validated Star MongoDB database and its database-scoped readWrite role.");
}

main().catch(error => {
  console.error("Star database validation failed:", formatMongoError(error));
  process.exitCode = 1;
}).finally(disconnectDatabase);

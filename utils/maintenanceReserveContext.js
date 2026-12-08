const Assignment = require("../model/assignment");
const MaintenanceReserve = require("../model/maintenanceReserveSchema");
const { loadOwnershipCache } = require("../services/utilisationOwnership");
const {
  normalizeAircraftOnwing,
  normalizeFleetRows,
  normalizeMaintenanceReserveSchedule,
} = require("./costLogic");

const toValidDate = (value) => {
  if (!value) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
};

const getReserveUpperBound = (latestFlightDate) => {
  if (!latestFlightDate) return null;
  return new Date(Date.UTC(
    latestFlightDate.getUTCFullYear(),
    latestFlightDate.getUTCMonth() + 1,
    1,
    23,
    59,
    59,
    999
  ));
};

const buildMaintenanceReserveContext = async (userId, flights = []) => {
  let firstFlightDate = null, latestFlightDate = null;
  for (const flight of flights) {
    const date = toValidDate(flight.date);
    if (!date) continue;
    if (!firstFlightDate || date < firstFlightDate) firstFlightDate = date;
    if (!latestFlightDate || date > latestFlightDate) latestFlightDate = date;
  }
  const reserveUpperBound = getReserveUpperBound(latestFlightDate);
  const [ownership, maintenanceReserveRows, cycleAssignments] = await Promise.all([
    loadOwnershipCache(userId),
    reserveUpperBound ? MaintenanceReserve.find({ userId, date: { $lte: reserveUpperBound } })
      .select("date msn mrAccId acftReg rate contribution ccy driver driverVal")
      .sort({ date: 1, msn: 1, mrAccId: 1, _id: 1 })
      .lean() : [],
    firstFlightDate ? Assignment.find({
      userId, date: { $gte: firstFlightDate, $lte: latestFlightDate }, isValid: { $ne: false }, "metrics.cycles": { $gt: 0 },
    }).select("date flightNumber aircraft source metrics.cycles").lean() : [],
  ]);

  return {
    aircraftOnwing: normalizeAircraftOnwing(ownership.onwings),
    fleet: normalizeFleetRows(ownership.fleet),
    reserveOwnership: ownership,
    cycleAssignments,
    maintenanceReserveSchedule: normalizeMaintenanceReserveSchedule(maintenanceReserveRows),
  };
};

module.exports = {
  buildMaintenanceReserveContext,
};

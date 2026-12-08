const { CATEGORIES } = require("./flightCategory");

function numeric(value) {
  if (value == null || String(value).trim() === "") return null;
  const number = Number(value);
  return Number.isFinite(number) && number >= 0 ? number : null;
}

function flightTrafficMetrics(row) {
  const seats = numeric(row.seats ?? row.paxCapacity) ?? 0;
  const storedPax = numeric(row.pax);
  const planned = row.category !== CATEGORIES.ACTUAL && row.category !== CATEGORIES.INVOICED;
  const factor = numeric(row.paxLF);
  // My-Product historically dropped the fraction on each positive planned row.
  const pax = planned
    ? Math.trunc(storedPax ?? (seats * (factor ?? 0)) / 100)
    : storedPax ?? 0;
  const distance = [row.dist, row.gcd, row.sectorGcd].map(numeric).find((value) => value > 0) ?? null;
  const revenuePax = numeric(row.revenuePax) ?? pax;
  return {
    seats,
    pax,
    dist: distance,
    ask: distance === null ? null : seats * distance,
    rsk: distance === null ? null : revenuePax * distance,
  };
}

function summarizeTraffic(rows) {
  const stations = new Set();
  const totals = { departures: rows.length, seats: 0, pax: 0, sumOfask: 0, sumOfrsk: 0, missingDistanceFlights: 0 };
  for (const row of rows) {
    for (const value of [row.depStn, row.arrStn]) {
      const station = String(value ?? "").trim().toUpperCase();
      if (station) stations.add(station);
    }
    const metrics = flightTrafficMetrics(row);
    totals.seats += metrics.seats;
    totals.pax += metrics.pax;
    totals.sumOfask += metrics.ask ?? 0;
    totals.sumOfrsk += metrics.rsk ?? 0;
    if (metrics.dist === null && (metrics.seats > 0 || metrics.pax > 0)) totals.missingDistanceFlights++;
  }
  return {
    ...totals,
    destinations: stations.size, // Existing API field counts stations served.
    paxSF: totals.seats > 0 ? totals.pax / totals.seats * 100 : null,
    paxLF: totals.sumOfask > 0 && totals.missingDistanceFlights === 0
      ? totals.sumOfrsk / totals.sumOfask * 100
      : null,
  };
}

module.exports = { flightTrafficMetrics, summarizeTraffic };

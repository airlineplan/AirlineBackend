// Older imports stored missing enrichment as zero and did not record warnings.
// Normalize their reporting view without changing stored operational or invoice data.
function withActualsReferenceData(flight) {
  if (flight.category !== "Actual" && flight.category !== "Invoiced") return flight;
  const importWarnings = [...(flight.importWarnings || [])];
  const registration = flight.aircraft?.registration;
  if (!flight.variant && !flight.acftType && !importWarnings.some(message => message.startsWith("ACFT "))) {
    importWarnings.push(`ACFT ${registration || "(unavailable)"} has no aircraft details. Check Fleet reference data.`);
  }
  const missingDistance = (!Number.isFinite(Number(flight.dist)) || Number(flight.dist) <= 0)
    && flight.depStn !== flight.arrStn;
  if (missingDistance && !importWarnings.some(message => message.startsWith("Distance "))) {
    importWarnings.push(`Distance is unavailable for sector ${flight.depStn}-${flight.arrStn}. Kilometre metrics are unavailable.`);
  }
  const result = { ...flight, importWarnings };
  if (missingDistance) {
    result.dist = null;
    for (const field of ["ask", "rsk", "cargoAtk", "cargoRtk"]) {
      if (flight[field] == null || Number(flight[field]) === 0) result[field] = null;
    }
  }
  return result;
}

module.exports = { withActualsReferenceData };

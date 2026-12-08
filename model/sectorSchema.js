const mongoose = require("mongoose");
const FLIGHT = require("../model/flight");
const FLIGHTHISTORY = require("../model/flightHistory");
const { calculateBH_FH } = require("../utils/calculateFlightHours");
const { flightTrafficMetrics } = require("../utils/trafficMetrics");

const sectorSchema = new mongoose.Schema({
  sector1: { type: String },
  sector2: { type: String },
  acftType: { type: String },
  variant: { type: String },
  bt: { type: String },
  gcd: { type: String },
  paxCapacity: { type: String },
  CargoCapT: { type: String },
  paxLF: { type: String },
  cargoLF: { type: String },
  fromDt: { type: Date, default: null },
  toDt: { type: Date, default: null },
  flight: { type: String },
  sourceSerialNo: { type: Number },
  beyond1: { type: Number },
  beyond2: { type: Number },
  behind1: { type: Number },
  behind2: { type: Number },
  std: { type: String },
  sta: { type: String },
  arrivalDayOffset: Number,
  dow: { type: String },
  domINTL: { type: String },
  userTag1: { type: String },
  userTag2: { type: String },
  remarks1: { type: String },
  remarks2: { type: String },
  networkId: { type: String },
  userId: { type: String },
  isScheduled: { type: Boolean, default: false },
  rotationNumber: { type: String },
  addedByRotation: { type: String },
  
  // ADDED FIELDS TO SECTOR DB
  fh: { type: Number }, // Flight hours (Decimal)
  bh: { type: Number }  // Block hours (Decimal)
});

sectorSchema.index({ networkId: 1, userId: 1 });
sectorSchema.index({ addedByRotation: 1 });
sectorSchema.index({ userId: 1, sector1: 1, sector2: 1, domINTL: 1, std: 1, date: 1 });

const syncFlightsForSector = async (doc) => {
  try {
    const session = doc.$session();
    const { bh, fh, ft } = await calculateBH_FH(doc.sector1, doc.sector2, doc.bt, doc.userId, session);
    await mongoose.model("Sector").updateOne({ _id: doc._id }, { $set: { fh, bh } }, { session });
    if (!doc.networkId) return;

    const traffic = flightTrafficMetrics(doc);
    const cargoCap = Number(doc.CargoCapT) || 0;
    const cargo = cargoCap * (Number(doc.cargoLF) || 0) / 100;
    const updatedFields = {
      ...traffic,
      paxLF: Number(doc.paxLF) || 0,
      CargoCapT: cargoCap,
      CargoT: cargo,
      cargoAtk: traffic.dist === null ? null : cargoCap * traffic.dist,
      cargoRtk: traffic.dist === null ? null : cargo * traffic.dist,
      acftType: doc.acftType || doc.variant,
      sectorId: String(doc._id),
      fh, bh, ft,
    };

    updatedFields.isComplete = true;

    // 7. Update flights associated with this sector
    await FLIGHT.updateMany({ networkId: doc.networkId, userId: doc.userId }, { $set: updatedFields }, { session });

    console.log(`Flights updated successfully. Calculated FH: ${fh.toFixed(2)} | Calculated BH: ${bh.toFixed(2)}`);
  } catch (error) {
    console.error("Error updating flights:", error);
    throw error;
  }
};

// --- HOOKS ---
sectorSchema.post("findOneAndUpdate", async function (doc) {
  if (doc) await syncFlightsForSector(doc);
});

sectorSchema.post("save", async function (doc) {
  if (doc) await syncFlightsForSector(doc);
});

module.exports = mongoose.model("Sector", sectorSchema);

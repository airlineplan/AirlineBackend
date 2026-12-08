require("dotenv").config();
require("../config/dns");

const { workerData } = require("worker_threads");
const { connectDatabase } = require("../config/db");
const mongoose = require("mongoose");
const xlsx = require("xlsx");
const fs = require("fs");
const moment = require("moment");

const Data = require("../model/dataSchema");
const Sector = require("../model/sectorSchema");
const ImportJob = require("../model/ImportJob");
const { buildPlannedFlight, loadStations, prepareSchedule, runPlannedWrites, scheduleIdentity, writePlannedFlights } = require("../services/plannedSchedule");
const Flight = require("../model/flight");
const { ScheduleValidationError } = require("../utils/scheduleTimes");

const CHUNK_SIZE = 1000;

(async () => {
    try {
        console.log("🚀 Worker Started");
        await connectDatabase();
        console.log("✅ Mongo Connected (Worker)");

        const { filePath, userId, jobId } = workerData;
        if (!filePath) throw new Error("File path missing");

        const workbook = xlsx.readFile(filePath);
        const sheet = workbook.Sheets[workbook.SheetNames[0]];
        const rows = xlsx.utils.sheet_to_json(sheet);

        await ImportJob.findByIdAndUpdate(jobId, { totalRows: rows.length });
        const stations = await loadStations(userId);
        const existingSchedules = await Data.find({ userId }).select("scheduleKey flight depStn arrStn std bt variant effFromDt effToDt dow").lean();
        const knownSchedules = new Set(existingSchedules.map((row) => row.scheduleKey ?? scheduleIdentity(row)));
        const flightLimit = Number(process.env.FLIGHT_LIMIT) || 100_000;
        let occurrenceCount = await Flight.countDocuments({ userId });
        const errors = [];

        for (let i = 0; i < rows.length; i += CHUNK_SIZE) {
            const chunk = rows.slice(i, i + CHUNK_SIZE);
            console.log(`🔄 Processing chunk ${i} - ${i + chunk.length}`);

            const dataBulk = [];
            const sectorBulk = [];
            const flightRows = [];
            let failureCount = 0;

            for (const [index, row] of chunk.entries()) {
                const dataId = new mongoose.Types.ObjectId();
                const processed = processExcelRow(row);
                let plan;
                try {
                    plan = prepareSchedule(processed, stations, { sta: processed.sta });
                    if (knownSchedules.has(plan.fields.scheduleKey)) throw new ScheduleValidationError("Schedule already exists.");
                    if (occurrenceCount + plan.occurrences.length > flightLimit) {
                        throw new ScheduleValidationError(`This upload exceeds the flight limit of ${flightLimit}.`);
                    }
                } catch (error) {
                    if (!(error instanceof ScheduleValidationError)) throw error;
                    failureCount++;
                    if (errors.length < 10) errors.push(`Row ${i + index + 2}: ${error.message}`);
                    continue;
                }
                knownSchedules.add(plan.fields.scheduleKey);
                occurrenceCount += plan.occurrences.length;

                const { bh, fh, ft } = plan.hours;
                const sectorId = new mongoose.Types.ObjectId();
                Object.assign(processed, plan.fields);
                const dataDoc = {
                    _id: dataId,
                    ...processed,
                    userId,
                    isScheduled: true,
                    domINTL: String(processed.domINTL ?? "").toLowerCase(),
                };

                    dataBulk.push({ insertOne: { document: dataDoc } });

                    sectorBulk.push({
                        insertOne: {
                            document: {
                                _id: sectorId,
                                sector1: processed.depStn,
                                sector2: processed.arrStn,
                                variant: processed.variant,
                                acftType: processed.acftType,
                                bt: processed.bt,
                                sta: processed.sta,
                                arrivalDayOffset: processed.arrivalDayOffset,
                                dow: processed.dow,
                                flight: processed.flight,
                                sourceSerialNo: processed.sourceSerialNo,
                                std: processed.std,
                                networkId: dataId,
                                userId,
                                isScheduled: true,
                                gcd: processed.gcd,
                                paxCapacity: processed.paxCapacity,
                                CargoCapT: processed.CargoCapT,
                                paxLF: processed.paxLF,
                                cargoLF: processed.cargoLF,
                                fromDt: processed.effFromDt,
                                toDt: processed.effToDt,
                                domINTL: processed.domINTL?.toLowerCase() || "",
                                userTag1: processed.userTag1,
                                userTag2: processed.userTag2,
                                remarks1: processed.remarks1,
                                remarks2: processed.remarks2,
                                beyond1: processed.beyond1,
                                beyond2: processed.beyond2,
                                behind1: processed.behind1,
                                behind2: processed.behind2,
                                bh,
                                fh,
                                ft
                            }
                        }
                    });

                for (const occurrence of plan.occurrences) {
                    flightRows.push(buildPlannedFlight({ ...dataDoc, sectorId }, occurrence, plan.hours));
                }
            }

            if (dataBulk.length) {
                await runPlannedWrites(async (session) => {
                    await Data.bulkWrite(dataBulk, { ordered: false, session });
                    await Sector.bulkWrite(sectorBulk, { ordered: false, session });
                    await writePlannedFlights(flightRows, { session });
                    await updateStationsBulk(dataBulk.map(({ insertOne }) => insertOne.document), stations, userId, session);
                });
            }

            await ImportJob.findByIdAndUpdate(jobId, {
                $inc: { processedRows: chunk.length, successRows: dataBulk.length, failedRows: failureCount },
                ...(errors.length ? { $set: { error: errors.join(" | ") } } : {}),
            });
        }

        await ImportJob.findByIdAndUpdate(jobId, { status: "completed" });
        fs.unlinkSync(workerData.filePath);
        process.exit(0);

    } catch (error) {
        if (workerData.jobId) await ImportJob.findByIdAndUpdate(workerData.jobId, { status: "failed", error: error.message });
        try { if (workerData.filePath) fs.unlinkSync(workerData.filePath); } catch { /* already removed */ }
        process.exit(1);
    }
})();

// --- HELPERS ---

function parseExcelTime(excelTime) {
    if (excelTime === undefined || excelTime === null) return "";
    if (typeof excelTime === "string") return excelTime.trim();
    if (typeof excelTime === "number") {
        const totalSeconds = Math.round(excelTime * 86400);
        const hours = Math.floor(totalSeconds / 3600) % 24;
        const minutes = Math.floor((totalSeconds % 3600) / 60);
        return `${String(hours).padStart(2, "0")}:${String(minutes).padStart(2, "0")}`;
    }
    return String(excelTime);
}

function toUtcDateOnly(value) {
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return null;
    const noonAnchored = new Date(date.getTime() + (12 * 60 * 60 * 1000));
    return new Date(Date.UTC(noonAnchored.getUTCFullYear(), noonAnchored.getUTCMonth(), noonAnchored.getUTCDate()));
}

function parseExcelDate(excelValue) {
    if (!excelValue) return null;
    if (typeof excelValue === "string") {
        const parsed = moment.utc(excelValue.trim(), [
            "YYYY-MM-DD",
            "DD-MM-YYYY",
            "D-MM-YYYY",
            "DD/MM/YYYY",
            "D/M/YYYY",
            "DD/MM/YY",
            "D/M/YY",
            "MM/DD/YYYY",
            "M/D/YYYY",
            "MM/DD/YY",
            "M/D/YY",
            "DD-MMM-YYYY",
            "D-MMM-YYYY",
            "DD-MMM-YY",
            "D-MMM-YY",
            "DD MMM YYYY",
            "D MMM YYYY",
            "DD MMM YY",
            "D MMM YY",
        ], true);
        if (parsed.isValid()) return parsed.startOf("day").toDate();
        return toUtcDateOnly(excelValue);
    }
    if (typeof excelValue === "number") {
        const parsed = xlsx.SSF.parse_date_code(excelValue);
        if (parsed) return new Date(Date.UTC(parsed.y, parsed.m - 1, parsed.d));
        return null;
    }
    return toUtcDateOnly(excelValue);
}

function formatDecimal(value) {
    if (typeof value === "number") return parseFloat(value.toFixed(2));
    if (typeof value === "string" && !isNaN(value) && value.trim() !== "") return parseFloat(parseFloat(value).toFixed(2));
    return value || 0;
}

function parseOptionalNumber(value) {
    if (value === undefined || value === null || value === "") return null;
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
}

function processExcelRow(row) {
    return {
        sourceSerialNo: parseOptionalNumber(row["S.No"] ?? row["S No"] ?? row["SNo"] ?? row["Serial No"]),
        flight: String(row["Flight #"] ?? row["Flight No"] ?? "").trim(),
        depStn: row["Dep Stn"],
        std: parseExcelTime(row["STD (LT)"] ?? row["STD"]),
        bt: parseExcelTime(row["BT"]),
        sta: parseExcelTime(row["STA(LT)"] ?? row["STA"]),
        arrStn: row["Arr Stn"],
        variant: row["Variant"],
        acftType: row["ACFT Type"] || row["Variant"] || "",
        effFromDt: parseExcelDate(row["Eff from Dt"]),
        effToDt: parseExcelDate(row["Eff to Dt"]),
        dow: String(row["DoW"] || ""),
        domINTL: row["Dom / INTL"],
        userTag1: row["User Tag 1"] || "",
        userTag2: row["User Tag 2"] || "",
        remarks1: row["Remarks 1"] || "",
        remarks2: row["Remarks 2"] || "",
        gcd: formatDecimal(row["GCD"]),
        paxCapacity: formatDecimal(row["Pax Capacity"]),
        CargoCapT: formatDecimal(row["Cargo Cap T"]),
        paxLF: formatDecimal(row["Pax SF%"]),
        cargoLF: formatDecimal(row["Cargo LF%"]),
        beyond1: parseOptionalNumber(row["Beyond 1"]),
        beyond2: parseOptionalNumber(row["Beyond 2"]),
        behind1: parseOptionalNumber(row["Behind 1"]),
        behind2: parseOptionalNumber(row["Behind 2"])
    };
}

async function updateStationsBulk(dataDocs, stations, userId, session) {
    const stationCountMap = {};

    for (const doc of dataDocs) {
        if (!doc.depStn || !doc.arrStn) continue;
        stationCountMap[doc.depStn] = (stationCountMap[doc.depStn] || 0) + 1;
        stationCountMap[doc.arrStn] = (stationCountMap[doc.arrStn] || 0) + 1;
    }

    const bulkOps = Object.keys(stationCountMap).map(stationName => ({
        updateOne: {
            filter: { _id: stations.get(stationName)._id, userId },
            update: {
                $inc: { freq: stationCountMap[stationName] },
            },
            upsert: false
        }
    }));

    if (bulkOps.length) {
        await mongoose.model("Station").bulkWrite(bulkOps, { ordered: false, session });
        console.log("🏢 Stations updated successfully");
    }
}

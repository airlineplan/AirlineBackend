const xlsx = require('xlsx');
const Assignment = require('../model/assignment');
const Flight = require('../model/flight');
const GroundDay = require('../model/groundDay');
const moment = require('moment');
const { findByFlightNumbers } = require('../utils/flightNumberMatch');
const {
    applyAssignmentSyncPlan,
    buildAssignmentSyncPlan,
    buildDateFlightKey,
    revalidateAssignmentsForUser,
} = require('../utils/assignmentSync');

const escapeRegExp = (value) => String(value).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

const hasValidationRejections = (diagnostics) => Boolean(
    diagnostics?.rejections &&
    Object.values(diagnostics.rejections).some((count) => Number(count) > 0)
);

const buildUploadMessage = (diagnostics) => {
    const missingFleet = diagnostics?.rejections?.missingFromFleetDB || 0;
    const preEntryDates = diagnostics?.rejections?.preEntryDates || 0;
    const postExitDates = diagnostics?.rejections?.postExitDates || 0;
    const flightNotFound = diagnostics?.rejections?.flightNotFound || 0;
    const variantMismatches = diagnostics?.rejections?.variantMismatches || 0;
    const overlaps = diagnostics?.rejections?.acftOverlaps || 0;
    const outsideMasterDateRange = diagnostics?.rejections?.outsideMasterDateRange || 0;
    const invalidTimezoneData = diagnostics?.rejections?.invalidTimezoneData || 0;
    const rejectedRows = Array.isArray(diagnostics?.discardedRows)
        ? diagnostics.discardedRows
        : (Array.isArray(diagnostics?.rejectedRows) ? diagnostics.rejectedRows : []);

    if (!missingFleet && !preEntryDates && !postExitDates && !flightNotFound && !variantMismatches &&
        !overlaps && !outsideMasterDateRange && !invalidTimezoneData) {
        if (Number(diagnostics?.discardedCount || 0) > 0) {
            return `Assignments uploaded with warnings. ${diagnostics.discardedCount} row(s) were disregarded.`;
        }
        return "Assignments uploaded successfully!";
    }

    const parts = [];

    if (missingFleet) {
        parts.push(
            `${missingFleet} row(s) used ACFT values that did not match a fleet registration for this user. Use a registration like VT-AAB, not an aircraft type.`
        );
    }
    if (preEntryDates) {
        parts.push(`${preEntryDates} row(s) were before the aircraft entry date.`);
    }
    if (postExitDates) {
        parts.push(`${postExitDates} row(s) were after the aircraft exit date.`);
    }
    if (flightNotFound) {
        parts.push(`${flightNotFound} row(s) referenced flights that were not found in the master schedule.`);
    }
    if (variantMismatches) {
        parts.push(`${variantMismatches} row(s) failed aircraft-variant validation.`);
    }
    if (overlaps) {
        parts.push(`${overlaps} row(s) overlapped another assignment for the same aircraft.`);
    }
    if (outsideMasterDateRange) {
        parts.push(`${outsideMasterDateRange} row(s) were outside the master schedule date range.`);
    }
    if (invalidTimezoneData) {
        parts.push(`${invalidTimezoneData} row(s) could not be validated because station or home timezone data was invalid.`);
    }

    if (rejectedRows.length > 0) {
        const sample = rejectedRows[0];
        const sampleLabel = [sample.date, sample.flight, sample.acft].filter(Boolean).join(" / ");
        if (sampleLabel) {
            parts.push(`Example rejected row: ${sampleLabel}.`);
        }
    }

    const discardedCount = Number(diagnostics?.discardedCount || 0);
    if (discardedCount > 0) {
        parts.unshift(`${discardedCount} row(s) were disregarded.`);
    }

    return `Assignments uploaded with warnings. ${parts.join(" ")}`.trim();
};

// 🛠️ FIX 1: Enforce UTC to prevent dates drifting by 1 day based on server timezone
const parseExcelDate = (value) => {
    if (!value) return null;
    if (value instanceof Date && !isNaN(value)) {
        return moment.utc(moment(value).format('YYYY-MM-DD')).toDate();
    }
    if (!isNaN(value)) {
        const excelEpoch = Date.UTC(1899, 11, 30);
        return moment.utc(excelEpoch + value * 86400000).toDate();
    }
    const formats = [
        "DD-MM-YYYY",
        "D-MM-YYYY",
        "DD/MM/YYYY",
        "D/MM/YYYY",
        "YYYY-MM-DD",
        "MM/DD/YYYY",
        "M/DD/YYYY",
        "M/D/YYYY",
        "DD-MMM-YYYY",
        "D-MMM-YYYY",
        "DD-MMM-YY",
        "D-MMM-YY",
        "DD MMM YYYY",
        "D MMM YYYY",
        "DD MMM YY",
        "D MMM YY",
    ];
    const m = moment.utc(value, formats, true);
    return m.isValid() ? m.startOf('day').toDate() : null;
};

// Helper to find Excel columns even if they have weird spaces or casing
const getExcelValue = (row, possibleKeys) => {
    for (const key of Object.keys(row)) {
        const cleanKey = key.toLowerCase().replace(/[^a-z0-9]/g, '');
        if (possibleKeys.includes(cleanKey)) return row[key];
    }
    return null;
};

exports.uploadAssignments = async (req, res) => {
    try {
        const userId = req.user?.id;

        if (!userId) {
            return res.status(401).json({ message: "Unauthorized user context missing" });
        }

        if (!req.file) {
            return res.status(400).json({ message: "No file uploaded" });
        }

        const workbook = xlsx.readFile(req.file.path, { cellDates: true });
        const sheet = workbook.Sheets[workbook.SheetNames[0]];
        const rawData = xlsx.utils.sheet_to_json(sheet, { raw: false });

        const validRows = [];
        const sourceUploadedAt = new Date();

        for (let i = 0; i < rawData.length; i++) {
            const row = rawData[i];

            // 🛡️ FIX 1: Robust Header Extraction
            const dateStr = getExcelValue(row, ['date']);
            const flightNum = getExcelValue(row, ['flightnumber', 'flight', 'flightno', 'flight number', 'flight no', 'flight #', 'flight#', 'Flight #', 'Flight # ']);
            const acft = getExcelValue(row, ['acft', 'registration', 'aircraft']);

            const parsedDate = parseExcelDate(dateStr);

            if (!parsedDate || !flightNum || !acft) {
                continue;
            }

            const flight = String(flightNum).trim().toUpperCase();
            const cleanAcft = String(acft).trim().toUpperCase();
            const dateKey = moment.utc(parsedDate).format("YYYY-MM-DD");

            validRows.push({
                assignDate: parsedDate,
                dateKey,
                flight,
                acft: cleanAcft,
                sourceOrder: i,
                sourceUploadedAt,
            });
        }

        if (validRows.length === 0) {
            return res.status(400).json({ message: "No valid rows found. Check your Excel column names." });
        }
        const actualAssignments = await Assignment.find({ userId, source: "ACTUALS" }).select("date flightNumber aircraft.registration").lean();
        const covered = new Set(actualAssignments.map((row) => `${moment.utc(row.date).format("YYYY-MM-DD")}|${String(row.aircraft?.registration || "").trim().toUpperCase()}`));
        const actualFlightKeys = new Set(actualAssignments.map((row) => buildDateFlightKey(moment.utc(row.date).format("YYYY-MM-DD"), row.flightNumber)));
        const protectedRows = validRows.filter((row) => covered.has(`${row.dateKey}|${row.acft}`) || actualFlightKeys.has(buildDateFlightKey(row.dateKey, row.flight)));
        const plannedRows = validRows.filter((row) => !protectedRows.includes(row));
        const uploadedKeys = plannedRows.map((row) => buildDateFlightKey(row.dateKey, row.flight));
        const syncResult = await buildAssignmentSyncPlan({
            userId,
            rows: plannedRows,
            priorityKeys: uploadedKeys,
            // Ground days are derived from the previous maintenance compute.
            // They must not reject a new source assignment upload.
            includeGroundDays: false,
        });

        await applyAssignmentSyncPlan(syncResult);
        const revalidationDiagnostics = await revalidateAssignmentsForUser({
            userId,
            priorityKeys: uploadedKeys,
            includeGroundDays: false,
        });
        // Assignment is source data. Existing on-ground rows were derived from
        // the old assignment plan and are stale until the user runs Compute.
        await GroundDay.deleteMany({ userId: String(userId) });
        const diagnostics = {
            ...syncResult.diagnostics,
            discardedCount:
                Number(syncResult.diagnostics?.discardedCount || 0) +
                Number(revalidationDiagnostics?.discardedCount || 0),
            revalidatedCount: revalidationDiagnostics?.revalidatedCount || 0,
            rejections: Object.fromEntries(
                Object.keys(syncResult.diagnostics?.rejections || {}).map((key) => [
                    key,
                    Number(syncResult.diagnostics?.rejections?.[key] || 0) +
                    Number(revalidationDiagnostics?.rejections?.[key] || 0),
                ])
            ),
            revalidation: revalidationDiagnostics,
            groundDaysCleared: true,
        };
        diagnostics.actualsProtectedRows = protectedRows.map((row) => ({ date: row.dateKey, flight: row.flight, acft: row.acft, reason: "aircraft/date has actuals" }));
        const message = buildUploadMessage(diagnostics) + (protectedRows.length ? ` ${protectedRows.length} row(s) skipped: aircraft/date has actuals.` : "");

        res.status(200).json({
            message,
            success: true,
            diagnostics,
        });

    } catch (error) {
        console.error("🔥 Upload Error:", error);
        res.status(500).json({ message: "Failed to process assignments" });
    }
};

exports.getWeeklyAssignments = async (req, res) => {
    try {
        const userId = req.user?.id;
        if (!userId) {
            return res.status(401).json({ message: "Unauthorized user context missing" });
        }

        const { weekEnding } = req.query;
        if (!weekEnding) {
            return res.status(400).json({ message: "weekEnding parameter is required" });
        }
        // 🛠️ FIX 5: Enforce UTC bounds on query to align with standard Mongoose DB queries
        const endDate = moment.utc(weekEnding).endOf('day').toDate();
        const startDate = moment.utc(weekEnding).subtract(6, 'days').startOf('day').toDate();

        const assignments = await Assignment.find({
            userId,
            date: { $gte: startDate, $lte: endDate },
            isValid: true,
        })
            .sort({ rotationNumber: 1, flightNumber: 1, date: 1 })
            .lean();

        if (assignments.length === 0) {
            return res.status(200).json({ data: [] });
        }

        const flightNumbers = [...new Set(assignments
            .map((assignment) => String(assignment.flightNumber || "").trim().toUpperCase())
            .filter(Boolean))];

        const flights = await findByFlightNumbers(
            Flight,
            { userId, category: { $in: ["Planned", "Actual", null] }, date: { $gte: startDate, $lte: endDate } },
            flightNumbers,
            "date flight category"
        );

        const activeFlightKeys = new Set(flights.map((flight) => (
            `${moment.utc(flight.date).format("YYYY-MM-DD")}_${String(flight.flight || "").trim().toUpperCase()}_${flight.category === "Actual" ? "ACTUALS" : "PLANNED"}`
        )));

        const currentAssignments = assignments.filter((assignment) => {
            const key = `${moment.utc(assignment.date).format("YYYY-MM-DD")}_${String(assignment.flightNumber || "").trim().toUpperCase()}`;
            return activeFlightKeys.has(`${key}_${assignment.source || "PLANNED"}`);
        });

        res.status(200).json({ data: currentAssignments });
    } catch (error) {
        console.error("🔥 Fetch Error:", error);
        res.status(500).json({ message: "Failed to fetch assignments" });
    }
}

exports.__testables__ = {
    parseExcelDate,
    getExcelValue,
    hasValidationRejections,
    buildUploadMessage,
};

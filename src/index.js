/**
 * wvic-data-collector
 *
 * Runs on a Cron Trigger (see wrangler.toml), collects hourly head level
 * and gate flow for the Rice and Willow reservoirs, and upserts readings
 * into a Cloudflare KV namespace (binding: WVIC_DATA), one JSON array per
 * dam, keyed as "readings:rice" / "readings:willow".
 *
 * Data comes from the public JSON API (Delft-FEWS PI web service) that
 * WVIC's own reservoir pages use to draw their "Hourly Data" tables, e.g.
 * https://wvic.com/reservoir/rice#hourly-data. If this breaks, look at
 * the renderFewsTable(...) call in that page's source for the current URL.
 */

// ---------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------

// max_elevation_ft: WVIC's authorized maximum elevation (ft NGVD 1929)
// for each reservoir, from WVIC's published weekly Reservoir Report
// PDFs ("Authorized Reservoir Water Level Limits" table). Confirmed
// stable across a 2023 report and a Jul-2026 report -- a regulatory
// constant, not day-to-day data. Update here if WVIC ever revises it.

const DAMS = {
  rice: { location_id: "RIC", max_elevation_ft: 1463.25 },
  willow: { location_id: "WOW", max_elevation_ft: 1529.35 },
};

const FEWS_URL =
  "https://fews.wvic.com:8443/FewsWebServices/rest/fewspiservice/v1/timeseries";

const HEAD_PARAM = "HW"; // head level, ft NGVD 1929
const FLOW_PARAM = "Q.out"; // gate flow, cfs

// Before this time the API's hourly gate flow is a placeholder 0 for both
// dams (WVIC's own daily flow series shows real, nonzero flow on those
// dates). Only matters when backfilling; real zeros after this are kept.
const HOURLY_FLOW_VALID_FROM = "2026-12-21T02:00:00";

const FETCH_TIMEOUT_MS = 30_000;

// ---------------------------------------------------------------
// Fetching
// ---------------------------------------------------------------

// With no time range given, the API returns roughly the last 24 hours.
// Pass `days` to reach further back (used for backfilling after an outage).
function buildDataUrl(locationId, days) {
  const params = new URLSearchParams([
    ["locationIds", locationId],
    ["parameterIds", HEAD_PARAM],
    ["moduleInstanceIds", "Preprocess_Instrumentation"],
    ["parameterIds", FLOW_PARAM],
    ["moduleInstanceIds", `Import_${locationId}_sim`],
    ["documentFormat", "PI_JSON"],
  ]);
  if (days) {
    const isoSeconds = (ms) => new Date(ms).toISOString().replace(/\.\d+Z$/, "Z");
    const now = Date.now();
    params.set("startTime", isoSeconds(now - days * 24 * 60 * 60 * 1000));
    params.set("endTime", isoSeconds(now));
  }
  return `${FEWS_URL}?${params}`;
}

async function fetchTimeSeries(url) {
  const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
  const body = await res.text();
  try {
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return JSON.parse(body).timeSeries || [];
  } catch (cause) {
    const err = new Error(`Bad response from WVIC API: ${cause.message}`);
    err.diagnostics = { url, status: res.status, bodySnippet: body.slice(0, 600) };
    throw err;
  }
}

// ---------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------

const CENTRAL_TIME = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Chicago",
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

// The API reports UTC. Stored readings are keyed by Central wall-clock
// time as "MM/DD/YYYY HH:MM" (what WVIC's old site published, and what
// consumers of this KV data parse), so convert to that.
function toSiteDatetime(date, time) {
  const parts = {};
  for (const { type, value } of CENTRAL_TIME.formatToParts(new Date(`${date}T${time}Z`))) {
    parts[type] = value;
  }
  return `${parts.month}/${parts.day}/${parts.year} ${parts.hour}:${parts.minute}`;
}

// Joins the head level and gate flow series into one reading per hour.
function readingsFromTimeSeries(timeSeries, locationId) {
  const byDatetime = new Map();

  for (const [param, field] of [
    [HEAD_PARAM, "head_level"],
    [FLOW_PARAM, "gate_flow"],
  ]) {
    const series = timeSeries.find(
      ({ header }) => header.locationId === locationId && header.parameterId === param
    );
    if (!series) throw new Error(`No ${param} series for ${locationId} in WVIC API response`);

    const missing = Number(series.header.missVal);
    for (const { date, time, value, flag } of series.events || []) {
      // Flag 8 = missing/unreliable; WVIC's own page skips these too.
      if (String(flag) === "8" || Number(value) === missing) continue;
      if (
        param === FLOW_PARAM &&
        Number(value) === 0 &&
        `${date}T${time}` < HOURLY_FLOW_VALID_FROM
      ) {
        continue;
      }

      const datetime = toSiteDatetime(date, time);
      if (!byDatetime.has(datetime)) {
        byDatetime.set(datetime, { datetime, head_level: "", gate_flow: "" });
      }
      byDatetime.get(datetime)[field] = String(value);
    }
  }

  return Array.from(byDatetime.values());
}

// ---------------------------------------------------------------
// KV upsert
// ---------------------------------------------------------------

function toFloat(v) {
  if (!v) return null;
  const n = parseFloat(String(v).replace(/,/g, ""));
  return Number.isNaN(n) ? null : n;
}

function parseSiteDate(s) {
  // "MM/DD/YYYY HH:MM" -> Date, for sorting only.
  const [datePart, timePart] = s.split(" ");
  const [mm, dd, yyyy] = datePart.split("/");
  return new Date(`${yyyy}-${mm}-${dd}T${timePart}:00`);
}

async function upsertReadings(env, damKey, readings, maxElevationFt, collectTimeIso) {
  const kvKey = `readings:${damKey}`;
  const existingJson = await env.WVIC_DATA.get(kvKey);
  const existing = existingJson ? JSON.parse(existingJson) : [];
  const byDatetime = new Map(existing.map((r) => [r.datetime, r]));

  let added = 0;
  let updated = 0;

  for (const r of readings) {
    if (!r.head_level && !r.gate_flow) continue; // hour not recorded yet -- skip

    // Don't let a value that's missing this time erase one already stored.
    const prev = byDatetime.get(r.datetime);
    const headLevel = r.head_level || prev?.head_level || "";
    const gateFlow = r.gate_flow || prev?.gate_flow || "";

    const headVal = toFloat(headLevel);
    const row = {
      datetime: r.datetime,
      head_level: headLevel,
      gate_flow: gateFlow,
      feet_below_maximum:
        maxElevationFt != null && headVal != null
          ? Math.round((maxElevationFt - headVal) * 100) / 100
          : null,
      last_updated: collectTimeIso,
    };

    if (prev) {
      if (prev.head_level !== row.head_level || prev.gate_flow !== row.gate_flow) {
        updated++;
      }
    } else {
      added++;
    }
    byDatetime.set(r.datetime, row);
  }

  const merged = Array.from(byDatetime.values()).sort(
    (a, b) => parseSiteDate(a.datetime) - parseSiteDate(b.datetime)
  );

  await env.WVIC_DATA.put(kvKey, JSON.stringify(merged));
  return { added, updated, total: merged.length };
}

// ---------------------------------------------------------------
// Orchestration
// ---------------------------------------------------------------

async function collectDam(env, key, days) {
  const dam = DAMS[key];
  const url = buildDataUrl(dam.location_id, days);
  const timeSeries = await fetchTimeSeries(url);
  const readings = readingsFromTimeSeries(timeSeries, dam.location_id);

  if (readings.length === 0) {
    const err = new Error(`No readings available for ${key}`);
    err.diagnostics = { url };
    throw err;
  }

  const collectTimeIso = new Date().toISOString();
  const result = await upsertReadings(env, key, readings, dam.max_elevation_ft, collectTimeIso);

  // Distinct from the readings themselves: this is "when did we last
  // successfully reach WVIC's API and parse it", updated on every
  // successful collection whether or not WVIC had published anything new.
  // Only written on success -- if scraping starts failing, this value
  // freezes at the last known-good sync rather than lying about it.
  await env.WVIC_DATA.put(`last_synced:${key}`, collectTimeIso);

  return { dam: key, ...result };
}

async function collectAll(env, days) {
  const results = [];
  for (const key of Object.keys(DAMS)) {
    try {
      results.push(await collectDam(env, key, days));
    } catch (err) {
      results.push({
        dam: key,
        error: String(err && err.message ? err.message : err),
        diagnostics: err && err.diagnostics ? err.diagnostics : undefined,
      });
    }
  }
  return results;
}

// ---------------------------------------------------------------
// Entry points
// ---------------------------------------------------------------

export default {
  // Cron Trigger (configured in wrangler.toml) calls this.
  async scheduled(event, env, ctx) {
    ctx.waitUntil(collectAll(env));
  },

  // Manual trigger for testing, e.g.:
  //   curl "https://wvic-data-collector.<you>.workers.dev/trigger?key=YOUR_SECRET"
  // Add &days=N (1-60) to backfill older readings after an outage. WVIC's
  // API only keeps recent history (about 6 weeks as of Dec 2026).
  // Set TRIGGER_SECRET with: wrangler secret put TRIGGER_SECRET
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/trigger") {
      if (!env.TRIGGER_SECRET || url.searchParams.get("key") !== env.TRIGGER_SECRET) {
        return new Response("Unauthorized", { status: 401 });
      }
      const daysParam = url.searchParams.get("days");
      const days = daysParam === null ? undefined : Number(daysParam);
      if (days !== undefined && !(Number.isInteger(days) && days >= 1 && days <= 60)) {
        return new Response("days must be a whole number from 1 to 60", { status: 400 });
      }
      const results = await collectAll(env, days);
      return Response.json(results);
    }

    return new Response(
      "wvic-data-collector is running. GET /trigger?key=... to run a collection manually.",
      { status: 200 }
    );
  },
};

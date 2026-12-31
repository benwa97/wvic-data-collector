/**
 * wvic-data-collector
 *
 * Runs on a Cron Trigger (see wrangler.toml), collects hourly head level
 * and gate flow for the Rice and Willow reservoirs, and upserts readings
 * into a Cloudflare KV namespace (binding: WVIC_DATA), one JSON array per
 * dam, keyed as "readings:rice" / "readings:willow".
 *
 * Also collects WVIC's once-a-day (7 AM Central) records into
 * "daily:rice" / "daily:willow" (storage volume, precipitation, gates,
 * tailwater, ...) and "daily:merrill" (Wisconsin River flow vs. the target
 * WVIC runs the reservoirs to meet). See DAILY_SOURCES for the fields.
 *
 * For the website's seasonal conditions, every few hours it also collects:
 *   "daily:weather"     past daily average air temperatures (Open-Meteo)
 *   "forecast:weather"  the coming week's temperatures and wind (Open-Meteo)
 *   "daily:snow"        snow measured at the National Weather Service's
 *                       observer station at Rice Reservoir (via RCC ACIS)
 * Open-Meteo is free for non-commercial use, with credit:
 * https://open-meteo.com. Its snowfall is modeled and was well off the
 * station's measurements in Dec 2026, so it isn't used for snow.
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

// Once-a-day records. Each field names the API series it comes from: the
// parameter, the module, and (where a parameter has several series) a
// qualifier that picks one out.
const DAILY_SOURCES = {
  rice: { location_id: "RIC", fields: dailyDamFields("RIC", 2) },
  willow: { location_id: "WOW", fields: dailyDamFields("WOW", 3) },
  merrill: {
    location_id: "MER",
    fields: {
      flow_cfs: { param: "Q.obs", module: "Preprocess_USGS", qualifier: "Average Daily" },
      flow_7day_mean_cfs: { param: "Q.obs", module: "Preprocess_USGS", qualifier: "7-day Mean Flow" },
      target_cfs: { param: "Q.out", module: "Target_Flow_Bounds", qualifier: "Official" },
      target_lower_cfs: { param: "Q.out", module: "Target_Flow_Bounds", qualifier: "Lower" },
      target_upper_cfs: { param: "Q.out", module: "Target_Flow_Bounds", qualifier: "Upper" },
    },
  },
};

function dailyDamFields(locationId, gateCount) {
  const observed = "DamTender_Transform"; // read at the dam by WVIC staff
  const calculated = `Import_${locationId}_sim_daily`;
  const fields = {
    head_level: { param: "HW", module: observed }, // ft NGVD 1929
    tailwater_level: { param: "TW", module: observed }, // ft NGVD 1929
    storage_mcf: { param: "Res.vol", module: calculated }, // million cubic ft
    outflow_cfs: { param: "Q.out", module: calculated },
    precip_in: { param: "P.obs", module: observed, convert: mmToInches },
    // WVIC's own measure for balancing storage between reservoirs; they
    // release less from reservoirs whose index is low relative to others.
    index_level: { param: "Index", module: calculated },
  };
  for (let gate = 1; gate <= gateCount; gate++) {
    const qualifier = `Gate_${gate}`;
    fields[`gate_${gate}_opening_in`] = { param: "NO", module: observed, qualifier };
    fields[`gate_${gate}_flow_cfs`] = { param: "QU", module: calculated, qualifier };
  }
  return fields;
}

function mmToInches(mm) {
  return Math.round((mm / 25.4) * 100) / 100;
}

// How far back each daily run looks, to pick up late entries and corrections.
const DAILY_LOOKBACK_DAYS = 7;

const WEATHER_URL = "https://api.open-meteo.com/v1/forecast";
const WEATHER_LOCATION = { latitude: 45.54, longitude: -89.75 }; // Rice, the lake most visitors follow
const WEATHER_MAX_DAYS = 92; // the most history this API offers
const FORECAST_DAYS = 8; // today and the 7 days after it

const SNOW_URL = "https://data.rcc-acis.org/StnData";
const SNOW_STATION = "USC00477142"; // Rice Reservoir Tomahawk

// WVIC is checked every run; these change slowly, so check them less often.
const CONDITIONS_INTERVAL_MS = 3 * 60 * 60 * 1000;

const FETCH_TIMEOUT_MS = 30_000;

// ---------------------------------------------------------------
// Fetching
// ---------------------------------------------------------------

// With no time range given, the API returns roughly the last 24 hours.
// Pass `days` to reach further back (used for backfilling after an outage).
function buildApiUrl(query, days) {
  const params = new URLSearchParams([...query, ["documentFormat", "PI_JSON"]]);
  if (days) {
    const isoSeconds = (ms) => new Date(ms).toISOString().replace(/\.\d+Z$/, "Z");
    const now = Date.now();
    params.set("startTime", isoSeconds(now - days * 24 * 60 * 60 * 1000));
    params.set("endTime", isoSeconds(now));
  }
  return `${FEWS_URL}?${params}`;
}

function buildHourlyUrl(locationId, days) {
  return buildApiUrl(
    [
      ["locationIds", locationId],
      ["parameterIds", HEAD_PARAM],
      ["moduleInstanceIds", "Preprocess_Instrumentation"],
      ["parameterIds", FLOW_PARAM],
      ["moduleInstanceIds", `Import_${locationId}_sim`],
    ],
    days
  );
}

function buildDailyUrl({ location_id, fields }, days) {
  const modules = new Set(Object.values(fields).map((f) => f.module));
  return buildApiUrl(
    [["locationIds", location_id], ...[...modules].map((m) => ["moduleInstanceIds", m])],
    days
  );
}

async function fetchTimeSeries(url) {
  return (await fetchJson(url, "WVIC API")).timeSeries || [];
}

async function fetchJson(url, source, options = {}) {
  const res = await fetch(url, { ...options, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
  const body = await res.text();
  try {
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return JSON.parse(body);
  } catch (cause) {
    const err = new Error(`Bad response from ${source}: ${cause.message}`);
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

// The Central calendar date (YYYY-MM-DD) at a given moment.
function centralDate(ms) {
  const [date, time] = new Date(ms).toISOString().split(/[T.]/);
  const [month, day, year] = toSiteDatetime(date, time).split(" ")[0].split("/");
  return `${year}-${month}-${day}`;
}

// Flag 8 = missing/unreliable; WVIC's own pages skip these too.
function validEvents({ header, events = [] }) {
  const missing = Number(header.missVal);
  return events.filter(
    ({ value, flag }) =>
      String(flag) !== "8" && Number.isFinite(parseFloat(value)) && Number(value) !== missing
  );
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

    for (const { date, time, value } of validEvents(series)) {      if (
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

// Joins a location's daily series into one row per date (YYYY-MM-DD).
// Fields WVIC hasn't reported for a date are left out of that row.
function dailyRowsFromTimeSeries(timeSeries, { location_id, fields }) {
  const byDate = new Map();

  for (const [field, { param, module, qualifier, convert }] of Object.entries(fields)) {
    const series = timeSeries.find(
      ({ header: h }) =>
        h.locationId === location_id &&
        h.parameterId === param &&
        h.moduleInstanceId === module &&
        (!qualifier || (h.qualifierId || []).includes(qualifier))
    );
    if (!series) throw new Error(`No ${field} series for ${location_id} in WVIC API response`);

    for (const { date, value } of validEvents(series)) {
      if (!byDate.has(date)) byDate.set(date, { date });
      byDate.get(date)[field] = convert ? convert(Number(value)) : Number(value);
    }
  }

  return Array.from(byDate.values());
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

async function upsertDaily(env, key, rows) {
  const kvKey = `daily:${key}`;
  const existing = JSON.parse((await env.WVIC_DATA.get(kvKey)) || "[]");
  const byDate = new Map(existing.map((r) => [r.date, r]));

  let added = 0;
  let updated = 0;

  for (const row of rows) {
    const prev = byDate.get(row.date);
    // Merging keeps stored fields that are missing from this response.
    const next = { ...prev, ...row };
    if (!prev) added++;
    else if (Object.keys(next).some((f) => next[f] !== prev[f])) updated++;
    byDate.set(row.date, next);
  }

  // These change about once a day but are checked every run, so only
  // spend a KV write when something is actually different.
  if (added || updated) {
    const merged = Array.from(byDate.values()).sort((a, b) => (a.date < b.date ? -1 : 1));
    await env.WVIC_DATA.put(kvKey, JSON.stringify(merged));
  }
  return { added, updated, total: byDate.size };
}

// ---------------------------------------------------------------
// Orchestration
// ---------------------------------------------------------------

async function collectDam(env, key, days) {
  const dam = DAMS[key];
  const url = buildHourlyUrl(dam.location_id, days);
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

async function collectDaily(env, key, days = DAILY_LOOKBACK_DAYS) {
  const source = DAILY_SOURCES[key];
  const url = buildDailyUrl(source, days);
  const rows = dailyRowsFromTimeSeries(await fetchTimeSeries(url), source);
  return { daily: key, ...(await upsertDaily(env, key, rows)) };
}

// Runs a conditions collector if it's due. Manual backfills always run.
async function collectIfDue(env, key, days, collect) {
  const syncKey = `last_synced:${key}`;
  const last = Date.parse((await env.WVIC_DATA.get(syncKey)) || "");
  if (!days && Date.now() - last < CONDITIONS_INTERVAL_MS) {
    return { daily: key, skipped: "checked recently" };
  }
  const result = await collect(env, days);
  await env.WVIC_DATA.put(syncKey, new Date().toISOString());
  return { daily: key, ...result };
}

// Finished days go into the daily history; today onward is the forecast.
// The first run reaches back as far as the API allows.
async function collectWeather(env, days) {
  const isFirstRun = !(await env.WVIC_DATA.get("daily:weather"));
  const params = new URLSearchParams({
    ...WEATHER_LOCATION,
    daily: "temperature_2m_mean,wind_speed_10m_max,wind_gusts_10m_max,wind_direction_10m_dominant",
    temperature_unit: "fahrenheit",
    wind_speed_unit: "mph",
    timezone: "America/Chicago",
    past_days: isFirstRun ? WEATHER_MAX_DAYS : days || DAILY_LOOKBACK_DAYS,
    forecast_days: FORECAST_DAYS,
  });
  const { daily } = await fetchJson(`${WEATHER_URL}?${params}`, "Open-Meteo");
  if (!daily?.time || !daily.temperature_2m_mean) throw new Error("No daily temperatures in Open-Meteo response");

  const today = centralDate(Date.now());
  const rows = daily.time.map((date, i) => ({
    date,
    avg_temp_f: daily.temperature_2m_mean[i],
    wind_max_mph: daily.wind_speed_10m_max?.[i],
    wind_gust_mph: daily.wind_gusts_10m_max?.[i],
    wind_from_deg: daily.wind_direction_10m_dominant?.[i],
  }));
  const history = rows
    .filter((r) => r.date < today && Number.isFinite(r.avg_temp_f))
    .map(({ date, avg_temp_f }) => ({ date, avg_temp_f }));

  const result = await upsertDaily(env, "weather", history);
  await env.WVIC_DATA.put("forecast:weather", JSON.stringify(rows.filter((r) => r.date >= today)));
  return result;
}

// Each day's reading is taken in the morning and covers the 24 hours before.
async function collectSnow(env, days = DAILY_LOOKBACK_DAYS) {
  const dayMs = 24 * 60 * 60 * 1000;
  const { data } = await fetchJson(SNOW_URL, "RCC ACIS", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      sid: SNOW_STATION,
      sdate: centralDate(Date.now() - days * dayMs),
      edate: centralDate(Date.now()),
      elems: ["snow", "snwd"],
    }),
  });
  if (!Array.isArray(data)) throw new Error("No snow data in RCC ACIS response");

  // "M" means not reported; "T" is a trace, too little to measure.
  const toInches = (v) => (v === "T" ? 0 : parseFloat(v));
  const rows = [];
  for (const [date, snowfall, depth] of data) {
    const row = { date };
    if (Number.isFinite(toInches(snowfall))) row.snowfall_in = toInches(snowfall);
    if (Number.isFinite(toInches(depth))) row.depth_in = toInches(depth);
    if (Object.keys(row).length > 1) rows.push(row);
  }
  return upsertDaily(env, "snow", rows);
}

async function collectAll(env, days) {
  const jobs = [
    ...Object.keys(DAMS).map((key) => [{ dam: key }, () => collectDam(env, key, days)]),
    ...Object.keys(DAILY_SOURCES).map((key) => [{ daily: key }, () => collectDaily(env, key, days)]),
    [{ daily: "weather" }, () => collectIfDue(env, "weather", days, collectWeather)],
    [{ daily: "snow" }, () => collectIfDue(env, "snow", days, collectSnow)],
  ];

  const results = [];
  for (const [label, run] of jobs) {
    // One failing source shouldn't stop the others.
    try {
      results.push(await run());
    } catch (err) {
      const failure = {
        ...label,
        error: String(err && err.message ? err.message : err),
        diagnostics: err && err.diagnostics ? err.diagnostics : undefined,
      };
      console.error("Collection failed:", JSON.stringify(failure));
      results.push(failure);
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

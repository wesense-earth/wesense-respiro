/**
 * The data behind a map visualisation: one value per sensor per time step, read from this
 * station's database (read-only). Each day is cached and rebuilt when its readings, the
 * indoor/outdoor labels or this code change.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { AREAS, METRICS, STEPS, median } = require('../public/vis-core');
const { sameSetting } = require('./deployment-setting');
const { seaLevelPressure } = require('./sea-level');

const MAX_DAYS = { hour: 31, day: 366, month: 1096 };
const DAY = 86400;

const codeHash = () => [__filename, require.resolve('./deployment-setting'), require.resolve('./sea-level')]
    .reduce((h, f) => h.update(fs.readFileSync(f)), crypto.createHash('sha256')).digest('hex').slice(0, 12);

const epoch = date => Date.parse(`${date}T00:00:00Z`) / 1000;
const isoDate = time => new Date(time * 1000).toISOString().slice(0, 10);

/** Validates a request. `to` is not included. Throws an Error with a message for the caller. */
function parseSettings({ metric, area, from, to, step = 'hour' }) {
    const realDate = d => typeof d === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(d) && isoDate(epoch(d) || 0) === d;
    if (!Object.hasOwn(METRICS, metric) || !Object.hasOwn(AREAS, area) || !Object.hasOwn(STEPS, step)) {
        throw new Error(`metric is one of ${Object.keys(METRICS)}, area one of ${Object.keys(AREAS)}, step one of ${Object.keys(STEPS)}`);
    }
    if (!realDate(from) || !realDate(to) || from >= to) throw new Error('from and to are dates (YYYY-MM-DD), from before to');
    const days = (epoch(to) - epoch(from)) / DAY;
    if (days > MAX_DAYS[step]) throw new Error(`${STEPS[step].title} steps cover at most ${MAX_DAYS[step]} days`);
    return { metric, area, from, to, step };
}

async function rowsOf(db, query, query_params) {
    const result = await db.query({ query, query_params, format: 'JSONCompactEachRow' });
    return result.json();
}

/** Sensor rows [device, time, value, lat, lon] for each requested day, from cache or the database. */
async function dailyRows(db, { metric, area, from, to, step }, cacheDir) {
    const grain = step === 'hour' ? 'hour' : 'day';
    const counts = new Map(await rowsOf(db, `
        SELECT toString(toDate(timestamp, 'UTC')) AS d, toString(count())
        FROM wesense.sensor_readings
        WHERE reading_type = {metric:String} AND timestamp >= {from:Date} AND timestamp < {to:Date}
        GROUP BY d`, { metric, from, to }));
    const chosen = metric === 'pressure'
        ? `deployment_type IN ('MOBILE', 'PORTABLE')`
        : `deployment_type IN ('OUTDOOR', 'MIXED')`;
    const [[labels]] = await rowsOf(db, `
        SELECT toString(groupBitXor(cityHash64(device_id))) FROM wesense.device_deployment_types WHERE ${chosen}`, {});
    const code = codeHash();
    const file = day => path.join(cacheDir, `${metric}-${area}-${grain}-${day}.json`);
    const byDay = new Map();
    const missing = [];
    for (const day of [...counts.keys()].sort()) {
        const fingerprint = `${counts.get(day)}-${labels}-${code}`;
        let cached = null;
        if (fs.existsSync(file(day))) cached = JSON.parse(fs.readFileSync(file(day), 'utf8'));
        if (cached?.fingerprint === fingerprint) byDay.set(day, cached.rows);
        else missing.push({ day, fingerprint });
    }
    if (!missing.length) return byDay;

    const pressure = metric === 'pressure' ? seaLevelPressure() : null;
    const b = AREAS[area];
    const bucket = grain === 'hour' ? `toStartOfHour(timestamp, 'UTC')` : `toStartOfDay(timestamp, 'UTC')`;
    const rows = await rowsOf(db, `
        SELECT device_id,
               toUnixTimestamp(${bucket}) AS bucket,
               round(median(${pressure ? pressure.value : 'value'}), 2) AS reading,
               round(median(latitude), 5) AS mid_lat,
               round(median(longitude), 5) AS mid_lon
        FROM wesense.sensor_readings
        WHERE reading_type = {metric:String}
          AND timestamp >= {first:Date} AND timestamp < {after:Date}
          AND has({days:Array(String)}, toString(toDate(timestamp, 'UTC')))
          AND latitude BETWEEN ${b.south} AND ${b.north} AND longitude BETWEEN ${b.west} AND ${b.east}
          AND latitude != 0 AND longitude != 0
          AND ${sameSetting()}
          AND device_id ${pressure ? 'NOT IN' : 'IN'} (SELECT device_id FROM wesense.device_deployment_types WHERE ${chosen})
          ${pressure ? `AND ${pressure.condition}` : ''}
        GROUP BY device_id, bucket
        ORDER BY device_id, bucket`,
    { metric, first: missing[0].day, after: isoDate(epoch(missing[missing.length - 1].day) + DAY), days: missing.map(m => m.day) });

    for (const { day } of missing) byDay.set(day, []);
    for (const row of rows) byDay.get(isoDate(Number(row[1])))?.push(row);
    fs.mkdirSync(cacheDir, { recursive: true });
    for (const { day, fingerprint } of missing) {
        fs.writeFileSync(file(day), JSON.stringify({ fingerprint, rows: byDay.get(day) }));
    }
    return byDay;
}

function timeSteps({ from, to, step }) {
    const times = [];
    if (step === 'month') {
        const date = new Date(`${from.slice(0, 7)}-01T00:00:00Z`);
        for (; date.getTime() / 1000 < epoch(to); date.setUTCMonth(date.getUTCMonth() + 1)) times.push(date.getTime() / 1000);
    } else {
        for (let t = epoch(from); t < epoch(to); t += step === 'hour' ? 3600 : DAY) times.push(t);
    }
    return times;
}

async function loadData(db, settings, cacheDir) {
    const byDay = await dailyRows(db, settings, cacheDir);
    const times = timeSteps(settings);
    const index = new Map(times.map((t, i) => [t, i]));
    const monthOf = t => Date.parse(`${isoDate(t).slice(0, 7)}-01T00:00:00Z`) / 1000;
    const devices = new Map();
    for (const rows of byDay.values()) {
        for (const [id, time, value, lat, lon] of rows) {
            const i = index.get(settings.step === 'month' ? monthOf(Number(time)) : Number(time));
            if (i === undefined) continue;
            if (!devices.has(id)) devices.set(id, { lats: [], lons: [], found: times.map(() => []) });
            const d = devices.get(id);
            d.found[i].push(Number(value));
            d.lats.push(Number(lat));
            d.lons.push(Number(lon));
        }
    }
    // Device ids stay on the station: the drawing needs only where each sensor is
    const sensors = [...devices.values()].map(d => ({
        lat: median(d.lats),
        lon: median(d.lons),
        values: d.found.map(f => f.length ? Math.round(median(f) * 100) / 100 : null)
    }));
    return { settings: { ...settings, code: codeHash() }, times, sensors };
}

module.exports = { parseSettings, loadData };

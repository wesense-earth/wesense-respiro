#!/usr/bin/env node
/**
 * Renders an animated map (MP4) of actual temperature or sea-level pressure from this station's
 * database, and a page that plays it and shows the sensors behind any point. Read-only. The
 * input data and settings are saved beside the video, and --input renders the same files again
 * from that data without a database.
 *
 *   node src/render.js --metric pressure --from 2026-12-01 --to 2026-12-08 --area europe
 *   node src/render.js --input data/renders/<name>.json.gz
 */
require('dotenv').config();
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { spawn } = require('child_process');
const { once } = require('events');
const { parseArgs } = require('util');
const { createCanvas, GlobalFonts } = require('@napi-rs/canvas');

const scales = require('../public/colour-scales');
const { sameSetting } = require('./deployment-setting');
const { seaLevelPressure } = require('./sea-level');

const AREAS = {
    europe: { west: -12, east: 35, south: 36, north: 66, title: 'Europe' },
    'north-america': { west: -128, east: -64, south: 23, north: 55, title: 'North America' },
    nz: { west: 165, east: 179, south: -48, north: -33, title: 'Aotearoa New Zealand' },
    australia: { west: 112, east: 155, south: -44, north: -10, title: 'Australia' }
};
const METRICS = {
    temperature: { title: 'Outdoor temperature', unit: '°C' },
    pressure: { title: 'Air pressure at sea level', unit: 'hPa' }
};

const SIZE = 1080;
const CELL = 4;              // grid cell, pixels
const RADIUS_KM = 150;       // a cell further than this from every sensor stays blank
const NEAREST = 8;           // a cell is the median of at most this many nearby sensors
const WINDOW_HOURS = 1;      // each frame takes readings within this many hours either side
const FPS = 12;
const BAND = 120;            // pixels kept clear at the bottom for the colour key
const CHECK_KM = 250;        // sensors within this distance vouch for each other
const CHECK_MIN = 3;
const CHECK_GAP = { pressure: 8, temperature: 8 }; // largest lasting disagreement (hPa, °C)

async function fetchRows({ metric, area, from, to }) {
    const ClickHouseClient = require('./clickhouse-client');
    const db = new ClickHouseClient();
    if (!await db.connect()) throw new Error('Cannot connect to ClickHouse; set CLICKHOUSE_HOST and CLICKHOUSE_PASSWORD');

    const pressure = metric === 'pressure' ? seaLevelPressure() : null;
    const labels = metric === 'pressure'
        ? `device_id NOT IN (SELECT device_id FROM wesense.device_deployment_types WHERE deployment_type IN ('MOBILE', 'PORTABLE'))`
        : `device_id IN (SELECT device_id FROM wesense.device_deployment_types WHERE deployment_type IN ('OUTDOOR', 'MIXED'))`;
    const b = AREAS[area];
    try {
        const result = await db.query({
            query: `
                SELECT device_id,
                       toUnixTimestamp(toStartOfHour(timestamp)) AS hour,
                       round(median(${pressure ? pressure.value : 'value'}), 2) AS reading,
                       round(median(latitude), 3) AS mid_lat,
                       round(median(longitude), 3) AS mid_lon
                FROM wesense.sensor_readings
                WHERE reading_type = {metric:String}
                  AND timestamp >= {from:Date} AND timestamp < {to:Date}
                  AND latitude BETWEEN ${b.south} AND ${b.north} AND longitude BETWEEN ${b.west} AND ${b.east}
                  AND latitude != 0 AND longitude != 0
                  AND ${sameSetting()}
                  AND ${labels}
                  ${pressure ? `AND ${pressure.condition}` : ''}
                GROUP BY device_id, hour
                ORDER BY device_id, hour`,
            query_params: { metric, from, to },
            format: 'JSONCompactEachRow'
        });
        return await result.json();
    } finally {
        await db.disconnect();
    }
}

const mercator = lat => Math.log(Math.tan(Math.PI / 4 + lat * Math.PI / 360));

function projection(b) {
    const x0 = b.west * Math.PI / 180, x1 = b.east * Math.PI / 180;
    const y0 = mercator(b.south), y1 = mercator(b.north);
    const height = SIZE - BAND;
    const scale = Math.min(SIZE / (x1 - x0), height / (y1 - y0));
    const left = (SIZE - (x1 - x0) * scale) / 2, top = (height - (y1 - y0) * scale) / 2;
    return {
        project: (lon, lat) => [left + (lon * Math.PI / 180 - x0) * scale, top + (y1 - mercator(lat)) * scale],
        unproject: (x, y) => [
            (x0 + (x - left) / scale) * 180 / Math.PI,
            (2 * Math.atan(Math.exp(y1 - (y - top) / scale)) - Math.PI / 2) * 180 / Math.PI
        ]
    };
}

const median = values => {
    const v = values.slice().sort((a, b) => a - b);
    const m = v.length >> 1;
    return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
};

const kmBetween = (a, b) => Math.hypot((a.lat - b.lat) * 110.57,
    (a.lon - b.lon) * 111.32 * Math.cos((a.lat + b.lat) * Math.PI / 360));

/**
 * A faulty sensor, or a pressure sensor with a wrong altitude, sits a constant
 * amount away from everything around them. Their typical gap to their neighbours over the whole
 * period finds them, while a passing storm, which moves neighbours together, does not. A sensor
 * with too few neighbours cannot be checked and is left out.
 */
function agreeingWithNeighbours(sensors, gap) {
    return sensors.filter(s => {
        const near = sensors.filter(o => o !== s && Math.abs(o.lat - s.lat) < CHECK_KM / 110 && kmBetween(s, o) <= CHECK_KM);
        const gaps = [];
        for (const [hour, value] of s.values) {
            const others = near.map(o => o.values.get(hour)).filter(v => v !== undefined);
            if (others.length >= CHECK_MIN) gaps.push(value - median(others));
        }
        return gaps.length > 0 && Math.abs(median(gaps)) <= gap;
    });
}

/** A sensor's reading for one frame: the median of those within WINDOW_HOURS, or null. */
function valueAt(sensor, time) {
    const near = [];
    for (let h = -WINDOW_HOURS; h <= WINDOW_HOURS; h++) {
        const v = sensor.values.get(time + h * 3600);
        if (v !== undefined) near.push(v);
    }
    return near.length ? median(near) : null;
}

/** The page that plays the video and shows the sensors behind a clicked point. */
function writePage({ settings }, sensors, proj, file) {
    const start = Date.parse(`${settings.from}T00:00:00Z`) / 1000;
    const hours = (Date.parse(`${settings.to}T00:00:00Z`) / 1000 - start) / 3600;
    const data = {
        ...METRICS[settings.metric],
        video: `${path.basename(file, '.html')}.mp4`,
        fps: FPS, size: SIZE, nearest: NEAREST, start, hours,
        sensors: sensors.map(s => {
            const [x, y] = proj.project(s.lon, s.lat);
            // RADIUS_KM in pixels at this latitude
            const r = Math.abs(proj.project(s.lon, s.lat + 1)[1] - y) * RADIUS_KM / 110.57;
            return {
                x: Math.round(x), y: Math.round(y), r: Math.round(r),
                values: Array.from({ length: hours }, (_, h) => valueAt(s, start + h * 3600))
            };
        })
    };
    const template = fs.readFileSync(path.join(__dirname, 'animation-page.html'), 'utf8');
    fs.writeFileSync(file, template.replace('__DATA__', () => JSON.stringify(data)));
}

/** For each grid cell, the nearest sensors within RADIUS_KM, closest first. */
function neighbours(sensors, proj) {
    const cells = [];
    for (let y = 0; y < SIZE; y += CELL) {
        for (let x = 0; x < SIZE; x += CELL) {
            const [lon, lat] = proj.unproject(x + CELL / 2, y + CELL / 2);
            const kx = 111.32 * Math.cos(lat * Math.PI / 180);
            const near = [];
            sensors.forEach((s, i) => {
                const dy = (s.lat - lat) * 110.57;
                if (Math.abs(dy) > RADIUS_KM) return;
                const dx = (s.lon - lon) * kx;
                const d = dx * dx + dy * dy;
                if (d <= RADIUS_KM * RADIUS_KM) near.push([d, i]);
            });
            // Keep every candidate: a sensor silent in one hour must not blank the cell
            if (near.length) cells.push({ x, y, near: near.sort((a, b) => a[0] - b[0]).map(n => n[1]) });
        }
    }
    return cells;
}

function drawOutlines(ctx, proj) {
    const geo = JSON.parse(fs.readFileSync(path.join(__dirname, '../public/countries.geojson'), 'utf8'));
    ctx.beginPath();
    for (const { geometry } of geo.features) {
        const polygons = geometry.type === 'Polygon' ? [geometry.coordinates] : geometry.coordinates;
        for (const ring of polygons.flat()) {
            ring.forEach(([lon, lat], i) => {
                const [x, y] = proj.project(lon, Math.max(-85, Math.min(85, lat)));
                ctx[i ? 'lineTo' : 'moveTo'](x, y);
            });
        }
    }
    ctx.strokeStyle = 'rgba(255,255,255,0.55)';
    ctx.lineWidth = 1;
    ctx.stroke();
}

function drawLabels(ctx, settings, time, sensorCount) {
    const { metric, area } = settings;
    ctx.fillStyle = '#000';
    ctx.fillRect(0, SIZE - BAND, SIZE, BAND);
    const text = (s, x, y, size, align = 'left') => {
        ctx.font = `bold ${size}px DejaVu`;
        ctx.textAlign = align;
        ctx.lineWidth = size / 6;
        ctx.strokeStyle = '#000';
        ctx.strokeText(s, x, y);
        ctx.fillStyle = '#fff';
        ctx.fillText(s, x, y);
    };
    text(`${METRICS[metric].title} (${METRICS[metric].unit})`, 24, 46, 28);
    text(AREAS[area].title, 24, 80, 22);
    const iso = new Date(time * 1000).toISOString();
    text(iso.slice(0, 10), SIZE - 24, 50, 36, 'right');
    text(`${iso.slice(11, 16)} UTC`, SIZE - 24, 86, 24, 'right');
    text('wesense.earth', SIZE - 24, SIZE - 20, 30, 'right');
    text(`${sensorCount} community sensors · CC-BY 4.0`, 24, SIZE - 20, 18);

    const all = scales.legend(metric);
    // Show only the temperature bands that weather in these areas can reach
    const legend = metric === 'temperature' ? all.filter(s => +s.value >= -30 && +s.value <= 45) : all;
    const width = (SIZE - 48) / legend.length;
    legend.forEach((step, i) => {
        ctx.fillStyle = step.color;
        ctx.fillRect(24 + i * width, SIZE - 98, width, 16);
        // A number marks the boundary it sits under; the last band is everything above
        if (i < legend.length - 1) text(`${parseFloat(step.value.replace(/</g, ''))}`, 24 + (i + 1) * width, SIZE - 58, 16, 'center');
    });
}

async function renderVideo(snapshot, base) {
    const { settings, rows } = snapshot;
    const file = `${base}.mp4`;
    if (!GlobalFonts.registerFromPath(path.join(__dirname, 'fonts', 'DejaVuSans-Bold.ttf'), 'DejaVu')) {
        throw new Error('Cannot load src/fonts/DejaVuSans-Bold.ttf');
    }

    const byDevice = new Map();
    for (const [id, hour, value, lat, lon] of rows) {
        if (!byDevice.has(id)) byDevice.set(id, { values: new Map(), lats: [], lons: [] });
        const s = byDevice.get(id);
        s.values.set(Number(hour), Number(value));
        s.lats.push(Number(lat));
        s.lons.push(Number(lon));
    }
    let sensors = [...byDevice.values()].map(s => ({ values: s.values, lat: median(s.lats), lon: median(s.lons) }));
    const before = sensors.length;
    sensors = agreeingWithNeighbours(sensors, CHECK_GAP[settings.metric]);
    console.log(`${before - sensors.length} of ${before} sensors left out: they disagree with their neighbours or have none`);
    if (!sensors.length) throw new Error('No readings match; choose another range or area');

    const proj = projection(AREAS[settings.area]);
    const cells = neighbours(sensors, proj);
    writePage(snapshot, sensors, proj, `${base}.html`);
    const canvas = createCanvas(SIZE, SIZE);
    const ctx = canvas.getContext('2d');

    const ffmpeg = spawn('ffmpeg', ['-v', 'error', '-y', '-f', 'image2pipe', '-framerate', String(FPS), '-i', '-',
        '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', file], { stdio: ['pipe', 'inherit', 'inherit'] });
    const done = once(ffmpeg, 'close');

    const start = Date.parse(`${settings.from}T00:00:00Z`) / 1000;
    const end = Date.parse(`${settings.to}T00:00:00Z`) / 1000;
    for (let time = start; time < end; time += 3600) {
        const now = sensors.map(s => valueAt(s, time));

        ctx.fillStyle = '#000';
        ctx.fillRect(0, 0, SIZE, SIZE);
        for (const cell of cells) {
            const values = [];
            for (const i of cell.near) {
                if (now[i] !== null && values.push(now[i]) === NEAREST) break;
            }
            if (!values.length) continue;
            ctx.fillStyle = scales.colourFor(settings.metric, median(values));
            ctx.fillRect(cell.x, cell.y, CELL, CELL);
        }
        drawOutlines(ctx, proj);
        drawLabels(ctx, settings, time, now.filter(v => v !== null).length);

        if (!ffmpeg.stdin.write(canvas.toBuffer('image/png'))) await once(ffmpeg.stdin, 'drain');
    }
    ffmpeg.stdin.end();
    const [code] = await done;
    if (code !== 0) throw new Error(`ffmpeg exited with code ${code}`);
}

async function main() {
    const { values: args } = parseArgs({
        options: {
            metric: { type: 'string' }, area: { type: 'string' }, from: { type: 'string' },
            to: { type: 'string' }, input: { type: 'string' }, out: { type: 'string', default: 'data/renders' }
        }
    });

    const code = crypto.createHash('sha256');
    for (const f of [__filename, require.resolve('../public/colour-scales'), require.resolve('./sea-level'),
        require.resolve('./deployment-setting'), path.join(__dirname, 'animation-page.html')]) code.update(fs.readFileSync(f));
    const codeHash = code.digest('hex').slice(0, 12);

    let snapshot;
    if (args.input) {
        snapshot = JSON.parse(zlib.gunzipSync(fs.readFileSync(args.input)));
        if (snapshot.settings.code !== codeHash) {
            console.warn(`Note: this data was rendered with code ${snapshot.settings.code}; this is ${codeHash}`);
        }
    } else {
        const day = /^\d{4}-\d{2}-\d{2}$/;
        if (!METRICS[args.metric] || !AREAS[args.area] || !day.test(args.from) || !day.test(args.to) || args.from >= args.to) {
            throw new Error(`Usage: --metric ${Object.keys(METRICS).join('|')} --area ${Object.keys(AREAS).join('|')} --from YYYY-MM-DD --to YYYY-MM-DD (to is not included)`);
        }
        const settings = { metric: args.metric, area: args.area, from: args.from, to: args.to, code: codeHash };
        snapshot = { settings, rows: await fetchRows(settings) };
    }

    const { metric, area, from, to } = snapshot.settings;
    fs.mkdirSync(args.out, { recursive: true });
    const base = path.join(args.out, `${metric}-${area}-${from}-${to}`);
    if (!args.input) fs.writeFileSync(`${base}.json.gz`, zlib.gzipSync(JSON.stringify(snapshot)));
    await renderVideo(snapshot, base);
    console.log(`${base}.mp4 (${snapshot.rows.length} sensor-hours)`);
}

if (require.main === module) {
    main().catch(error => {
        console.error(error.message);
        process.exit(1);
    });
}

module.exports = { agreeingWithNeighbours };

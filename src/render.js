#!/usr/bin/env node
/**
 * Exports a map visualisation as an MP4, drawn by the same code as the Visualisations tab,
 * with the data it was drawn from saved beside it. --input draws a saved data file (from here
 * or downloaded from the tab) without a database.
 *
 *   node src/render.js --metric pressure --area europe --from 2026-12-01 --to 2026-12-08 [--step hour]
 *   node src/render.js --input data/renders/<name>.json
 */
require('dotenv').config();
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { spawn } = require('child_process');
const { once } = require('events');
const { parseArgs } = require('util');
const { createCanvas, GlobalFonts } = require('@napi-rs/canvas');

const core = require('../public/vis-core');
const { parseSettings, loadData } = require('./visualisation-data');

async function renderVideo(data, file, confirmedOnly) {
    if (!GlobalFonts.registerFromPath(path.join(__dirname, '../public/fonts/DejaVuSans-Bold.ttf'), 'DejaVu')) {
        throw new Error('Cannot load public/fonts/DejaVuSans-Bold.ttf');
    }
    if (!data.sensors.length) throw new Error('No readings match; choose another range or area');
    const geo = JSON.parse(fs.readFileSync(path.join(__dirname, '../public/countries.geojson'), 'utf8'));
    const prepared = core.prepare(data);
    const canvas = createCanvas(core.SIZE, core.SIZE);
    const ctx = canvas.getContext('2d');

    const ffmpeg = spawn('ffmpeg', ['-v', 'error', '-y', '-f', 'image2pipe', '-framerate', String(core.STEPS[data.settings.step].fps),
        '-i', '-', '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', file], { stdio: ['pipe', 'inherit', 'inherit'] });
    const done = once(ffmpeg, 'close');
    for (let i = 0; i < data.times.length; i++) {
        core.draw(ctx, prepared, i, { geo, confirmedOnly });
        if (!ffmpeg.stdin.write(canvas.toBuffer('image/png'))) await once(ffmpeg.stdin, 'drain');
    }
    ffmpeg.stdin.end();
    const [code] = await done;
    if (code !== 0) throw new Error(`ffmpeg exited with code ${code}`);
}

async function main() {
    const { values: args } = parseArgs({
        options: {
            metric: { type: 'string' }, area: { type: 'string' }, from: { type: 'string' }, to: { type: 'string' },
            step: { type: 'string' }, input: { type: 'string' }, out: { type: 'string', default: 'data/renders' },
            'confirmed-only': { type: 'boolean' }
        }
    });

    let data;
    if (args.input) {
        const bytes = fs.readFileSync(args.input);
        data = core.checkData(JSON.parse(args.input.endsWith('.gz') ? zlib.gunzipSync(bytes) : bytes));
    } else {
        const settings = parseSettings(args);
        const ClickHouseClient = require('./clickhouse-client');
        const db = new ClickHouseClient();
        if (!await db.connect()) throw new Error('Cannot connect to ClickHouse; set CLICKHOUSE_HOST and CLICKHOUSE_PASSWORD');
        try {
            data = await loadData(db, settings, 'data/vis-cache');
        } finally {
            await db.disconnect();
        }
    }

    const { metric, area, from, to, step } = data.settings;
    fs.mkdirSync(args.out, { recursive: true });
    const base = path.join(args.out, `${metric}-${area}-${from}-${to}-${step}`);
    if (!args.input) fs.writeFileSync(`${base}.json`, JSON.stringify(data));
    await renderVideo(data, `${base}.mp4`, args['confirmed-only']);
    console.log(`${base}.mp4 (${data.sensors.length} sensors, ${data.times.length} frames)`);
}

main().catch(error => {
    console.error(error.message);
    process.exit(1);
});

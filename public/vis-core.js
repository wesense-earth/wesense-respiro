// Map visualisations: confidence levels and drawing, shared by the browser and the MP4 export.
(function (factory) {
    if (typeof module === 'object') module.exports = factory(require('./colour-scales'));
    else window.VisCore = factory(window.ColourScales);
})(function (scales) {
    const AREAS = {
        europe: { west: -12, east: 35, south: 36, north: 66, title: 'Europe' },
        'north-america': { west: -128, east: -64, south: 23, north: 55, title: 'North America' },
        nz: { west: 165, east: 179, south: -48, north: -33, title: 'Aotearoa New Zealand' },
        australia: { west: 112, east: 155, south: -44, north: -10, title: 'Australia' }
    };
    // tolerance: how far apart two readings may be and still confirm each other
    const METRICS = {
        temperature: { title: 'Outdoor temperature', unit: '°C', tolerance: 3 },
        pressure: { title: 'Air pressure at sea level', unit: 'hPa', tolerance: 3 }
    };
    const STEPS = { hour: { title: 'Hourly', fps: 12 }, day: { title: 'Daily', fps: 6 }, month: { title: 'Monthly', fps: 2 } };
    const LEVELS = [0.01, 1, 10, 100]; // km, finest first
    const CONFIRMERS = 2;              // other sensors that must agree
    const SIZE = 1080, BAND = 140, CELL = 4, NEAREST = 8;

    const median = values => {
        const v = values.slice().sort((a, b) => a - b);
        const m = v.length >> 1;
        return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
    };
    const kmBetween = (a, b) => Math.hypot((a.lat - b.lat) * 110.57,
        (a.lon - b.lon) * 111.32 * Math.cos((a.lat + b.lat) * Math.PI / 360));
    const levelName = km => km < 1 ? `${km * 1000} m` : `${km} km`;

    /** Throws unless the data (possibly from a file someone was sent) is safe to draw. */
    function checkData(data) {
        const { settings, times, sensors } = data || {};
        const number = v => typeof v === 'number' && Number.isFinite(v);
        const day = /^\d{4}-\d{2}-\d{2}$/;
        if (!settings || !METRICS[settings.metric] || !AREAS[settings.area] || !STEPS[settings.step]
            || !day.test(settings.from) || !day.test(settings.to)
            || !Array.isArray(times) || !times.every(number) || !Array.isArray(sensors)
            || !sensors.every(s => number(s.lat) && number(s.lon) && Array.isArray(s.values)
                && s.values.length === times.length && s.values.every(v => v === null || number(v)))) {
            throw new Error('This is not a WeSense visualisation data file');
        }
        return data;
    }

    /** For each sensor, the other sensors within the coarsest level, nearest first. */
    function neighbourLists(sensors) {
        const reach = LEVELS[LEVELS.length - 1];
        return sensors.map((s, i) => {
            const near = [];
            sensors.forEach((o, j) => {
                if (i === j || Math.abs(o.lat - s.lat) * 110 > reach) return;
                const km = kmBetween(s, o);
                if (km <= reach) near.push([j, km]);
            });
            return near.sort((a, b) => a[1] - b[1]);
        });
    }

    /** The finest level at which each sensor's value is confirmed, or null. */
    function confidence(values, near, tolerance) {
        return values.map((value, i) => {
            if (value === null) return null;
            let agreeing = 0;
            for (const [j, km] of near[i]) {
                if (values[j] !== null && Math.abs(values[j] - value) <= tolerance && ++agreeing === CONFIRMERS) {
                    return LEVELS.find(level => km <= level);
                }
            }
            return null;
        });
    }

    const mercator = lat => Math.log(Math.tan(Math.PI / 4 + lat * Math.PI / 360));

    function projection(area) {
        const x0 = area.west * Math.PI / 180, x1 = area.east * Math.PI / 180;
        const y0 = mercator(area.south), y1 = mercator(area.north);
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

    /** Everything about the data that does not change from frame to frame. */
    function prepare(data) {
        const proj = projection(AREAS[data.settings.area]);
        const reach = LEVELS[LEVELS.length - 1];
        const placed = data.sensors.map(s => {
            const [x, y] = proj.project(s.lon, s.lat);
            // pixels per kilometre at this latitude
            const pxPerKm = Math.abs(proj.project(s.lon, s.lat + 0.1)[1] - y) / 11.057;
            return { ...s, x, y, pxPerKm };
        });
        const cells = [];
        for (let y = 0; y < SIZE - BAND; y += CELL) {
            for (let x = 0; x < SIZE; x += CELL) {
                const [lon, lat] = proj.unproject(x + CELL / 2, y + CELL / 2);
                const near = [];
                placed.forEach((s, i) => {
                    if (Math.abs(s.lat - lat) * 110 > reach) return;
                    const km = kmBetween(s, { lat, lon });
                    if (km <= reach) near.push([km, i]);
                });
                if (near.length) cells.push({ x, y, near: near.sort((a, b) => a[0] - b[0]).map(n => n[1]) });
            }
        }
        return { data, proj, sensors: placed, near: neighbourLists(placed), cells };
    }

    /** A sensor's value in one frame. Hourly frames take an hour either side. */
    function valueAt(settings, sensor, index) {
        const reach = settings.step === 'hour' ? 1 : 0;
        const found = sensor.values.slice(Math.max(0, index - reach), index + reach + 1).filter(v => v !== null);
        return found.length ? median(found) : null;
    }

    /** Values and confidence levels for one frame. */
    function frameAt(prepared, index) {
        const values = prepared.sensors.map(s => valueAt(prepared.data.settings, s, index));
        return { values, levels: confidence(values, prepared.near, METRICS[prepared.data.settings.metric].tolerance) };
    }

    /** Share of the sensors reporting in this frame at each finest level, as percentages. */
    function shares({ values, levels }) {
        const reporting = values.filter(v => v !== null).length;
        const percent = n => reporting ? Math.round(100 * n / reporting) : 0;
        return {
            reporting,
            levels: LEVELS.slice().reverse().map(level => [level, percent(levels.filter(l => l === level).length)]),
            unconfirmed: percent(values.filter((v, i) => v !== null && levels[i] === null).length)
        };
    }

    function timeLabel(settings, time) {
        const iso = new Date(time * 1000).toISOString();
        if (settings.step === 'month') return iso.slice(0, 7);
        return settings.step === 'day' ? iso.slice(0, 10) : `${iso.slice(0, 10)} ${iso.slice(11, 16)} UTC`;
    }

    function drawOutlines(ctx, proj, geo) {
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

    function drawDot(ctx, sensor, radius, colour, outline) {
        ctx.beginPath();
        ctx.arc(sensor.x, sensor.y, radius, 0, 2 * Math.PI);
        ctx.fillStyle = colour;
        ctx.fill();
        ctx.strokeStyle = outline;
        ctx.lineWidth = 1.5;
        ctx.stroke();
    }

    function drawLabels(ctx, prepared, frame, index) {
        const { settings, times } = prepared.data;
        const { metric, area } = settings;
        const text = (s, x, y, size, align = 'left') => {
            ctx.font = `bold ${size}px DejaVu`;
            ctx.textAlign = align;
            ctx.lineWidth = size / 6;
            ctx.strokeStyle = '#000';
            ctx.strokeText(s, x, y);
            ctx.fillStyle = '#fff';
            ctx.fillText(s, x, y);
        };
        ctx.fillStyle = '#000';
        ctx.fillRect(0, SIZE - BAND, SIZE, BAND);
        text(`${METRICS[metric].title} (${METRICS[metric].unit})`, 24, 46, 28);
        text(AREAS[area].title, 24, 80, 22);
        text(timeLabel(settings, times[index]), SIZE - 24, 50, 30, 'right');

        const all = scales.legend(metric);
        // Show only the temperature bands that weather in these areas can reach
        const legend = metric === 'temperature' ? all.filter(s => +s.value >= -30 && +s.value <= 45) : all;
        const width = (SIZE - 48) / legend.length;
        legend.forEach((step, i) => {
            ctx.fillStyle = step.color;
            ctx.fillRect(24 + i * width, SIZE - 126, width, 16);
            // A number marks the boundary it sits under; the last band is everything above
            if (i < legend.length - 1) text(`${parseFloat(step.value.replace(/</g, ''))}`, 24 + (i + 1) * width, SIZE - 86, 16, 'center');
        });

        const s = shares(frame);
        text(`Confirmed within ${s.levels.map(([l, p]) => `${levelName(l)}: ${p}%`).join(' · ')} · unconfirmed: ${s.unconfirmed}%`, 24, SIZE - 54, 17);
        text(`${s.reporting} community sensors · confirmed = ${CONFIRMERS} others within ${METRICS[metric].tolerance} ${METRICS[metric].unit} · CC-BY 4.0`, 24, SIZE - 20, 15);
        text('wesense.earth', SIZE - 24, SIZE - 20, 28, 'right');
    }

    function draw(ctx, prepared, index, { geo, confirmedOnly = false }) {
        const { settings } = prepared.data;
        const frame = frameAt(prepared, index);
        const { values, levels } = frame;
        const colour = v => scales.colourFor(settings.metric, v);
        ctx.fillStyle = '#000';
        ctx.fillRect(0, 0, SIZE, SIZE);
        // The area: confirmed readings only, out to the coarsest level
        for (const cell of prepared.cells) {
            const found = [];
            for (const i of cell.near) {
                if (levels[i] !== null && found.push(values[i]) === NEAREST) break;
            }
            if (!found.length) continue;
            ctx.fillStyle = colour(median(found));
            ctx.fillRect(cell.x, cell.y, CELL, CELL);
        }
        drawOutlines(ctx, prepared.proj, geo);
        // Local detail, and every unconfirmed reading as a small ringed dot in its own colour
        prepared.sensors.forEach((s, i) => {
            if (values[i] === null) return;
            if (levels[i] === null) {
                if (!confirmedOnly) drawDot(ctx, s, 4, colour(values[i]), '#fff');
            } else if (levels[i] < 100) {
                drawDot(ctx, s, Math.max(4, levels[i] * s.pxPerKm), colour(values[i]), '#000');
            }
        });
        drawLabels(ctx, prepared, frame, index);
        return frame;
    }

    return {
        AREAS, METRICS, STEPS, LEVELS, SIZE, median, kmBetween, levelName, timeLabel,
        checkData, neighbourLists, confidence, shares, prepare, valueAt, frameAt, draw
    };
});

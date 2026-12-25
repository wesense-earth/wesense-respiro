// The Visualisations tab: one page for every visualisation. To add one, add an entry to
// VISUALISATIONS: a name, the data address for the chosen settings, and a `mount` that returns
// { frames, fps, draw(index, options), describe(index, x, y) } for that data.
(function () {
    const core = window.VisCore;
    let geo = null;

    function mapAnimation(metric) {
        return {
            name: `${metric === 'pressure' ? 'Pressure' : 'Temperature'} map`,
            metric,
            url: params => `/api/visualisations/data?${new URLSearchParams(params)}`,
            mount(data, ctx) {
                const prepared = core.prepare(data);
                const { unit } = core.METRICS[metric];
                let picked = [];
                return {
                    frames: data.times.length,
                    fps: core.STEPS[data.settings.step].fps,
                    draw: (index, options) => core.draw(ctx, prepared, index, { geo, ...options }),
                    pick(x, y) {
                        const reach = core.LEVELS[core.LEVELS.length - 1];
                        picked = prepared.sensors
                            .map((s, i) => ({ i, s, px: Math.hypot(s.x - x, s.y - y) }))
                            .filter(p => p.px <= reach * p.s.pxPerKm)
                            .sort((a, b) => a.px - b.px)
                            .slice(0, 8);
                        return picked.length > 0;
                    },
                    // Readings of the picked sensors: a sentence for this frame and a chart of the period
                    describe(index) {
                        const frame = core.frameAt(prepared, index);
                        const series = picked.map(p => data.times.map((_, i) => core.valueAt(data.settings, p.s, i)));
                        const all = series.flat().filter(v => v !== null);
                        if (!all.length) return { text: 'No sensors near that point.', chart: '' };
                        const lo = Math.floor(Math.min(...all)) - 1, hi = Math.ceil(Math.max(...all)) + 1;
                        const x = i => 50 + i * 660 / Math.max(1, data.times.length - 1);
                        const y = v => 230 - (v - lo) * 210 / (hi - lo);
                        const lines = series.map((values, n) => {
                            let path = '', pen = 'M';
                            values.forEach((v, i) => {
                                if (v === null) { pen = 'M'; return; }
                                path += `${pen}${x(i).toFixed(1)} ${y(v).toFixed(1)} h0 `;
                                pen = 'L';
                            });
                            return `<path d="${path}" fill="none" stroke="hsl(${n * 45} 80% 65%)" stroke-width="2" stroke-linecap="round"/>`;
                        }).join('');
                        const readings = picked.filter(p => frame.values[p.i] !== null).map(p => {
                            const level = frame.levels[p.i];
                            return `${frame.values[p.i].toFixed(1)} ${unit} (${level === null ? 'unconfirmed' : `confirmed within ${core.levelName(level)}`})`;
                        });
                        const when = core.timeLabel(data.settings, data.times[index]);
                        return {
                            text: readings.length ? `${when}, nearest first: ${readings.join(', ')}.` : `${when}: no reading from these sensors.`,
                            chart: `${lines}<line x1="${x(index)}" x2="${x(index)}" y1="20" y2="230" stroke="#fff" stroke-dasharray="4"/>
                                <g fill="#aaa" font-size="12"><text x="4" y="24">${hi}</text><text x="4" y="232">${lo}</text></g>`
                        };
                    }
                };
            }
        };
    }

    const VISUALISATIONS = {
        temperature: mapAnimation('temperature'),
        pressure: mapAnimation('pressure')
    };

    const FIELDS = ['vis', 'area', 'from', 'to', 'step'];
    const dayAfter = (date, days) => new Date(Date.parse(`${date}T00:00:00Z`) + days * 86400000).toISOString().slice(0, 10);
    let el = null, view = null, data = null, index = 0, timer = null;

    const options = (select, entries) => entries.forEach(([value, text]) => select.add(new Option(text, value)));

    function writeHash() {
        const params = new URLSearchParams(FIELDS.map(f => [f, el[f].value]));
        history.replaceState(null, '', `#visualisations&${params}`);
    }

    function show(i) {
        if (!view) return;
        index = i;
        el.scrub.value = i;
        view.draw(i, { confirmedOnly: el.confirmed.checked });
        const { text, chart } = el.chart.hasAttribute('hidden') ? { text: el.summary.textContent, chart: '' } : view.describe(i);
        el.summary.textContent = text;
        el.chart.innerHTML = chart;
    }

    function stop() {
        clearInterval(timer);
        timer = null;
        el.play.textContent = 'Play';
    }

    function play() {
        if (!view) return;
        if (timer) return stop();
        el.play.textContent = 'Pause';
        timer = setInterval(() => show((index + 1) % view.frames), 1000 / view.fps);
    }

    function open(loaded) {
        core.checkData(loaded);
        stop();
        data = loaded;
        const { metric, area, from, to, step } = data.settings;
        Object.assign(el.vis, { value: metric });
        el.area.value = area;
        el.step.value = step;
        el.from.value = from;
        el.to.value = dayAfter(to, -1);
        view = data.sensors.length ? VISUALISATIONS[metric].mount(data, el.canvas.getContext('2d')) : null;
        el.player.hidden = !view;
        el.chart.toggleAttribute('hidden', true);
        el.summary.textContent = view ? 'Click or tap the map to see the sensors behind a place.'
            : 'No readings match; choose other dates or another area.';
        if (!view) return;
        el.scrub.max = view.frames - 1;
        show(0);
    }

    async function generate() {
        writeHash();
        stop();
        el.generate.disabled = true;
        el.summary.textContent = 'Generating. A long range can take a few minutes the first time.';
        try {
            const vis = VISUALISATIONS[el.vis.value];
            const response = await fetch(vis.url({
                metric: vis.metric, area: el.area.value, from: el.from.value,
                to: el.to.value && dayAfter(el.to.value, 1), step: el.step.value
            }));
            const body = await response.json();
            if (!response.ok) throw new Error(body.error);
            open(body);
        } catch (error) {
            el.summary.textContent = `Could not generate: ${error.message}`;
        } finally {
            el.generate.disabled = false;
        }
    }

    function download() {
        if (!data) return;
        const { metric, area, from, to, step } = data.settings;
        const link = document.createElement('a');
        link.href = URL.createObjectURL(new Blob([JSON.stringify(data)], { type: 'application/json' }));
        link.download = `wesense-${metric}-${area}-${from}-${to}-${step}.json`;
        link.click();
        URL.revokeObjectURL(link.href);
    }

    async function setUp() {
        const byId = id => document.getElementById(`vis-${id}`);
        el = Object.fromEntries(['vis', 'area', 'from', 'to', 'step', 'confirmed', 'generate', 'play', 'scrub', 'player',
            'canvas', 'summary', 'chart', 'download', 'file'].map(id => [id, byId(id)]));
        options(el.vis, Object.entries(VISUALISATIONS).map(([id, v]) => [id, v.name]));
        options(el.area, Object.entries(core.AREAS).map(([id, a]) => [id, a.title]));
        options(el.step, Object.entries(core.STEPS).map(([id, s]) => [id, s.title]));
        const yesterday = dayAfter(new Date().toISOString().slice(0, 10), -1);
        el.to.value = yesterday;
        el.from.value = dayAfter(yesterday, -6);

        const params = new URLSearchParams(location.hash.split('&').slice(1).join('&'));
        for (const f of FIELDS) {
            const value = params.get(f);
            const input = el[f];
            if (value && (!input.options || [...input.options].some(o => o.value === value))) input.value = value;
        }

        el.generate.addEventListener('click', generate);
        el.play.addEventListener('click', play);
        el.scrub.addEventListener('input', () => { stop(); show(Number(el.scrub.value)); });
        el.confirmed.addEventListener('change', () => show(index));
        el.download.addEventListener('click', download);
        el.file.addEventListener('change', async () => {
            const [file] = el.file.files;
            if (!file) return;
            try {
                open(JSON.parse(await file.text()));
            } catch (error) {
                el.summary.textContent = `Could not open ${file.name}: ${error.message}`;
            }
        });
        el.canvas.addEventListener('click', event => {
            if (!view) return;
            const box = el.canvas.getBoundingClientRect();
            const scale = core.SIZE / box.width;
            const found = view.pick((event.clientX - box.left) * scale, (event.clientY - box.top) * scale);
            el.chart.toggleAttribute('hidden', !found);
            if (!found) el.summary.textContent = 'No sensors near that point.';
            show(index);
        });

        const font = new FontFace('DejaVu', 'url(/fonts/DejaVuSans-Bold.ttf)', { weight: 'bold' });
        const [outlines] = await Promise.all([fetch('/countries.geojson').then(r => r.json()), font.load()]);
        document.fonts.add(font);
        geo = outlines;
    }

    let ready = null;
    window.Visualisations = {
        async show() {
            const first = !ready;
            const linked = location.hash.includes('&vis=');
            ready = ready || setUp();
            await ready;
            writeHash();
            if (first && linked) generate();
        },
        hide() {
            if (timer) stop();
        }
    };
})();

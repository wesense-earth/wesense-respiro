const test = require('node:test');
const assert = require('node:assert');
const scales = require('../public/colour-scales');
const core = require('../public/vis-core');
const { parseSettings } = require('../src/visualisation-data');

// Sensors along a parallel at 50°N: 0.014° of longitude is about 1 km
const levels = (positions, values) =>
    core.confidence(values, core.neighbourLists(positions.map(lon => ({ lat: 50, lon }))), 3);

test('a sensor gets the finest distance at which two others agree', () => {
    assert.deepStrictEqual(levels([10, 10.04, 10.08], [5, 6, 7]), [10, 10, 10]);
    assert.deepStrictEqual(levels([10, 10.5, 11], [5, 5, 5]), [100, 100, 100]);
});

test('a lone or disagreeing sensor is unconfirmed, and does not unconfirm the others', () => {
    assert.deepStrictEqual(levels([10, 10.04, 10.08, 10.12, 20], [5, 5, 5, -12, 5]), [10, 10, 10, null, null]);
});

test('colour bands include their upper bound', () => {
    assert.strictEqual(scales.colourFor('pressure', 980), '#e74c3c');
    assert.strictEqual(scales.colourFor('pressure', 980.1), '#f39c12');
    assert.strictEqual(scales.colourFor('temperature', 0), '#E0FFFF');
});

test('requests and data files are checked', () => {
    const ok = { metric: 'pressure', area: 'europe', from: '2026-11-16', to: '2026-11-23' };
    assert.strictEqual(parseSettings(ok).step, 'hour');
    for (const bad of [{ area: 'constructor' }, { from: '2026-02-30' }, { to: '2027-11-23' }, { to: ok.from }, { from: ["2026-11-16"] }]) {
        assert.throws(() => parseSettings({ ...ok, ...bad }), Error, JSON.stringify(bad));
    }
    const data = { settings: { ...ok, step: 'hour' }, times: [0], sensors: [{ lat: 50, lon: 10, values: ['<img>'] }] };
    assert.throws(() => core.checkData(data));
});

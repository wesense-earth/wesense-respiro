const test = require('node:test');
const assert = require('node:assert');
const scales = require('../public/colour-scales');
const { agreeingWithNeighbours } = require('../src/render');

const sensor = (lon, values) => ({ lat: 50, lon, values: new Map(values.map((v, h) => [h * 3600, v])) });

test('a constant offset is left out, a storm that moves every sensor is kept', () => {
    const storm = [1015, 995, 1015];
    const good = [10, 10.2, 10.4, 10.6].map(lon => sensor(lon, storm));
    const offset = sensor(10.8, storm.map(v => v + 40));
    const alone = sensor(30, storm);
    assert.deepStrictEqual(agreeingWithNeighbours([...good, offset, alone], 8), good);
});

test('colour bands include their upper bound', () => {
    assert.strictEqual(scales.colourFor('pressure', 980), '#e74c3c');
    assert.strictEqual(scales.colourFor('pressure', 980.1), '#f39c12');
    assert.strictEqual(scales.colourFor('pressure', 1060), '#3498db');
    assert.strictEqual(scales.colourFor('temperature', 0), '#E0FFFF');
    assert.strictEqual(scales.colourFor('temperature', 99), '#FFC0CB');
});

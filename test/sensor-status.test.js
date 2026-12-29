const test = require('node:test');
const assert = require('node:assert');
const { reportStatus } = require('../public/sensor-status');

const min = 60 * 1000;

test('a sensor is green inside its reporting limit, orange when late, red after hours', () => {
    assert.strictEqual(reportStatus(9 * min, 10 * min), 'live');
    assert.strictEqual(reportStatus(11 * min, 10 * min), 'late');
    assert.strictEqual(reportStatus(119 * min, 10 * min), 'late');
    assert.strictEqual(reportStatus(121 * min, 10 * min), 'lost');
});

test('a slow source gets three of its own intervals before red', () => {
    assert.strictEqual(reportStatus(150 * min, 61 * min), 'late');
    assert.strictEqual(reportStatus(184 * min, 61 * min), 'lost');
});

test('a sensor with no readings is lost', () => {
    assert.strictEqual(reportStatus(NaN, 10 * min), 'lost');
});

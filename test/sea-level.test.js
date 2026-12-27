const test = require('node:test');
const assert = require('node:assert');
const { shadingReadings } = require('../src/sea-level');

test('shading leaves out impossible temperatures and keeps other readings as stored', () => {
    assert.match(shadingReadings('temperature'), /value BETWEEN -90 AND 60/);
    assert.strictEqual(shadingReadings('humidity'), 'wesense.sensor_readings');
});

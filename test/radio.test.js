const test = require('node:test');
const assert = require('node:assert');
const { formatRadio, latestRadio } = require('../public/radio');

test('radio line', () => {
    assert.strictEqual(formatRadio([9, -112, -7.5]), 'SF9, -112 dBm, SNR -7.5');
    assert.strictEqual(formatRadio([12, null, null]), 'SF12');
    assert.strictEqual(formatRadio([7, 0, 0]), 'SF7, 0 dBm, SNR 0');
    for (const none of [[null, null, null], null, undefined]) assert.strictEqual(formatRadio(none), '');
});

test('the newest reading type speaks for the sensor, even when it has no radio figures', () => {
    const rows = [
        { latest_timestamp: '2026-12-27 10:00:00', lora_radio: [9, -112, -7] },
        { latest_timestamp: '2026-12-27 10:05:00', lora_radio: [10, -115, -9] },
        { latest_timestamp: '2026-12-27 09:00:00', lora_radio: [7, -80, 5] },
    ];
    assert.deepStrictEqual(rows.reduce(latestRadio, null).lora_radio, [10, -115, -9]);
    rows.push({ latest_timestamp: '2026-12-27 11:00:00', lora_radio: [null, null, null] });
    assert.strictEqual(formatRadio(rows.reduce(latestRadio, null).lora_radio), '');
});

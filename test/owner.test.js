const test = require('node:test');
const assert = require('node:assert');
const { ownerPublicKey, boardTopic, signedCommand, mySensorsUrl, deviceId, withReadings } = require('../src/owner');

const TOPIC = 'wesense/v2/wifi/nz/auk/office_1c20d962f8b8';
const SIGNED = `${'a'.repeat(128)} 1798000000000 system/status `;

test('only a board topic is accepted', () => {
    assert.strictEqual(boardTopic(TOPIC), TOPIC);
    for (const bad of ['', 'wesense/v2/wifi/+/+/a_1c20d962f8b8', 'wesense/v2/wifi/nz/auk/#', 'wesense/v2/wifi/nz/auk/a', 'x/y', null]) {
        assert.throws(() => boardTopic(bad), /board/);
    }
});

test('only an owner public key is accepted', () => {
    assert.strictEqual(ownerPublicKey('0f'.repeat(32)), '0f'.repeat(32));
    for (const bad of ['', '+', '0f'.repeat(31), `${'0f'.repeat(32)}/#`, undefined]) assert.throws(() => ownerPublicKey(bad), /public key/);
});

test('only something shaped like a signed command is passed on', () => {
    assert.strictEqual(signedCommand(SIGNED), SIGNED);
    for (const bad of ['', 'system/restart', `${'a'.repeat(127)} 1 system/status `, `${SIGNED}${'x'.repeat(1100)}`, 7]) {
        assert.throws(() => signedCommand(bad), /signed command/);
    }
});

test('My sensors opens beside the flasher, told which station to use', () => {
    assert.strictEqual(mySensorsUrl('https://wesense.earth/flasher/', 'https://map.example.org'),
        'https://wesense.earth/flasher/my-sensors.html?station=https%3A%2F%2Fmap.example.org');
});

test('each board is given what its readings say about it', () => {
    const boards = [{ topic: 'wesense/v2/wifi/nz/auk/getalife_office_105b2cfeff72da90' }, { topic: TOPIC }];
    const latest = { wesense_000090da722c5b10: { board_model: 'ESP32-C6 DevKit', readings: {
        co2: { sensor_model: 'SCD30', timestamp: '2026-12-28T01:00:00Z' },
        temperature: { sensor_model: 'BME680', timestamp: '2026-12-28T02:00:00Z' },
        humidity: { sensor_model: 'BME680', timestamp: '2026-12-28T01:30:00Z' },
        voltage: { sensor_model: '', timestamp: '2026-12-27T00:00:00Z' } } } };
    assert.deepStrictEqual(boards.map((b) => deviceId(b.topic)), ['wesense_000090da722c5b10', 'wesense_0000b8f862d9201c']);
    assert.deepStrictEqual(withReadings(boards, latest).map(({ board, seen, sensors }) => [board, seen, sensors]), [
        ['ESP32-C6 DevKit', '2026-12-28T02:00:00Z', ['SCD30', 'BME680']],
        ['', null, []],   // a board that has sent no readings yet
    ]);
});

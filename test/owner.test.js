const test = require('node:test');
const assert = require('node:assert');
const { ownerPublicKey, boardTopic, signedCommand, mySensorsUrl } = require('../src/owner');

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

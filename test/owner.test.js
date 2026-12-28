const test = require('node:test');
const assert = require('node:assert');
const { tidyKey, ownerLogin, webhookLogin, boardLogin, boardTopic, boardMac, releaseTopics, command } = require('../src/owner');

const KEY = '0123456789abcdefghjkmnpqrstvwxyz';

// The values the server's claims service and the web flasher give for this key.
test('logins made from an owner key', () => {
    assert.deepStrictEqual(ownerLogin(KEY), { username: 'owner-3df304166891e8c9', password: KEY });
    assert.deepStrictEqual(webhookLogin(KEY), {
        username: 'owner-3df304166891e8c9',
        password: '5a4fbf83b2541cb2cb54aece6708aabf9f6f5d018f0645d8606493165f8c80d9',
    });
    assert.deepStrictEqual(boardLogin(KEY, 'wesense/v2/wifi/nz/auk/office_1c20d962f8b8'), {
        username: 'own-3df304166891e8c9-b8f862d9201c',
        password: '771298ad88c7ecc24c6440b4b43aab0ca5b701e8e7e2a0c8346e06377b82d054',
    });
    assert.match(boardLogin(KEY, 'wesense/v2/wifi/nz/auk/c6_105b2cfeff72da90').username, /-90da722c5b10$/);
});

test('a key is read however it was typed, and only a whole one', () => {
    assert.strictEqual(tidyKey(' 0123-4567 89AB-cdef-ghjk-mnpq-rstv-wxyz\n'), KEY);
    for (const bad of ['', 'abc', `${KEY}0`, `${KEY.slice(1)}!`, undefined, 7]) assert.throws(() => tidyKey(bad), /owner key/);
});

test('only a board topic is accepted', () => {
    assert.strictEqual(boardTopic('wesense/v2/wifi/nz/auk/a_1c20d962f8b8'), 'wesense/v2/wifi/nz/auk/a_1c20d962f8b8');
    for (const bad of ['', 'wesense/v2/wifi/+/+/a_1c20d962f8b8', 'wesense/v2/wifi/nz/auk/#', 'wesense/v2/wifi/nz/auk/a', 'x/y', null]) {
        assert.throws(() => boardTopic(bad), /board/);
    }
});

test('only a command path is accepted', () => {
    assert.strictEqual(command('system/status'), 'system/status');
    assert.strictEqual(command('sensor/scd4x/calibrate'), 'sensor/scd4x/calibrate');
    for (const bad of ['', 'system', 'system/login', 'system/#', '../x', 'a/b/c/d']) assert.throws(() => command(bad), /command/);
});

test('a release names a board by its topic or its hardware address', () => {
    const topic = 'wesense/v2/wifi/nz/auk/office_1c20d962f8b8';
    for (const board of [{ topic }, { mac: 'B8:F8:62:D9:20:1C' }]) {
        const mac = board.topic ? boardMac(board.topic) : board.mac;
        assert.deepStrictEqual(releaseTopics(KEY, mac), {
            release: 'wesense/own/3df304166891e8c9/b8f862d9201c/release',
            announcement: 'wesense/own/3df304166891e8c9/b8f862d9201c',
            device: 'wesense/v2/wifi/+/+/x_1c20d962f8b8',
        });
    }
    for (const bad of ['', 'b8f862d9201', 'b8f862d9201c/#', undefined]) assert.throws(() => releaseTopics(KEY, bad), /hardware address/);
});

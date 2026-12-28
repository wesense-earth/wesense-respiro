const test = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const { relay, heldReply } = require('../src/owner');

const TOPIC = 'wesense/v2/wifi/nz/auk/office_1c20d962f8b8';
const command = (digit) => `${digit.repeat(128)} 1 system/status `;
const reply = (name) => Buffer.from(JSON.stringify({ command: name, status: 'SUCCESS', message: 'ok' }));

function broker() {
    const client = new EventEmitter();
    client.subscribeAsync = async () => {};
    client.publishAsync = async () => {};
    client.end = () => { client.ended = true; };
    return client;
}
const later = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('a board that answers after the request has returned is still heard', async () => {
    const client = broker();
    const sent = await relay(TOPIC, command('a'), { open: async () => client, quickMs: 5, heldMs: 1000 });
    assert.deepStrictEqual(sent, { reply: null, ticket: 'a'.repeat(128) });
    assert.deepStrictEqual(heldReply(sent.ticket), { reply: null, waiting: true });
    client.emit('message', '', reply('system/restart'), { retain: false });   // another command's answer
    client.emit('message', '', reply('system/status'), { retain: true });     // an old one
    assert.equal(heldReply(sent.ticket).reply, null);
    client.emit('message', '', reply('system/status'), { retain: false });
    await later(1);
    assert.deepStrictEqual(heldReply(sent.ticket), { reply: String(reply('system/status')), waiting: false });
    assert.ok(client.ended);
});

test('a board that never answers is given up on', async () => {
    const client = broker();
    const sent = await relay(TOPIC, command('b'), { open: async () => client, quickMs: 5, heldMs: 20 });
    await later(30);
    assert.ok(client.ended);
    assert.ok(!heldReply(sent.ticket).waiting);
});

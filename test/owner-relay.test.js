const test = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const crypto = require('node:crypto');
const { relay, heldReply } = require('../src/owner');

const TOPIC = 'wesense/v2/wifi/nz/auk/office_1c20d962f8b8';
const MAC = 'b8f862d9201c';   // the MAC of the board in TOPIC
const owner = crypto.generateKeyPairSync('ed25519');
const ownerHex = Buffer.from(owner.publicKey.export({ format: 'jwk' }).x, 'base64url').toString('hex');
const REPLIES = `${TOPIC}/status/command`;
const signedAt = Date.now() + 1000;
const command = (n, key = owner.privateKey, counter = signedAt + n) => {
    const body = `${counter} system/status `;
    return `${crypto.sign(null, Buffer.from(`wesense-command\n${MAC}\n${body}`), key).toString('hex')} ${body}`;
};
const reply = (name) => Buffer.from(JSON.stringify({ command: name, status: 'SUCCESS', message: 'ok' }));

function broker(noteOwner = ownerHex) {
    const client = new EventEmitter();
    client.connected = true;
    client.published = 0;
    client.subscribeAsync = async (filter) => {
        if (filter.startsWith('wesense/own/')) setImmediate(() => client.emit('message', `wesense/own/${noteOwner}/${MAC}`, Buffer.from('{}'), { retain: true }));
    };
    client.sends = [];   // every publish: [topic, message, options]
    client.publishAsync = async (...send) => { client.sends.push(send); if (send[1]) client.published++; };
    client.unsubscribeAsync = async () => {};
    client.end = () => { client.ended = true; };
    return client;
}
const later = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('a board that answers after the request has returned is still heard', async () => {
    const client = broker();
    const sent = await relay(TOPIC, command(1), { open: async () => client, quickMs: 5, heldMs: 1000 });
    assert.equal(sent.reply, null);
    assert.match(sent.ticket, /^[0-9a-f]{64}$/);
    assert.ok(!command(1).includes(sent.ticket));
    // a bystander who saw it on the broker cannot send it again to be told the answer
    await assert.rejects(relay(TOPIC, command(1), { open: async () => broker() }), /already been sent/);
    assert.deepStrictEqual(heldReply(sent.ticket), { reply: null, waiting: true, at: undefined });
    client.emit('message', REPLIES, reply('system/restart'), { retain: false });   // another command's answer
    client.emit('message', 'wesense/v2/wifi/nz/auk/other_1c20d962f8b8/status/command', reply('system/status'), { retain: false });
    client.emit('message', REPLIES, reply('system/status'), { retain: true });     // an old one
    assert.equal(heldReply(sent.ticket).reply, null);
    client.emit('message', REPLIES, reply('system/status'), { retain: false });
    await later(1);
    const { at, ...kept } = heldReply(sent.ticket);
    assert.deepStrictEqual(kept, { reply: String(reply('system/status')), waiting: false });
    assert.ok(at <= Date.now());
    assert.ok(client.ended);
});

test('a board that never answers is given up on', async () => {
    const client = broker();
    const sent = await relay(TOPIC, command(2), { open: async () => client, quickMs: 5, heldMs: 20 });
    await later(30);
    assert.ok(client.ended);
    assert.ok(!heldReply(sent.ticket).waiting);
});

test('a command the owner did not sign is neither sent nor listened for', async () => {
    const client = broker();
    const stranger = crypto.generateKeyPairSync('ed25519').privateKey;
    await assert.rejects(relay(TOPIC, command(3, stranger), { open: async () => client, noteMs: 20 }), /not signed/);
    assert.equal(client.published, 0);
    assert.ok(client.ended);
});

test('an old command is not taken, nor one that may already be on the broker', async () => {
    await assert.rejects(relay(TOPIC, command(0, owner.privateKey, Date.now() - 700000), { open: async () => broker() }), /too long ago/);
    const failing = broker();
    failing.publishAsync = async () => { throw new Error('lost the broker'); };
    await assert.rejects(relay(TOPIC, command(4), { open: async () => failing }), /lost the broker/);
    await assert.rejects(relay(TOPIC, command(4), { open: async () => broker() }), /already been sent/);
});

test('a command waits on the broker for a sleeping board, and is cleared once answered', async () => {
    const client = broker();
    await relay(TOPIC, command(5), { open: async () => client, quickMs: 5, heldMs: 1000 });
    assert.deepStrictEqual(client.sends[0].slice(2), [{ qos: 1, retain: true, properties: { messageExpiryInterval: 1 } }]);
    // the broker holds one message a topic, so a second would silently replace the first
    const second = broker();
    await assert.rejects(relay(TOPIC, command(6), { open: async () => second }), /already waiting/);
    assert.equal(second.published, 0);
    client.emit('message', REPLIES, reply('system/status'), { retain: false });
    await later(5);
    assert.deepStrictEqual(client.sends[1], [`${TOPIC}/signed`, '', { qos: 1, retain: true }]);
    assert.ok(client.ended);
    const third = broker();   // and the board takes commands again
    await relay(TOPIC, command(6), { open: async () => third, quickMs: 5, heldMs: 10 });
    await later(20);
    assert.deepStrictEqual(third.sends[1], [`${TOPIC}/signed`, '', { qos: 1, retain: true }]);
});

// Anyone on the public login can publish a note saying a board is theirs, so another key must
// neither lock the owner out nor, when its wait ends, clear the owner's command.
test('another key claiming the board does not block or clear the owner\'s command', async () => {
    const stranger = crypto.generateKeyPairSync('ed25519');
    const hex = Buffer.from(stranger.publicKey.export({ format: 'jwk' }).x, 'base64url').toString('hex');
    const theirs = broker(hex);
    await relay(TOPIC, command(7, stranger.privateKey), { open: async () => theirs, quickMs: 5, heldMs: 30 });
    const mine = broker();
    await relay(TOPIC, command(8), { open: async () => mine, quickMs: 5, heldMs: 200 });
    assert.equal(mine.published, 1);
    await later(60);
    assert.equal(theirs.sends.length, 1);   // gave up without clearing what is no longer theirs
    await later(200);
    assert.equal(mine.sends.length, 2);
});

test('a lost broker connection does not leave the board locked', async () => {
    const client = broker();
    await relay(TOPIC, command(9), { open: async () => client, quickMs: 5, heldMs: 20 });
    client.connected = false;
    client.publishAsync = () => new Promise(() => {});   // mqtt.js queues it for a reconnect that never comes
    await later(40);
    assert.ok(client.ended);
    await relay(TOPIC, command(10), { open: async () => broker(), quickMs: 5, heldMs: 10 });
});

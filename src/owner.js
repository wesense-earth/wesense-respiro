// "My sensors": passes owners' commands on to their boards. The commands are signed in the
// owner's browser and checked by the board, so this server holds no keys and no list of owners.
const mqtt = require('mqtt');
const fs = require('fs');
const crypto = require('crypto');

const TOPIC = /^wesense\/v2\/wifi\/[a-z]{2}\/[a-z0-9-]+\/[^/+#\x00-\x1f]*_([0-9a-f]{12}|[0-9a-f]{16})$/;
const SIGNED = /^[0-9a-f]{128} [0-9]{1,15} (system|device|sensor)(\/[a-z0-9_]+){1,2} [^\x00-\x1f]{0,900}$/;

class BadRequest extends Error {}
class Busy extends Error {}

function boardTopic(topic) {
    if (typeof topic !== 'string' || !TOPIC.test(topic)) {
        throw new BadRequest('A board topic looks like wesense/v2/wifi/nz/auk/office_1c20d962f8b8.');
    }
    return topic;
}

function ownerPublicKey(key) {
    if (typeof key !== 'string' || !/^[0-9a-f]{64}$/.test(key)) throw new BadRequest('That is not an owner public key.');
    return key;
}

function signedCommand(message) {
    if (typeof message !== 'string' || !SIGNED.test(message)) throw new BadRequest('That is not a signed command.');
    return message;
}

const mySensorsUrl = (flasher, station) => `${new URL('my-sensors.html', flasher)}?station=${encodeURIComponent(station)}`;

// The ID a board's readings are stored under. Its topic carries the MAC address as an EUI-64, reversed.
function deviceId(topic) {
    const mac = topic.split('_').pop().match(/../g).reverse().join('').replace(/^(.{6})fffe/, '$1');
    return `wesense_${mac.padStart(16, '0')}`;
}

// Adds each board's type, when it was last heard and the sensors its readings come from.
const withReadings = (boards, latest) => boards.map((b) => {
    const data = latest[deviceId(b.topic)];
    const readings = Object.values(data?.readings ?? {});
    return {
        ...b,
        board: data?.board_model || '',
        seen: readings.map((r) => r.timestamp).sort().at(-1) ?? null,
        sensors: [...new Set(readings.map((r) => r.sensor_model).filter(Boolean))],
    };
});

// A connection with this station's own broker login.
function connect() {
    return mqtt.connectAsync(process.env.MQTT_BROKER_URL, {
        username: process.env.MQTT_USERNAME,
        password: process.env.MQTT_PASSWORD,
        ...(process.env.TLS_CA_CERTFILE && { ca: [fs.readFileSync(process.env.TLS_CA_CERTFILE)] }),
        reconnectPeriod: 0,
        connectTimeout: 8000,
        protocolVersion: 5,   // for the expiry of a held command
    }, false);
}

// Connects, runs `use`, and always disconnects.
async function session(use) {
    const client = await connect();
    try {
        return await use(client);
    } finally {
        client.end(true);
    }
}

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// The boards that have said they carry this owner's key.
async function listBoards(owner) {
    return session(async (client) => {
        const boards = new Map();
        client.on('message', (topic, payload) => {
            try {
                const about = JSON.parse(payload);
                boards.set(topic, { topic: boardTopic(about.topic), name: String(about.name), version: String(about.version) });
            } catch {
                // Something other than a board's note; it is not listed.
            }
        });
        await client.subscribeAsync(`wesense/own/${owner}/+`);
        await wait(1500);   // the notes are retained, so they arrive at once
        return [...boards.values()].sort((a, b) => a.name.localeCompare(b.name));
    });
}

const QUICK_MS = 15000;    // how long the request that sends a command waits
const HELD_MS = 360000;    // how long the station listens: a sleeping board wakes every 5 minutes
const KEPT_MS = 3600000;   // how long an answer can still be asked for
const HELD_LIMIT = 100;    // commands listened for at once, each on its own broker connection
const held = new Map();    // by ticket: { reply, waiting, at }
const sent = new Set();    // signatures of commands taken lately
const waitingFor = new Set();   // "owner topic" of each command held on the broker
const heldOn = new Map();       // by topic: the signature of the command the broker holds there
const FRESH_MS = 600000;   // a board obeys nothing signed further than this from now
const STARTED = Date.now();
let listening = 0;

// Whether a message on the reply topic answers this command. Boards name the command in the reply.
function answers(payload, path) {
    try {
        const { command } = JSON.parse(payload);
        return command === path || command === 'refused';
    } catch {
        return true;   // not JSON: shown to the owner as it came
    }
}

// Publishes one signed command, retained, so the broker hands it to a sleeping board when it wakes.
// Resolves with the board's reply, or after 15 s with a ticket to ask for it by.
async function relay(topic, message, { open = connect, quickMs = QUICK_MS, heldMs = HELD_MS, noteMs = 1500 } = {}) {
    const [signature, counter, path] = message.split(' ');
    // `sent` is forgotten after an hour or a restart, so nothing from before those is taken
    if (Math.abs(Date.now() - counter) > FRESH_MS || counter < STARTED) {
        throw new BadRequest('That command was signed too long ago, or the clock that signed it is wrong. Send it again.');
    }
    // Anyone who can watch the broker sees a signed command, so sending it again must not get
    // them its answer. The ticket is for the same reason not anything that goes over the broker.
    if (sent.has(signature)) throw new BadRequest('That command has already been sent.');
    if (listening >= HELD_LIMIT) throw new Busy();
    listening++;
    sent.add(signature);
    const ticket = crypto.randomBytes(32).toString('hex');
    const entry = { reply: null, waiting: true };
    let client, timer;
    let published = false, claim;
    let answered;
    try {
        client = await open();
        const owner = await fromItsOwner(client, topic, message, noteMs);
        if (!owner) {
            throw new BadRequest('That command is not signed by the key this board says it has. Check the key.');
        }
        // The broker holds one message a topic, so a second command would silently replace the
        // first. Per owner, as anyone can claim a board: another's claim must not lock this one out.
        if (waitingFor.has(`${owner} ${topic}`)) {
            throw new BadRequest('A command is already waiting for this board. Send this one once the board has answered.');
        }
        claim = `${owner} ${topic}`;
        waitingFor.add(claim);
        heldOn.set(topic, signature);
        answered = new Promise((resolve) => {
            client.on('message', (from, payload, packet) => {
                const text = payload.toString().slice(0, 4000);
                if (from !== `${topic}/status/command` || packet.retain || !answers(text, path)) return;
                entry.reply = text;
                entry.at = Date.now();
                resolve();
            });
            timer = setTimeout(resolve, heldMs);
        });
        await client.subscribeAsync(`${topic}/status/command`);
        published = true;   // from here it may be on the broker, whatever happens next
        await client.publishAsync(`${topic}/signed`, message,
            { qos: 1, retain: true, properties: { messageExpiryInterval: Math.ceil(heldMs / 1000) } });
    } catch (e) {
        waitingFor.delete(claim);
        clearTimeout(timer);
        client?.end(true);
        listening--;
        if (!published) sent.delete(signature);
        throw e;
    }
    held.set(ticket, entry);
    answered.then(async () => {
        clearTimeout(timer);
        // Stop holding it, unless another has taken its place. Without a connection it just expires.
        if (heldOn.get(topic) === signature) {
            heldOn.delete(topic);
            if (client.connected) {
                await Promise.race([
                    client.publishAsync(`${topic}/signed`, '', { qos: 1, retain: true }),
                    new Promise((_, reject) => setTimeout(reject, 5000, new Error('timed out')).unref()),
                ]).catch((e) => console.error(`My sensors: could not clear the command for ${topic}, it expires by itself: ${e.message}`));
            }
        }
        waitingFor.delete(claim);
        client.end(true);
        listening--;
        entry.waiting = false;
        setTimeout(() => { held.delete(ticket); sent.delete(signature); }, KEPT_MS).unref();
    });
    await Promise.race([answered, new Promise((resolve) => setTimeout(resolve, quickMs).unref())]);
    return entry.reply === null ? { reply: null, ticket } : { reply: entry.reply };
}

// The key of the owner who signed this command, if a board says it has that one; else false. Boards say so in a retained note at
// wesense/own/<owner public key>/<MAC>, and sign-check against that MAC (src/owner_command.h).
async function fromItsOwner(client, topic, message, noteMs) {
    const mac = deviceId(topic).slice(-12);
    const signature = Buffer.from(message.slice(0, 128), 'hex');
    const signed = Buffer.from(`wesense-command\n${mac}\n${message.slice(129)}`);
    const filter = `wesense/own/+/${mac}`;
    let timer, heard;
    const found = new Promise((resolve) => {
        heard = (note) => {
            const [, , owner, about] = note.split('/');
            if (about !== mac || !/^[0-9a-f]{64}$/.test(owner)) return;
            const key = crypto.createPublicKey({ format: 'jwk',
                key: { kty: 'OKP', crv: 'Ed25519', x: Buffer.from(owner, 'hex').toString('base64url') } });
            if (crypto.verify(null, signed, key, signature)) resolve(owner);
        };
        client.on('message', heard);
        timer = setTimeout(resolve, noteMs, false);   // the notes are retained, so they arrive at once
    });
    try {
        await client.subscribeAsync(filter);
        return await found;
    } finally {
        clearTimeout(timer);
        client.off('message', heard);
        await client.unsubscribeAsync(filter);
    }
}

const heldReply = (ticket) => {
    const { reply, waiting, at } = held.get(ticket) ?? { reply: null, waiting: false };
    return { reply, waiting, at };
};

const BUSY_LIMIT = 10;

// `latestReadings(ids)` resolves to the stored readings of those devices, by ID.
function ownerRoutes(app, latestReadings) {
    // The signing page may be served from somewhere else. Nothing here uses cookies, and a board
    // obeys only its owner's signature, so any page may call these.
    app.use('/api/owner', (req, res, next) => {
        res.set({ 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type', 'Cache-Control': 'no-store' });
        if (req.method === 'OPTIONS') return res.sendStatus(204);
        next();
    });
    let busy = 0;   // each request holds a broker connection
    const route = (path, handle) => app.post(path, async (req, res) => {
        if (busy >= BUSY_LIMIT) return res.status(429).json({ error: 'The station is busy. Try again in a moment.' });
        busy++;
        try {
            res.json(await handle(req.body ?? {}));
        } catch (e) {
            if (e instanceof BadRequest) return res.status(400).json({ error: e.message });
            if (e instanceof Busy) return res.status(429).json({ error: 'The station is busy. Try again in a moment.' });
            console.error(`My sensors: ${path} failed: ${e.message}`);
            res.status(503).json({ error: 'The station could not reach its broker or database. Try again.' });
        } finally {
            busy--;
        }
    });
    route('/api/owner/boards', async (body) => {
        const boards = await listBoards(ownerPublicKey(body.owner));
        return { boards: withReadings(boards, await latestReadings(boards.map((b) => deviceId(b.topic)))) };
    });
    route('/api/owner/command', async (body) => relay(boardTopic(body.topic), signedCommand(body.message)));
    route('/api/owner/reply', async (body) => heldReply(body.ticket));

    app.get('/my-sensors.html', (req, res) => {
        if (!process.env.FLASHER_URL) return res.status(503).send('Set FLASHER_URL to the address of a web flasher.');
        const scheme = req.get('x-forwarded-proto') === 'https' ? 'https' : req.protocol;
        res.redirect(mySensorsUrl(process.env.FLASHER_URL, `${scheme}://${req.get('host')}`));
    });
}

module.exports = { relay, heldReply, ownerPublicKey, boardTopic, signedCommand, mySensorsUrl, deviceId, withReadings, ownerRoutes };

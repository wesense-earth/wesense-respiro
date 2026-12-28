// "My sensors": passes owners' commands on to their boards. The commands are signed in the
// owner's browser and checked by the board, so this server holds no keys and no list of owners.
const mqtt = require('mqtt');
const fs = require('fs');

const TOPIC = /^wesense\/v2\/wifi\/[a-z]{2}\/[a-z0-9-]+\/[^/+#\x00-\x1f]*_([0-9a-f]{12}|[0-9a-f]{16})$/;
const SIGNED = /^[0-9a-f]{128} [0-9]{1,15} (system|device|sensor)(\/[a-z0-9_]+){1,2} [^\x00-\x1f]{0,900}$/;

class BadRequest extends Error {}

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

// Connects with this station's own broker login, runs `use`, and always disconnects.
async function session(use) {
    const client = await mqtt.connectAsync(process.env.MQTT_BROKER_URL, {
        username: process.env.MQTT_USERNAME,
        password: process.env.MQTT_PASSWORD,
        ...(process.env.TLS_CA_CERTFILE && { ca: [fs.readFileSync(process.env.TLS_CA_CERTFILE)] }),
        reconnectPeriod: 0,
        connectTimeout: 8000,
    }, false);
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

// Publishes one signed command and resolves with the board's reply, or null if none came.
async function relay(topic, message) {
    return session(async (client) => {
        await client.subscribeAsync(`${topic}/status/command`);
        const reply = new Promise((resolve) => {
            client.on('message', (_, payload, packet) => { if (!packet.retain) resolve(payload.toString().slice(0, 4000)); });
            setTimeout(() => resolve(null), 15000);
        });
        await client.publishAsync(`${topic}/signed`, message, { qos: 1 });
        return reply;
    });
}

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
    route('/api/owner/command', async (body) => ({ reply: await relay(boardTopic(body.topic), signedCommand(body.message)) }));

    app.get('/my-sensors.html', (req, res) => {
        if (!process.env.FLASHER_URL) return res.status(503).send('Set FLASHER_URL to the address of a web flasher.');
        const scheme = req.get('x-forwarded-proto') === 'https' ? 'https' : req.protocol;
        res.redirect(mySensorsUrl(process.env.FLASHER_URL, `${scheme}://${req.get('host')}`));
    });
}

module.exports = { ownerPublicKey, boardTopic, signedCommand, mySensorsUrl, deviceId, withReadings, ownerRoutes };

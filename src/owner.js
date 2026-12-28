// "My sensors": commands for boards a person owns, sent through the station's MQTT broker
// with logins made from their owner key. The key is used for the request and not kept.
// The broker decides what each login may do; claims.py in the deploy repo is its rulebook.
const crypto = require('crypto');
const mqtt = require('mqtt');

const KEY = /^[0-9a-hjkmnp-tv-z]{32}$/;
const TOPIC = /^wesense\/v2\/wifi\/[a-z]{2}\/[a-z0-9-]+\/[^/+#\x00-\x1f]*_([0-9a-f]{12}|[0-9a-f]{16})$/;
const COMMAND = /^(system|device|sensor)(\/[a-z0-9_]+){1,2}$/;

class BadRequest extends Error {}

function tidyKey(typed) {
    const key = typeof typed === 'string' ? typed.toLowerCase().replace(/[\s-]/g, '') : '';
    if (!KEY.test(key)) throw new BadRequest('That is not a whole owner key: copy all eight groups of four.');
    return key;
}

const hmac = (key, text) => crypto.createHmac('sha256', key).update(text).digest('hex');
const ownerId = (key) => hmac(key, 'owner-id').slice(0, 16);
const ownerLogin = (key) => ({ username: `owner-${ownerId(key)}`, password: key });
// For the owner's own TTN webhook: it cannot be turned back into the key.
const webhookLogin = (key) => ({ username: `owner-${ownerId(key)}`, password: hmac(key, 'webhook') });

function boardTopic(topic) {
    if (typeof topic !== 'string' || !TOPIC.test(topic)) {
        throw new BadRequest('A board topic looks like wesense/v2/wifi/nz/auk/office_1c20d962f8b8.');
    }
    return topic;
}

// The MAC a board reports in its messages, from its topic (the same bytes, reversed).
function boardMac(topic) {
    let bytes = TOPIC.exec(boardTopic(topic))[1].match(/../g).reverse();
    if (bytes.length === 8 && bytes[3] === 'ff' && bytes[4] === 'fe') bytes = [...bytes.slice(0, 3), ...bytes.slice(5)];
    if (bytes.length !== 6) throw new BadRequest('That board ID is not one this page understands.');
    return bytes.join('');
}

function boardLogin(key, topic) {
    const mac = boardMac(topic);
    return { username: `own-${ownerId(key)}-${mac}`, password: hmac(key, `board:${mac}`) };
}

function command(path) {
    if (typeof path !== 'string' || !COMMAND.test(path) || path === 'system/login') {
        throw new BadRequest('That is not a command.');
    }
    return path;
}

// Where a release is asked for, and what proves it: the board's status topics are readable
// only while it is yours. A topic names a board by its MAC with the bytes reversed.
function releaseTopics(key, typed) {
    const mac = typeof typed === 'string' ? typed.toLowerCase().replace(/[:-]/g, '') : '';
    if (!/^[0-9a-f]{12}$/.test(mac)) throw new BadRequest('A hardware address is 12 characters, such as b8f862d9201c.');
    const announcement = `wesense/own/${ownerId(key)}/${mac}`;
    const device = `wesense/v2/wifi/+/+/x_${mac.match(/../g).reverse().join('')}`;
    return { release: `${announcement}/release`, announcement, device };
}

// Connects, runs `use`, and always disconnects.
async function session(url, login, use) {
    const client = await mqtt.connectAsync(url, { ...login, reconnectPeriod: 0, connectTimeout: 8000 }, false);
    try {
        return await use(client);
    } finally {
        client.end(true);
    }
}

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function listBoards(url, key) {
    return session(url, ownerLogin(key), async (client) => {
        const boards = new Map();
        client.on('message', (topic, payload) => {
            try {
                const about = JSON.parse(payload);
                boards.set(topic, { topic: boardTopic(about.topic), name: String(about.name), version: String(about.version) });
            } catch {
                // Something other than a board's announcement; it is not listed.
            }
        });
        await client.subscribeAsync(`wesense/own/${ownerId(key)}/+`);
        await wait(1500);   // announcements are retained, so they arrive at once
        return [...boards.values()].sort((a, b) => a.name.localeCompare(b.name));
    });
}

async function releaseBoard(url, key, mac) {
    const topics = releaseTopics(key, mac);
    return session(url, ownerLogin(key), async (client) => {
        const mine = (path) => client.subscribeAsync(`${topics.device}/status/${path}`).then(() => true, () => false);
        if (!await mine('before')) throw new BadRequest('That board is not claimed with this key.');
        await client.publishAsync(topics.release, 'release', { qos: 1 });
        // A different topic, because the broker remembers its answer for one it has seen.
        if (await mine('after')) throw new Error('the board is still claimed after asking to release it');
        await client.publishAsync(topics.announcement, '', { qos: 1, retain: true });
    });
}

// Publishes one command and resolves with the board's reply, or null if none came.
async function ask(client, topic, path, value, replyMs) {
    await client.subscribeAsync(`${topic}/status/command`).catch(() => {
        throw new BadRequest('The broker does not let that login reach this board.');
    });
    const reply = new Promise((resolve) => {
        client.on('message', (_, payload, packet) => { if (!packet.retain) resolve(payload.toString().slice(0, 2000)); });
        setTimeout(() => resolve(null), replyMs);
    });
    await client.publishAsync(`${topic}/command/${path}`, value, { qos: 1 });
    return reply;
}

async function sendCommand(url, key, topic, path, value = '') {
    return session(url, ownerLogin(key), (client) => ask(client, boardTopic(topic), command(path), String(value).slice(0, 200), 15000));
}

// Gives a board its owner login, using the login that can command it today. The board keeps
// the new one only if the broker accepts it, and says which in its reply.
async function addBoard(url, current, key, topic) {
    if (typeof current?.username !== 'string' || typeof current?.password !== 'string' || !current.username) {
        throw new BadRequest('Enter the login that can send this board commands today.');
    }
    const next = boardLogin(key, topic);
    return session(url, current, (client) => ask(client, topic, 'system/login', `${next.username} ${next.password}`, 30000));
}

const BUSY_LIMIT = 10;

// The routes. Without OWNER_MQTT_URL the page says it is not available on this server.
function ownerRoutes(app, url) {
    let busy = 0;   // each request holds a broker connection
    const route = (path, handle) => app.post(path, async (req, res) => {
        res.set('Cache-Control', 'no-store');
        if (!url) return res.status(503).json({ error: 'This server does not offer My sensors. Its operator sets OWNER_MQTT_URL to turn it on.' });
        if (busy >= BUSY_LIMIT) return res.status(429).json({ error: 'The server is busy. Try again in a moment.' });
        busy++;
        try {
            res.json(await handle(req.body ?? {}));
        } catch (e) {
            if (e instanceof BadRequest) return res.status(400).json({ error: e.message });
            if (/not authori|bad user|identifier rejected/i.test(e.message)) return res.status(403).json({ error: 'The broker refused that login.' });
            console.error(`My sensors: ${path} failed: ${e.message}`);
            res.status(503).json({ error: 'Could not reach the broker. Try again.' });
        } finally {
            busy--;
        }
    });
    route('/api/owner/boards', async (body) => {
        const key = tidyKey(body.key);
        return { boards: await listBoards(url, key), webhook: webhookLogin(key) };
    });
    route('/api/owner/command', async (body) => ({ reply: await sendCommand(url, tidyKey(body.key), body.topic, body.command, body.value) }));
    route('/api/owner/release', async (body) => {
        await releaseBoard(url, tidyKey(body.key), body.topic ? boardMac(body.topic) : body.mac);
        return {};
    });
    route('/api/owner/add', async (body) => ({
        reply: await addBoard(url, { username: body.username, password: body.password }, tidyKey(body.key), body.topic),
    }));
}

module.exports = { tidyKey, ownerLogin, webhookLogin, boardLogin, boardTopic, boardMac, releaseTopics, releaseBoard, command, ownerRoutes };

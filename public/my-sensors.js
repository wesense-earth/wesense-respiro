const $ = (id) => document.getElementById(id);
const LETTERS = '0123456789abcdefghjkmnpqrstvwxyz';   // as the web flasher makes keys
const COMMANDS = [
  ['system/status', '', 'Status'],
  ['system/update', '', 'Check for an update'],
  ['system/power', 'battery', 'Run on battery'],
  ['system/power', 'mains', 'Run on mains'],
  ['system/restart', '', 'Restart'],
];

const say = (text) => { $('says').textContent = text; };
const element = (tag, props = {}, ...children) => {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children);
  return node;
};

async function post(path, body) {
  const response = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  const answer = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(answer.error ?? `The server answered ${response.status}.`);
  return answer;
}

function boardCard(board) {
  const reply = element('pre');
  const buttons = COMMANDS.map(([command, value, label]) => {
    const button = element('button', { type: 'button', textContent: label });
    button.addEventListener('click', async () => {
      reply.textContent = 'Waiting for the board...';
      try {
        const answer = await post('/api/owner/command', { key: $('key').value, topic: board.topic, command, value });
        reply.textContent = answer.reply ?? 'No reply. The board may be asleep or offline.';
      } catch (e) {
        reply.textContent = e.message;
      }
    });
    return button;
  });
  return element('article', {}, element('h3', { textContent: board.name }),
    element('p', {}, element('code', { textContent: board.topic }), ` — firmware ${board.version}`),
    element('p', {}, ...buttons), reply);
}

async function load() {
  say('Asking the broker...');
  const answer = await post('/api/owner/boards', { key: $('key').value });
  $('boards').replaceChildren(...answer.boards.map(boardCard));
  if (!answer.boards.length) $('boards').append(element('p', { textContent: 'No sensors with this key yet. Add one below, or with the web flasher.' }));
  $('hook-user').textContent = answer.webhook.username;
  $('hook-password').textContent = answer.webhook.password;
  $('mine').hidden = false;
  say('');
}

$('insecure').hidden = location.protocol === 'https:' || ['localhost', '127.0.0.1'].includes(location.hostname);
$('show').addEventListener('change', () => { $('key').type = $('show').checked ? 'text' : 'password'; });
$('new').addEventListener('click', () => {
  const bytes = [...crypto.getRandomValues(new Uint8Array(32))];
  $('key').value = bytes.map((byte) => LETTERS[byte & 31]).join('').match(/.{4}/g).join('-');
  $('show').checked = true;
  $('key').type = 'text';
  say('Write this key down or save it now. It is shown only here and cannot be recovered.');
});
$('open').addEventListener('submit', (event) => {
  event.preventDefault();
  load().catch((e) => say(e.message));
});
$('add').addEventListener('submit', async (event) => {
  event.preventDefault();
  say('Waiting for the board (up to half a minute)...');
  try {
    const fields = Object.fromEntries(new FormData($('add')));
    const { reply } = await post('/api/owner/add', { ...fields, key: $('key').value });
    $('add').elements.password.value = '';
    if (!reply) return say('No reply. Check the topic and login, that the board is online, and that its firmware is new enough.');
    await load();
    say(reply);
  } catch (e) {
    say(e.message);
  }
});

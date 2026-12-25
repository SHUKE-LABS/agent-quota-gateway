'use strict';

// Issue #434: what the dashboard shows when requests fail. Runs the whole page
// script against a scripted fetch, hand-driven timers and a fake clock, so no
// test waits for a real poll interval or timeout.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const test = require('node:test');
const vm = require('node:vm');
const { FakeNode } = require('./fake_dom.js');

const html = fs.readFileSync(`${__dirname}/index.html`, 'utf8');
const script = html.match(/<script>([\s\S]*)<\/script>/)[1];
const bodyHTML = html.slice(html.indexOf('<body>'), html.indexOf('<script>'));

const POLL_MS = 3000;
const POLLED = ['/_gateway/pool', '/_gateway/activity', '/_gateway/debug', '/_gateway/health'];
const POOLS_FAILED = 'Could not load the pool configuration. Retrying…';
const ACTIVITY_FAILED = 'Could not load recent activity.';
const DEBUG_FAILED = 'Could not load the request-logging state.';

const unhandled = [];
process.on('unhandledRejection', (err) => unhandled.push(err));

const reject = () => Promise.reject(new TypeError('Failed to fetch'));
const reply = (status, body) => () => Promise.resolve({
  status,
  ok: status >= 200 && status < 300,
  headers: { get: (name) => (name === 'content-type' ? 'application/json' : null) },
  text: () => Promise.resolve(JSON.stringify(body)),
});
const hang = (opts) => new Promise((_, fail) => {
  opts.signal.onabort = () => fail(new Error('TimeoutError'));
});
const settle = async () => {
  for (let i = 0; i < 10; i++) await new Promise((resolve) => setImmediate(resolve));
};

const member = (nick, extra) => ({ nick, base_url: '', disabled: false, status: 'idle', ...extra });

// configure adjusts the page before its script runs and sends the first request.
function openPage(configure = () => {}) {
  const ids = {};
  for (const [, tag, id] of bodyHTML.matchAll(/<(\w+)[^>]*\sid="([^"]+)"/g)) ids[id] = new FakeNode(tag);
  const page = {
    ids,
    now: Date.parse('2026-01-01T10:00:00Z'),
    timers: [],
    requests: [],
    reloads: 0,
    prompts: [],
    confirms: [],
    // Replies by path; `all` overrides every path. Writes use `write`.
    all: null,
    write: reject,
    replies: {
      '/_gateway/config': reply(200, [
        { pool: 'auto', concurrency: 1, priority: [], members: [member('a'), member('b')] },
        { pool: 'spare', concurrency: 1, priority: [], members: [] },
      ]),
      '/_gateway/pool': reply(200, [
        { pool: 'auto', concurrency: 1, members: [member('a', { status: 'serving' }), member('b', { status: 'exhausted', parked: true })] },
        { pool: 'spare', concurrency: 1, members: [] },
      ]),
      '/_gateway/activity': reply(200, { '/v1/messages': [{ bucketStart: 1, volume: 7, errors: 0 }] }),
      '/_gateway/debug': reply(200, { log_requests: true }),
      '/_gateway/health': reply(200, { status: 'ok', version: 'v1' }),
    },
  };
  class PageDate extends Date {
    constructor(...args) { super(...(args.length ? args : [page.now])); }
    static now() { return page.now; }
  }
  const all = (selector) => Object.values(ids).flatMap((node) => node.querySelectorAll(selector));
  const context = {
    Date: PageDate,
    Event: class { constructor(type) { this.type = type; } },
    AbortSignal: { timeout: (ms) => ({ ms }) },
    console: { error() {} },
    setTimeout: (fn, ms) => { const timer = { fn, ms }; page.timers.push(timer); return timer; },
    clearTimeout: (timer) => { page.timers = page.timers.filter((t) => t !== timer); },
    document: {
      readyState: 'complete',
      activeElement: null,
      getElementById: (id) => ids[id] || null,
      createElement: (tag) => new FakeNode(tag),
      querySelector: (selector) => all(selector)[0] || null,
    },
    fetch: (url, opts) => {
      const method = opts.method || 'GET';
      page.requests.push({ url, method, signal: opts.signal });
      return (method === 'GET' ? page.all || page.replies[url] : page.write)(opts);
    },
  };
  context.window = {
    location: { reload() { page.reloads++; } },
    confirm: () => (page.confirms.length ? page.confirms.shift() : true),
    prompt: () => page.prompts.shift(),
  };
  configure(page);
  vm.createContext(context);
  vm.runInContext(script, context);

  page.find = (selector) => all(selector);
  page.button = (role, nick) => {
    const scope = nick ? all(`tr[data-nick="${nick}"]`)[0] : ids.pools;
    return scope.querySelector(`[data-role="${role}"]`);
  };
  page.shown = (id) => (ids[id].classList.contains('show') ? ids[id].textContent : null);
  page.panels = () => ['pools', 'activity', 'debug'].map((id) => ids[id].children[0]);
  page.poll = async () => {
    const at = page.timers.findIndex((t) => t.ms === POLL_MS);
    assert.ok(at >= 0, 'a next poll is scheduled');
    const [timer] = page.timers.splice(at, 1);
    page.now += POLL_MS;
    timer.fn();
    await settle();
  };
  page.clock = () => {
    const d = new Date(page.now);
    const pad = (n) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
      `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  };
  return page;
}

async function openGoodPage() {
  const page = openPage();
  await settle();
  assert.equal(page.shown('offline'), null, 'a good first poll shows no notice');
  return page;
}

// assertUnchanged checks identity as well as text: the panels were not rebuilt.
function assertUnchanged(page, nodes, texts) {
  assert.deepEqual(page.panels().map((n) => n.textContent), texts);
  page.panels().forEach((node, i) => assert.strictEqual(node, nodes[i]));
}

for (const [name, failure] of [
  ['rejects', reject],
  ['returns 503', reply(503, { error: 'down' })],
]) {
  test(`a poll whose every request ${name} shows the notice and keeps the panels`, async () => {
    const page = await openGoodPage();
    const good = page.clock();
    const nodes = page.panels();
    const texts = nodes.map((n) => n.textContent);
    assert.match(texts[0], /serving/);
    assert.match(texts[1], /\/v1\/messages/);
    assert.match(texts[2], /On/);

    page.all = failure;
    for (let i = 0; i < 2; i++) {
      await page.poll();
      assert.equal(page.shown('offline'), `Cannot reach the gateway. Showing data from ${good}.`);
      assertUnchanged(page, nodes, texts);
    }

    page.all = null;
    await page.poll();
    assert.equal(page.shown('offline'), null, 'the next good poll removes the notice');
    page.all = failure;
    const later = page.clock();
    await page.poll();
    assert.equal(page.shown('offline'), `Cannot reach the gateway. Showing data from ${later}.`);
  });
}

test('one poll requests exactly the polled endpoints', async () => {
  const page = await openGoodPage();
  page.requests.length = 0;
  await page.poll();
  assert.deepEqual(page.requests.map((r) => r.url).sort(), [...POLLED].sort());
});

for (const path of POLLED) {
  test(`a poll where only ${path} fails shows the partial notice`, async () => {
    const page = await openGoodPage();
    const good = page.clock();
    const panel = { '/_gateway/pool': 0, '/_gateway/activity': 1, '/_gateway/debug': 2 }[path];
    const node = page.panels()[panel];
    const text = node && node.textContent;
    const saved = page.replies[path];
    page.replies[path] = reply(500, null);
    await page.poll();
    assert.equal(page.shown('offline'), `Some data could not be refreshed. Last full update: ${good}.`);
    if (node) {
      assert.strictEqual(page.panels()[panel], node);
      assert.equal(node.textContent, text);
    }
    page.replies[path] = saved;
    await page.poll();
    assert.equal(page.shown('offline'), null);
  });
}

test('a due config reload that fails counts as a partial failure', async () => {
  const page = await openGoodPage();
  const good = page.clock();
  const [pools] = page.panels();
  page.replies['/_gateway/config'] = reject;
  page.replies['/_gateway/pool'] = reply(200, [
    { pool: 'auto', concurrency: 1, members: [member('a')] },
    { pool: 'spare', concurrency: 1, members: [] },
  ]);
  await page.poll();
  assert.equal(page.shown('offline'), `Some data could not be refreshed. Last full update: ${good}.`);
  assert.strictEqual(page.panels()[0], pools, 'the pools on screen stay');
});

// A 2xx answer of the wrong shape is a failed request, whatever part is wrong.
const BAD_POOLS = [
  null, {}, 'text', [null], [[]], [{ pool: 'auto' }], [{ pool: 'auto', members: null }],
  [{ pool: 'auto', members: {} }], [{ pool: 'auto', members: [null] }],
  [{ pool: 'auto', members: [{ status: 'idle' }] }], [{ members: [] }],
];
const MALFORMED = {
  '/_gateway/config': [...BAD_POOLS, [{ pool: 'auto', priority: 'a,b', members: [] }]],
  '/_gateway/pool': BAD_POOLS,
  '/_gateway/activity': [
    null, [], 'text', { '/v1/messages': null }, { '/v1/messages': {} },
    { '/v1/messages': [null] }, { '/v1/messages': [{ volume: '7', errors: 0 }] },
  ],
  '/_gateway/debug': [null, [], 'text', {}, { log_requests: 'yes' }],
};

for (const [path, bodies] of Object.entries(MALFORMED)) {
  test(`${path}: a malformed body keeps the panels and shows the partial notice`, async () => {
    // Only the failing panel must stay; the others refresh as usual. The pools'
    // own "updated" stamp still moves when just the config is malformed.
    const panel = { '/_gateway/activity': 1, '/_gateway/debug': 2 }[path] || 0;
    const text = (page) => page.panels()[panel].textContent.replace(/updated [\d:]+/g, '');
    for (const body of bodies) {
      const label = JSON.stringify(body);
      const page = await openGoodPage();
      const good = page.clock();
      const node = page.panels()[panel];
      const before = text(page);
      const saved = page.replies[path];
      page.replies[path] = reply(200, body);
      if (path === '/_gateway/config') {
        // An action without an answer makes a config reload due.
        page.button('toggle', 'a').click();
        await settle();
      }
      for (let i = 0; i < 2; i++) {
        await page.poll();
        assert.equal(page.shown('offline'), `Some data could not be refreshed. Last full update: ${good}.`, label);
        assert.strictEqual(page.panels()[panel], node, label);
        assert.equal(text(page), before, label);
      }
      page.replies[path] = saved;
      await page.poll();
      assert.equal(page.shown('offline'), null, label);
    }
  });

  test(`${path}: a malformed first body is not shown as data`, async () => {
    for (const body of bodies) {
      const label = JSON.stringify(body);
      const page = openPage((p) => { p.replies[path] = reply(200, body); });
      await settle();
      assert.equal(page.shown('offline'), 'Some data could not be refreshed. No full update yet.', label);
      if (path === '/_gateway/config') assert.equal(page.ids.pools.textContent, POOLS_FAILED, label);
      if (path === '/_gateway/activity') assert.ok(page.ids.activity.textContent.endsWith(ACTIVITY_FAILED), label);
      if (path === '/_gateway/debug') assert.ok(page.ids.debug.textContent.endsWith(DEBUG_FAILED), label);
    }
  });
}

for (const [name, failure] of [['reject', reject], ['return 500', reply(500, null)]]) {
  for (const pools of ['two pools', 'no pools']) {
    test(`first loads that ${name} say so and recover (${pools})`, async () => {
      const page = openPage((p) => {
        p.all = failure;
        if (pools === 'no pools') {
          p.replies['/_gateway/config'] = reply(200, []);
          p.replies['/_gateway/pool'] = reply(200, []);
        }
      });
      await settle();
      for (let i = 0; i < 2; i++) {
        assert.equal(page.ids.pools.textContent, POOLS_FAILED);
        assert.match(page.ids.activity.textContent, new RegExp(`${ACTIVITY_FAILED}$`));
        assert.ok(!page.ids.activity.textContent.includes('No traffic recorded yet.'));
        assert.match(page.ids.debug.textContent, new RegExp(`${DEBUG_FAILED}$`));
        assert.equal(page.ids.debug.querySelectorAll('button').length, 0, 'unknown state has no switch');
        assert.equal(page.ids.version.textContent, 'unknown');
        assert.equal(page.shown('offline'), 'Cannot reach the gateway. No data loaded yet.');
        await page.poll();
      }

      page.all = null;
      await page.poll();
      assert.equal(page.shown('offline'), null);
      assert.equal(page.ids.version.textContent, 'v1');
      assert.equal(page.shown('upgrade'), null);
      assert.match(page.ids.activity.textContent, /\/v1\/messages/);
      assert.equal(page.ids.debug.querySelectorAll('button').length, 1);
      // Only a gateway that answered with an empty list has no pools.
      if (pools === 'no pools') assert.equal(page.ids.pools.textContent, 'No pools configured.');
      else assert.equal(page.ids.pools.querySelectorAll('section.pool').length, 2);
      assert.equal(page.find('form.add-member').length, 1, 'the add form is available');
    });
  }
}

test('only the first config load fails: partial notice until it is reloaded', async () => {
  const page = openPage((p) => {
    p.good = p.replies['/_gateway/config'];
    p.replies['/_gateway/config'] = reject;
  });
  await settle();
  assert.equal(page.ids.pools.textContent, POOLS_FAILED);
  assert.equal(page.shown('offline'), 'Some data could not be refreshed. No full update yet.');
  page.replies['/_gateway/config'] = page.good;
  await page.poll();
  assert.equal(page.shown('offline'), null);
  assert.equal(page.ids.pools.querySelectorAll('section.pool').length, 2);
});

// Every control that sends a non-GET request. `sent` is the request it must
// make, so a case cannot pass on a control that did nothing.
const fill = (page, values) => {
  for (const [field, value] of Object.entries(values)) {
    page.find(`[data-field="${field}"]`)[0].value = value;
  }
  page.find('form.add-member')[0].dispatchEvent({ type: 'submit', preventDefault() {} });
};
const ACTIONS = [
  ['reorder', 'Failed to reorder priority', 'POST /_gateway/pool/auto/priority',
    (page) => page.find('tr[data-nick="a"]')[0].querySelectorAll('button.prio-btn')[1].click()],
  ['concurrency', 'Failed to set concurrency', 'POST /_gateway/pool/auto/concurrency',
    (page) => { page.prompts.push('2'); page.button('concurrency-control').click(); }],
  ['disable', 'Failed to disable member', 'POST /_gateway/pool/auto/member/a/disable',
    (page) => page.button('toggle', 'a').click()],
  ['enable', 'Failed to enable member', 'POST /_gateway/pool/auto/member/a/enable',
    (page) => { page.button('toggle', 'a').setAttribute('data-state', 'disabled'); page.button('toggle', 'a').click(); }],
  ['clear park', 'Failed to clear park', 'POST /_gateway/clear?pool=auto&nick=b',
    (page) => page.button('clear-park', 'b').click()],
  ['re-probe', 'Re-probe failed', 'POST /_gateway/pool/auto/member/b/reprobe',
    (page) => page.button('reprobe', 'b').click()],
  ['add', 'Failed to add subscription', 'POST /_gateway/pool/auto/member/new',
    (page) => fill(page, { nick: 'new' })],
  ['create pool', 'Failed to create pool', 'POST /_gateway/pool',
    (page) => fill(page, { pool: '__new__', pool_name: 'fresh' })],
  ['remove', 'Failed to remove subscription', 'DELETE /_gateway/pool/auto/member/a',
    (page) => page.button('remove', 'a').click()],
  ['delete pool', 'Failed to delete pool', 'DELETE /_gateway/pool/spare',
    (page) => page.button('delete-pool').click()],
  ['rename', 'Failed to rename pool', 'POST /_gateway/pool/auto/rename',
    (page) => { page.prompts.push('renamed'); page.button('rename-pool').click(); }],
  ['move', 'Failed to move subscription', 'POST /_gateway/pool/auto/member/a/move',
    (page) => { page.prompts.push('spare'); page.button('move', 'a').click(); }],
  ['logging toggle', 'Failed to toggle request logging', 'POST /_gateway/debug',
    (page) => page.ids.debug.querySelector('button').click()],
];

for (const [name, message, sent, act] of ACTIONS) {
  test(`${name}: a rejected request shows an error naming the action`, async () => {
    const page = await openGoodPage();
    page.all = reject;
    page.requests.length = 0;
    unhandled.length = 0;
    act(page);
    await settle();
    const writes = page.requests.filter((r) => r.method !== 'GET');
    assert.deepEqual(writes.map((r) => `${r.method} ${r.url}`), [sent]);
    assert.equal(writes[0].signal.ms, 60000);
    assert.equal(page.shown('banner'), `${message}: no answer from the gateway`);
    assert.deepEqual(unhandled, []);
  });
}

test('the action list covers every non-GET call site', () => {
  const calls = script.match(/(?<!function )\b(?:postJSON|sendJSON)\(/g).length;
  // 13 actions, of which enable/disable share a call, plus postJSON's own.
  assert.equal(calls, ACTIONS.length - 1 + 1, 'a new action needs a case above');
  assert.ok(!/method:\s*'/.test(script), 'no request bypasses sendJSON');
});

test('an action without an answer reloads the config on the next good poll', async () => {
  const page = await openGoodPage();
  page.button('toggle', 'a').click();
  await settle();
  page.requests.length = 0;
  await page.poll();
  assert.ok(page.requests.some((r) => r.url === '/_gateway/config'));
  assert.equal(page.shown('offline'), null);
});

test('an action refused by the server still shows the server\'s reason', async () => {
  const page = await openGoodPage();
  page.write = reply(409, { error: 'pool is not empty' });
  page.button('delete-pool').click();
  await settle();
  assert.equal(page.shown('banner'), 'Failed to delete pool: pool is not empty');
});

test('a changed version offers a reload and never reloads by itself', async () => {
  const page = await openGoodPage();
  assert.equal(page.ids.version.textContent, 'v1');
  page.find('[data-field="nick"]')[0].value = 'half-typed';

  page.replies['/_gateway/health'] = reply(200, { status: 'ok', version: 'v2' });
  await page.poll();
  const offer = 'The gateway now runs v2; this page was loaded from v1. Reload to get the matching dashboard.';
  const assertOffered = () => {
    assert.equal(page.ids.version.textContent, 'v2');
    assert.ok(page.ids.upgrade.classList.contains('show'));
    assert.equal(page.ids['upgrade-text'].textContent, offer);
    assert.equal(page.reloads, 0);
    assert.equal(page.find('[data-field="nick"]')[0].value, 'half-typed');
  };
  assertOffered();

  for (const failure of [reject, reply(503, null), reply(200, 'garbage'), reply(200, { status: 'ok' })]) {
    page.replies['/_gateway/health'] = failure;
    await page.poll();
    assertOffered();
    assert.match(page.shown('offline'), /^Some data could not be refreshed\./);
  }

  page.ids['upgrade-reload'].click();
  assert.equal(page.reloads, 1, 'the button reloads');

  page.replies['/_gateway/health'] = reply(200, { status: 'ok', version: 'v1' });
  await page.poll();
  assert.equal(page.shown('upgrade'), null, 'a rollback to the page\'s version withdraws the offer');
});

test('text typed while a config reload is pending survives the re-render', async () => {
  const page = await openGoodPage();
  let answer;
  const config = page.replies['/_gateway/config'];
  page.replies['/_gateway/config'] = () => new Promise((resolve) => { answer = () => resolve(config()); });
  page.replies['/_gateway/pool'] = reply(200, []);
  await page.poll();
  const before = page.find('[data-field="nick"]')[0];
  before.value = 'typed-late';
  answer();
  await settle();
  const after = page.find('[data-field="nick"]')[0];
  assert.notStrictEqual(after, before, 'the form was rebuilt');
  assert.equal(after.value, 'typed-late');
});

test('requests that never settle end at their timeout', async () => {
  const page = await openGoodPage();
  const good = page.clock();
  page.all = hang;
  page.write = hang;
  page.requests.length = 0;
  await page.poll();
  assert.equal(page.shown('offline'), null, 'nothing is known before the timeout');
  assert.equal(page.requests.length, POLLED.length);
  for (const { signal } of page.requests) {
    assert.equal(signal.ms, 10000);
    signal.onabort();
  }
  await settle();
  assert.equal(page.shown('offline'), `Cannot reach the gateway. Showing data from ${good}.`);

  page.requests.length = 0;
  page.button('toggle', 'a').click();
  assert.equal(page.requests[0].signal.ms, 60000);
  page.requests[0].signal.onabort();
  await settle();
  assert.equal(page.shown('banner'), 'Failed to disable member: no answer from the gateway');
});

for (const [name, outcome] of [
  ['success', reply(200, { healthy: true })],
  ['an error response', reply(502, { error: 'upstream unreachable' })],
  ['a network failure', reject],
]) {
  test(`the re-probe button is disabled until ${name}`, async () => {
    const page = await openGoodPage();
    let answer;
    page.write = () => new Promise((resolve) => { answer = () => resolve(outcome()); });
    const assertRunning = () => {
      const btn = page.button('reprobe', 'b');
      assert.equal(btn.disabled, true);
      assert.equal(btn.textContent, 'Re-probing…');
      assert.notEqual(btn.style.display, 'none');
      assert.equal(page.button('reprobe', 'a').disabled, false, 'other members are not affected');
      return btn;
    };
    const first = page.button('reprobe', 'b');
    first.click();
    assert.strictEqual(assertRunning(), first);

    // A pool removed elsewhere makes the poll rebuild the table meanwhile.
    page.replies['/_gateway/config'] = reply(200, [
      { pool: 'auto', concurrency: 1, priority: [], members: [member('a'), member('b')] },
    ]);
    page.replies['/_gateway/pool'] = reply(200, [
      { pool: 'auto', concurrency: 1, members: [member('a', { status: 'serving' }), member('b', { status: 'exhausted' })] },
    ]);
    await page.poll();
    assert.notStrictEqual(assertRunning(), first, 'the table was rebuilt');
    await page.poll();
    assertRunning();
    assert.equal(page.requests.filter((r) => r.method === 'POST').length, 1);

    answer();
    await settle();
    await page.poll();
    const btn = page.button('reprobe', 'b');
    assert.equal(btn.disabled, false);
    assert.equal(btn.textContent, 'Reset & re-probe');
  });
}

'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const html = fs.readFileSync(`${__dirname}/index.html`, 'utf8');
const scriptMatch = html.match(/<script>([\s\S]*?)<\/script>/);
assert.ok(scriptMatch, 'dashboard script exists');
const script = scriptMatch[1];

const unhandled = [];
process.on('unhandledRejection', (err) => { unhandled.push(err); });

class FixedDate extends Date {
  constructor(...args) {
    if (args.length === 0) super(clock);
    else super(...args);
  }
  static now() { return clock; }
}
let clock = Date.parse('2026-01-01T12:34:56Z');

class FakeNode {
  constructor(tag) {
    this.tag = String(tag || '').toLowerCase();
    this.children = [];
    this.parent = null;
    this.attributes = {};
    this.style = {};
    this.className = '';
    this.title = '';
    this.disabled = false;
    this._text = '';
    this.listeners = {};
    const node = this;
    this.classList = {
      add(...names) {
        const set = new Set(node.className.split(/\s+/).filter(Boolean));
        names.forEach((n) => { if (n) set.add(n); });
        node.className = Array.from(set).join(' ');
      },
      remove(...names) {
        const set = new Set(node.className.split(/\s+/).filter(Boolean));
        names.forEach((n) => set.delete(n));
        node.className = Array.from(set).join(' ');
      },
      contains(name) { return node.className.split(/\s+/).includes(name); },
    };
  }
  get textContent() {
    if (this.children.length) return this.children.map((c) => c.textContent).join('');
    return this._text;
  }
  set textContent(value) {
    this._text = String(value == null ? '' : value);
    this.children = [];
  }
  set innerHTML(value) {
    this.children = [];
    this._text = String(value == null ? '' : value);
  }
  get innerHTML() { return this.textContent; }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  getAttribute(name) { return name in this.attributes ? this.attributes[name] : null; }
  removeAttribute(name) { delete this.attributes[name]; }
  addEventListener(type, fn) {
    (this.listeners[type] = this.listeners[type] || []).push(fn);
  }
  dispatch(type, event) {
    for (const fn of this.listeners[type] || []) fn(event || { preventDefault() {} });
  }
  click() { this.dispatch('click', { preventDefault() {} }); }
  appendChild(child) { return this.insertBefore(child, null); }
  insertBefore(child, before) {
    if (child.parent) child.parent.children.splice(child.parent.children.indexOf(child), 1);
    const at = before ? this.children.indexOf(before) : this.children.length;
    assert.ok(at >= 0, 'insertBefore reference is a child');
    this.children.splice(at, 0, child);
    child.parent = this;
    return child;
  }
  remove() {
    if (!this.parent) return;
    const at = this.parent.children.indexOf(this);
    if (at >= 0) this.parent.children.splice(at, 1);
    this.parent = null;
  }
  matches(selector) {
    const last = selector.trim().split(/\s+/).at(-1);
    const tag = last.match(/^[a-z0-9]+/);
    if (tag && this.tag !== tag[0]) return false;
    for (const [, name] of last.matchAll(/\.([\w-]+)/g)) {
      if (!this.classList.contains(name)) return false;
    }
    for (const [, name, value] of last.matchAll(/\[([\w-]+)(?:="([^"]*)")?\]/g)) {
      const got = this.getAttribute(name);
      if (got === null || (value !== undefined && got !== value)) return false;
    }
    return true;
  }
  querySelectorAll(selector) {
    return this.children.flatMap((child) =>
      [...(child.matches(selector) ? [child] : []), ...child.querySelectorAll(selector)]);
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
}

function response(status, body, headers) {
  const map = { 'content-type': 'application/json', ...(headers || {}) };
  return {
    status,
    ok: status >= 200 && status < 300,
    headers: {
      get: (name) => {
        const key = Object.keys(map).find((k) => k.toLowerCase() === name.toLowerCase());
        return key === undefined ? '' : map[key];
      },
    },
    text: () => Promise.resolve(typeof body === 'string' ? body : JSON.stringify(body)),
  };
}

function createPage(options = {}) {
  const ids = {};
  for (const match of html.matchAll(/<([a-z0-9]+)[^>]*\bid="([^"]+)"/gi)) {
    const node = new FakeNode(match[1]);
    node.setAttribute('id', match[2]);
    ids[match[2]] = node;
  }
  const document = {
    readyState: 'complete',
    activeElement: null,
    getElementById: (id) => ids[id] || null,
    createElement: (tag) => new FakeNode(tag),
    querySelectorAll: (selector) => Object.values(ids).flatMap((n) => n.querySelectorAll(selector)),
    querySelector: (selector) => document.querySelectorAll(selector)[0] || null,
    addEventListener() {},
  };

  const timers = { 3000: [], 5000: [] };
  const state = {
    allFail: options.allFail || null,
    version: options.version || 'v1',
    overrides: options.overrides || {},
    reloads: 0,
    confirms: true,
    promptReply: null,
    config: options.config || [{
      pool: 'auto', concurrency: 1, priority: [],
      members: [{ nick: 'm1', disabled: false }],
    }],
    status: options.status || [{
      pool: 'auto', concurrency: 1,
      members: [{ nick: 'm1', status: 'serving', disabled: false, parked: false, workers: [] }],
    }],
    activity: { '/v1/messages': [{ bucketStart: '2026-01-01T12:00:00Z', volume: 2, errors: 0, latency: { p50Ms: 5, p95Ms: 9, maxMs: 12 } }] },
    debug: true,
  };

  function defaultResponse(url) {
    if (url === '/_gateway/config') return response(200, state.config, { 'X-AQG-Unsaved-Config': 'false' });
    if (url === '/_gateway/pool') return response(200, state.status);
    if (url === '/_gateway/activity') return response(200, state.activity);
    if (url === '/_gateway/debug') return response(200, { log_requests: state.debug });
    if (url === '/_gateway/health') return response(200, { version: state.version });
    return response(200, { ok: true });
  }

  function fakeFetch(url, opts) {
    if (state.allFail === 'reject') return Promise.reject(new Error('offline'));
    if (state.allFail === '500') return Promise.resolve(response(500, { error: 'unavailable' }));
    if (Object.prototype.hasOwnProperty.call(state.overrides, url)) {
      const override = state.overrides[url];
      if (typeof override === 'function') return Promise.resolve(override(opts));
      return Promise.resolve(override);
    }
    return Promise.resolve(defaultResponse(url));
  }

  const window = {
    CSS: { escape: (s) => s },
    location: { reload() { state.reloads += 1; } },
    confirm: () => state.confirms,
    prompt: () => state.promptReply,
  };
  const consoleErrors = [];
  const context = {
    Date: FixedDate,
    Promise,
    console: { error: (...args) => consoleErrors.push(args) },
    document,
    window,
    fetch: fakeFetch,
    setTimeout: (fn, ms) => { (timers[ms] = timers[ms] || []).push(fn); return ms; },
    clearTimeout: () => {},
  };
  vm.createContext(context);
  vm.runInContext(script, context);

  async function flush() {
    for (let i = 0; i < 5; i++) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  }
  async function nextTick() {
    const fn = (timers[3000] || []).shift();
    assert.ok(fn, 'a poll tick was scheduled');
    fn();
    await flush();
  }
  return { state, window, document, ids, timers, consoleErrors, flush, nextTick };
}

(async () => {
  // 1. Unreachable notice after a good poll; panels keep their content; next good poll clears it.
  {
    const page = createPage();
    await page.flush();
    const { ids, state } = page;
    let goodTime = new Date(Date.parse('2026-01-01T12:34:56Z')).toTimeString().slice(0, 8);
    let keptActivity = '/v1/messages';
    assert.equal(ids.unreachable.classList.contains('show'), false);
    assert.match(ids.pools.textContent, /m1/);
    assert.match(ids.activity.textContent, /\/v1\/messages/);
    assert.match(ids.debug.textContent, /On/);
    assert.equal(ids.version.textContent, 'v1');

    for (const mode of ['reject', '500']) {
      state.allFail = mode;
      clock = Date.parse('2026-01-01T12:35:10Z');
      await page.nextTick();
      assert.equal(ids.unreachable.classList.contains('show'), true, `${mode}: notice shown`);
      assert.match(ids.unreachable.textContent, /unreachable/i);
      assert.ok(ids.unreachable.textContent.includes(goodTime), `${mode}: last good time shown`);
      assert.match(ids.pools.textContent, /m1/, `${mode}: member table kept`);
      assert.ok(ids.activity.textContent.includes(keptActivity), `${mode}: activity kept`);
      assert.doesNotMatch(ids.activity.textContent, /No traffic recorded yet/);
      assert.match(ids.debug.textContent, /On/, `${mode}: logging panel kept`);
      assert.doesNotMatch(ids.debug.textContent, /Off/);
      assert.equal(ids.version.textContent, 'v1');

      state.allFail = null;
      state.activity = { '/v1/responses': [{ bucketStart: '2026-01-01T12:00:00Z', volume: 1, errors: 0, latency: { p50Ms: 1, p95Ms: 2, maxMs: 3 } }] };
      clock = Date.parse('2026-01-01T12:35:20Z');
      await page.nextTick();
      assert.equal(ids.unreachable.classList.contains('show'), false, `${mode}: notice cleared`);
      assert.equal(ids.unreachable.textContent, '');
      assert.match(ids.activity.textContent, /\/v1\/responses/, `${mode}: activity refreshed`);
      goodTime = new Date(clock).toTimeString().slice(0, 8);
      keptActivity = '/v1/responses';
    }
    assert.equal(page.state.reloads, 0);
  }

  // 2. First config load failure says so, never "No pools configured.", and recovers on a later tick.
  {
    const page = createPage({ overrides: { '/_gateway/config': response(500, { error: 'unavailable' }) } });
    const { ids, state } = page;
    await page.flush();
    assert.match(ids.pools.textContent, /Could not load the pool configuration/);
    assert.doesNotMatch(ids.pools.textContent, /No pools configured/);

    delete state.overrides['/_gateway/config'];
    await page.nextTick();
    assert.match(ids.pools.textContent, /m1/);
    assert.doesNotMatch(ids.pools.textContent, /Could not load the pool configuration/);
    assert.equal(state.reloads, 0);

    // Nothing loaded at all: each panel says it could not load; no false empty state.
    const down = createPage({ allFail: 'reject' });
    await down.flush();
    assert.match(down.ids.pools.textContent, /Could not load the pool configuration/);
    assert.doesNotMatch(down.ids.pools.textContent, /No pools configured/);
    assert.match(down.ids.activity.textContent, /Could not load recent activity/);
    assert.doesNotMatch(down.ids.activity.textContent, /No traffic recorded yet/);
    assert.match(down.ids.debug.textContent, /Could not load request logging status/);
    assert.doesNotMatch(down.ids.debug.textContent, /Off/);
    assert.equal(down.ids.unreachable.classList.contains('show'), true);

    down.state.allFail = null;
    await down.nextTick();
    assert.equal(down.ids.unreachable.classList.contains('show'), false);
    assert.equal(down.ids.unreachable.textContent, '');
    assert.match(down.ids.pools.textContent, /m1/);
    assert.match(down.ids.activity.textContent, /\/v1\/messages/);
    assert.match(down.ids.debug.textContent, /On/);
  }

  // 3. A changed health version updates the chip and offers a reload without reloading by itself.
  {
    const page = createPage();
    const { ids, state } = page;
    await page.flush();
    assert.equal(ids.version.textContent, 'v1');
    assert.equal(ids['reload-offer'].classList.contains('show'), false);
    assert.equal(ids['reload-offer'].textContent, '');

    state.version = 'v2';
    await page.nextTick();
    assert.equal(ids.version.textContent, 'v2');
    assert.equal(ids['reload-offer'].classList.contains('show'), true);
    assert.match(ids['reload-offer'].textContent, /new version/i);
    assert.match(ids['reload-offer'].textContent, /Reload page/);
    assert.equal(state.reloads, 0, 'page does not reload automatically');
    const reloadButton = ids['reload-offer'].querySelector('[data-role="reload-page"]');
    assert.ok(reloadButton, 'reload button is present');
    reloadButton.click();
    assert.equal(state.reloads, 1, 'clicking reload asks the browser to reload');

    state.version = 'v1';
    await page.nextTick();
    assert.equal(ids.version.textContent, 'v1');
    assert.equal(ids['reload-offer'].classList.contains('show'), false);
    assert.equal(ids['reload-offer'].textContent, '');
  }

  // 4. Re-probe button is disabled and labelled while its request runs, then
  //    enabled after success, an error response, or a network failure.
  {
    const page = createPage({
      status: [{
        pool: 'auto', concurrency: 1,
        members: [{ nick: 'm1', status: 'exhausted', disabled: false, parked: false, workers: [] }],
      }],
    });
    const { ids, state, document } = page;
    await page.flush();
    const url = '/_gateway/pool/auto/member/m1/reprobe';
    const currentButton = () => ids.pools.querySelector('[data-role="reprobe"]');
    assert.ok(currentButton(), 'reprobe button rendered for exhausted member');

    let resolveReprobe;
    state.overrides[url] = () => new Promise((resolve) => { resolveReprobe = resolve; });
    currentButton().click();
    assert.equal(currentButton().disabled, true, 'disabled while running');
    assert.match(currentButton().textContent, /Re-probing/);
    resolveReprobe(response(200, { healthy: true }));
    await page.flush();
    assert.equal(currentButton().disabled, false, 're-enabled after success');
    assert.equal(currentButton().textContent, 'Reset & re-probe');

    state.overrides[url] = response(502, { error: 'credential rejected' });
    currentButton().click();
    await page.flush();
    assert.equal(currentButton().disabled, false, 're-enabled after error response');
    assert.equal(currentButton().textContent, 'Reset & re-probe');

    state.allFail = 'reject';
    currentButton().click();
    assert.equal(currentButton().disabled, true, 'disabled while network request runs');
    await page.flush();
    assert.equal(currentButton().disabled, false, 're-enabled after network failure');
    assert.equal(currentButton().textContent, 'Reset & re-probe');
    assert.match(ids.banner.textContent, /Re-probe failed: network error/);
    state.allFail = null;
  }

  // 5. Every non-GET action routes a rejected fetch to the banner naming it,
  //    with no unhandled rejection.
  {
    const page = createPage({
      config: [
        { pool: 'auto', concurrency: 1, priority: [], members: [{ nick: 'm1', disabled: false }, { nick: 'm2', disabled: false }] },
        { pool: 'empty', concurrency: 1, priority: [], members: [] },
      ],
      status: [
        { pool: 'auto', concurrency: 1, members: [
          { nick: 'm1', status: 'exhausted', disabled: false, parked: true, workers: [] },
          { nick: 'm2', status: 'idle', disabled: false, parked: false, workers: [] },
        ] },
        { pool: 'empty', concurrency: 1, members: [] },
      ],
    });
    const { ids, state } = page;
    await page.flush();
    state.allFail = 'reject';
    state.confirms = true;
    page.window.confirm = () => true;

    const pools = ids.pools;
    const auto = pools.querySelector('section.pool[data-pool="auto"]');
    const empty = pools.querySelector('section.pool[data-pool="empty"]');
    assert.ok(auto && empty, 'both pools rendered');

    const lastBanner = () => ids.banner.textContent;
    const check = async (label, run) => {
      ids.banner.textContent = '';
      run();
      await page.flush();
      assert.match(lastBanner(), new RegExp(label), `banner names ${label}`);
    };

    await check('Failed to disable member', () => auto.querySelector('[data-role="toggle"]').click());
    await check('Failed to clear park', () => auto.querySelector('[data-role="clear-park"]').click());
    await check('Failed to reorder priority', () => auto.querySelectorAll('button.prio-btn')[2].click());
    await check('Failed to set concurrency', () => {
      page.window.prompt = () => '2';
      auto.querySelector('[data-role="concurrency-control"]').click();
    });
    await check('Failed to move subscription', () => {
      page.window.prompt = () => 'empty';
      auto.querySelector('[data-role="move"]').click();
    });
    await check('Failed to remove subscription', () => auto.querySelector('[data-role="remove"]').click());
    await check('Failed to rename pool', () => {
      page.window.prompt = () => 'renamed';
      auto.querySelector('[data-role="rename-pool"]').click();
    });
    await check('Failed to delete pool', () => empty.querySelector('[data-role="delete-pool"]').click());
    await check('Re-probe failed', () => auto.querySelector('[data-role="reprobe"]').click());
    await check('Failed to add subscription', () => {
      const form = ids.addsub.querySelector('form.add-member');
      form.querySelector('[data-field="nick"]').value = 'new-member';
      form.querySelector('[data-field="pool"]').value = 'auto';
      form.dispatch('submit', { preventDefault() {} });
    });
    await check('Failed to toggle request logging', () => ids.debug.querySelector('button.toggle').click());

    assert.equal(page.consoleErrors.length, 0);
  }

  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(unhandled, [], 'no unhandled promise rejections');
  console.log('dashboard_resilience.test.js: ok');
})().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});

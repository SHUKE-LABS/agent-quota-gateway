'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const { FakeNode } = require('./fake_dom.js');

const html = fs.readFileSync(`${__dirname}/index.html`, 'utf8');
const start = html.indexOf('  function concurrencyInputAction(');
const end = html.indexOf('  function mkInput(', start);
assert.ok(start >= 0 && end > start, 'dashboard quota and worker renderers exist');
assert.ok(!html.includes('data-role="serving"'), 'serving appears only in the Status badge');

function element() {
  const classes = new Set();
  const node = {
    children: [],
    style: {},
    attributes: {},
    setAttribute(name, value) { this.attributes[name] = String(value); },
    removeAttribute(name) { delete this.attributes[name]; },
    classList: {
      add(name) { classes.add(name); },
      remove(name) { classes.delete(name); },
      contains(name) { return classes.has(name); },
    },
    appendChild(child) { this.children.push(child); },
  };
  let textContent = '';
  Object.defineProperty(node, 'textContent', {
    get() { return textContent; },
    set(value) {
      textContent = String(value);
      if (textContent === '') node.children.length = 0;
    },
  });
  return node;
}
class FixedDate extends Date {
  static now() { return Date.parse('2026-01-01T00:00:00Z'); }
}
const context = {
  Date: FixedDate,
  document: { createElement: () => element() },
};
vm.createContext(context);
vm.runInContext(`${html.slice(start, end)};
  this.concurrencyInputAction = concurrencyInputAction;
  this.showConcurrencyControl = showConcurrencyControl;
  this.showsWorkerColumn = showsWorkerColumn;
  this.workerPresentation = workerPresentation;
  this.statusPresentation = statusPresentation;
  this.applyStatusPresentation = applyStatusPresentation;
  this.showsReprobe = showsReprobe;
  this.applyWorkerPresentation = applyWorkerPresentation;
  this.monthlyToolsScope = monthlyToolsScope;
  this.quotaScopeForSnapshot = quotaScopeForSnapshot;
  this.renderQuota = renderQuota;
  this.formatReset = formatReset;
  this.applyLongReset = applyLongReset;`, context);

const orderedStart = html.indexOf('  function orderedMembers(');
const orderedEnd = html.indexOf('\n  function renderMembers(', orderedStart);
assert.ok(orderedStart >= 0 && orderedEnd > orderedStart, 'effective row ordering helper exists');
vm.runInContext(`${html.slice(orderedStart, orderedEnd)}; this.orderedMembers = orderedMembers;`, context);
assert.deepEqual(
  Array.from(context.orderedMembers({ priority: [], members: [{ nick: 'a' }, { nick: 'b' }, { nick: 'c' }] }), (m) => m.nick),
  ['a', 'b', 'c'],
  'undeclared rows follow sorted member order',
);
assert.deepEqual(
  Array.from(context.orderedMembers({ priority: ['b', 'a', 'c'], members: [{ nick: 'a' }, { nick: 'b' }, { nick: 'c' }] }), (m) => m.nick),
  ['b', 'a', 'c'],
  'declared rows follow expanded effective order',
);
assert.ok(!html.includes('priority pool'), 'dashboard does not label pools by routing type');

for (const [utilization, expected] of [[0.995, '99%'], [1, '100%']]) {
  const cell = element();
  context.renderQuota(cell, utilization);
  const label = cell.children[0].children[1].textContent;
  assert.equal(label, expected, `utilization ${utilization}`);
}
const zaiMember = { base_url: 'https://api.z.ai/api/anthropic' };
const zhipuMember = { base_url: 'https://open.bigmodel.cn/api/anthropic' };
const chatMember = { base_url: 'https://api.anthropic.com' };
const zaiScope = context.monthlyToolsScope(zaiMember);
assert.ok(zaiScope, 'Z.ai member gets a monthly tools scope');
assert.strictEqual(context.monthlyToolsScope(zhipuMember), zaiScope, 'Zhipu member shares the tools scope');
assert.equal(context.monthlyToolsScope(chatMember), null, 'weekly chat member has no tools scope');
assert.match(zaiScope.ariaLabel, /Web Search, Web Reader, and Zread/);
assert.match(zaiScope.ariaLabel, /not chat capacity/);

const longSnapshot = {
  unified_7d_utilization: 1,
  unified_7d_reset: '2026-01-02T00:00:00Z',
};
assert.strictEqual(
  context.quotaScopeForSnapshot(longSnapshot, zaiScope, true),
  zaiScope,
  'live Z.ai long quota gets the tools scope',
);
assert.equal(
  context.quotaScopeForSnapshot(longSnapshot, null, true),
  null,
  'active weekly chat member does not inherit a tools scope',
);
assert.equal(
  context.quotaScopeForSnapshot({ unified_7d_reset: longSnapshot.unified_7d_reset }, zaiScope, true),
  null,
  'missing long utilization carries no tools badge',
);
assert.equal(
  context.quotaScopeForSnapshot(longSnapshot, zaiScope, false),
  null,
  'expired long quota carries no tools badge',
);

const scopedCell = element();
context.renderQuota(scopedCell, 1, zaiScope);
assert.equal(scopedCell.children[0].children[1].textContent, '100%');
assert.equal(scopedCell.children[0].children[2].textContent, 'monthly tools');
assert.match(scopedCell.children[0].children[2].attributes['aria-label'], /Web Search, Web Reader, and Zread/);
context.renderQuota(scopedCell, 0.05, null);
assert.equal(scopedCell.children[0].children[1].textContent, '5%', 'poll refresh updates the percentage');
assert.equal(scopedCell.children[0].children.length, 2, 'poll refresh clears the old tools badge');
const chatCell = element();
context.renderQuota(chatCell, 0.42, context.monthlyToolsScope(chatMember));
assert.equal(chatCell.children[0].children[1].textContent, '42%', 'weekly chat long quota remains visible');
assert.equal(chatCell.children[0].children.length, 2, 'weekly chat row has no tools badge');

const resetCell = element();
context.applyLongReset(resetCell, longSnapshot.unified_7d_reset, zaiScope);
assert.match(resetCell.title, /^Monthly tools reset:/);
assert.match(resetCell.attributes['aria-label'], /Web Search, Web Reader, and Zread/);
context.applyLongReset(resetCell, '2025-12-31T00:00:00Z', zaiScope);
assert.equal(resetCell.textContent, '-');
assert.equal(resetCell.title, '', 'expired reset clears its title');
assert.equal(resetCell.attributes['aria-label'], undefined, 'expired reset clears its accessible tools label');

assert.equal(context.formatReset('2026-01-01T01:30:00Z', '5h'), '1h 30m');

assert.equal(context.showConcurrencyControl(1), false, 'single-member pool has no concurrency control');
assert.equal(context.showConcurrencyControl(2), true, 'multi-member pool has concurrency control');
assert.equal(context.showsWorkerColumn(1, [{ workers: ['worker-a'] }]), true, 'concurrency 1 with workers shows worker column');
assert.equal(context.showsWorkerColumn(1, [{ workers: [] }]), false, 'concurrency 1 without workers hides worker column');
assert.equal(context.showsWorkerColumn(2), true, 'concurrency above 1 shows worker column');

for (const raw of ['0', '4', 'abc']) {
  assert.equal(context.concurrencyInputAction(raw, 2, 3).kind, 'invalid', `reject ${raw} without posting`);
}
assert.equal(context.concurrencyInputAction(null, 2, 3).kind, 'ignore', 'Cancel does nothing');
assert.equal(context.concurrencyInputAction('2', 2, 3).kind, 'ignore', 'unchanged value does nothing');
const validConcurrency = context.concurrencyInputAction('3', 2, 3);
assert.equal(validConcurrency.kind, 'post');
assert.equal(validConcurrency.value, 3);

const serving = context.workerPresentation(2, { in_window: true, workers: ['worker-b', 'worker-a'] });
assert.equal(serving.serving, true);
assert.equal(serving.count, 2);
assert.equal(serving.names, 'worker-a, worker-b');
assert.equal(serving.pending, false);
const pending = context.workerPresentation(2, { in_window: false, workers: ['worker-a'] });
assert.equal(pending.pending, true);
assert.equal(pending.title, 'worker-a (moves on next request)');
const pendingCell = element();
context.applyWorkerPresentation(pendingCell, { in_window: false, workers: ['worker-a'] }, 2);
assert.equal(pendingCell.textContent, '1');
assert.equal(pendingCell.title, 'worker-a (moves on next request)');
assert.equal(pendingCell.classList.contains('pending'), true, 'pending worker count is dimmed');
const single = context.workerPresentation(1, { status: 'serving', in_window: false, workers: ['worker-a'] });
assert.equal(single.enabled, true);
assert.equal(single.pending, false);
assert.equal(single.count, 1);
const singlePending = context.workerPresentation(1, { status: 'idle', in_window: false, workers: ['worker-a'] });
assert.equal(singlePending.pending, true, 'concurrency 1 non-serving worker is pending');
assert.equal(singlePending.title, 'worker-a (moves on next request)');
const singleEmpty = context.workerPresentation(1, { status: 'serving', workers: [] });
assert.equal(singleEmpty.enabled, false);
assert.equal(single.serving, true);
assert.equal(singleEmpty.count, 0);

const poolMembers = [
  { nick: 'sticky', status: 'serving', in_window: true, workers: [] },
  { nick: 'worker-serving-a', status: 'serving', in_window: true, workers: ['worker-b'] },
  { nick: 'worker-serving-b', status: 'idle', in_window: true, workers: ['worker-c'] },
  { nick: 'pending', status: 'idle', in_window: false, workers: ['worker-d'] },
  { nick: 'disabled', status: 'disabled', in_window: true, workers: ['worker-e'] },
  { nick: 'exhausted', status: 'exhausted', in_window: true, workers: ['worker-f'] },
  { nick: 'window-only', status: 'idle', in_window: true, workers: [] },
  { nick: 'api-idle', status: 'idle', in_window: true, workers: ['worker-g'] },
];
const badges = poolMembers.map((member) => {
  const badge = element();
  context.applyStatusPresentation(badge, member);
  return { nick: member.nick, text: badge.textContent, dataStatus: badge.attributes['data-status'] };
});
assert.deepEqual(badges, [
  { nick: 'sticky', text: 'serving', dataStatus: 'serving' },
  { nick: 'worker-serving-a', text: 'serving', dataStatus: 'serving' },
  { nick: 'worker-serving-b', text: 'idle', dataStatus: 'idle' },
  { nick: 'pending', text: 'idle', dataStatus: 'idle' },
  { nick: 'disabled', text: 'disabled', dataStatus: 'disabled' },
  { nick: 'exhausted', text: 'exhausted', dataStatus: 'exhausted' },
  { nick: 'window-only', text: 'idle', dataStatus: 'idle' },
  { nick: 'api-idle', text: 'idle', dataStatus: 'idle' },
], 'dashboard uses API status without deriving another value from workers');

for (const member of poolMembers) {
  assert.equal(context.statusPresentation(member), member.status, `status badge preserves API value for ${member.nick}`);
}
assert.equal(context.statusPresentation({ status: 'serving', workers: [] }), 'serving', 'concurrency-one serving needs no worker affinity');

const editStart = html.indexOf('  function editConcurrency(');
const editEnd = html.indexOf('  function toggleMember(', editStart);
assert.ok(editStart >= 0 && editEnd > editStart, 'concurrency prompt handler exists');
const requests = [];
const banners = [];
let promptPrefill = null;
context.window = { prompt: (message, value) => { promptPrefill = value; return null; } };
context.showBanner = (message) => banners.push(message);
context.postJSON = (url, body) => {
  requests.push({ url, body });
  return Promise.resolve({ ok: true });
};
context.refreshAfter = () => Promise.resolve();

const reorderStart = html.indexOf('  function movePriority(');
const reorderEnd = html.indexOf('\n  function editConcurrency(', reorderStart);
assert.ok(reorderStart >= 0 && reorderEnd > reorderStart, 'reorder handler exists');
vm.runInContext(`${html.slice(reorderStart, reorderEnd)}; this.movePriority = movePriority;`, context);
context.cssEscape = (value) => value;
context.root = {
  querySelector: () => ({
    querySelectorAll: () => ['a', 'b', 'c'].map((nick) => ({ getAttribute: () => nick })),
  }),
};
context.movePriority('auto', 2, 0);
assert.equal(requests[0].url, '/_gateway/pool/auto/priority');
assert.deepEqual(Array.from(requests[0].body), ['c', 'a', 'b'], 'reorder writes the full explicit member order');
requests.length = 0;

const addStart = html.indexOf('  function addSubscription(');
const addEnd = html.indexOf('\n  function removeMember(', addStart);
assert.ok(addStart >= 0 && addEnd > addStart, 'add subscription handler exists');
vm.runInContext(`${html.slice(addStart, addEnd)}; this.addSubscription = addSubscription;`, context);
const addFields = (pool) => ({
  nick: { value: 'new-member' },
  cred: { value: '' },
  base: { value: '' },
  pool: { value: pool },
  poolName: { value: '' },
});
const addPrompts = [];
context.window.prompt = (message) => { addPrompts.push(message); return null; };
context.currentViews = [{ pool: 'default', priority: [], members: [{ nick: 'a' }] }];
context.NEW_POOL = '__new__';
const beforeDefaultAdd = requests.length;
context.addSubscription(addFields('default'));
assert.equal(addPrompts.length, 0, 'adding to sorted-default pool needs no placement prompt');
assert.equal(requests.length, beforeDefaultAdd + 1, 'sorted-default add is submitted directly');
assert.equal(requests.at(-1).body.placement, undefined, 'sorted-default add omits placement');

context.currentViews = [{ pool: 'ordered', priority: ['a', 'b'], members: [{ nick: 'a' }, { nick: 'b' }] }];
context.addSubscription(addFields('ordered'));
assert.equal(addPrompts.length, 1, 'adding to explicitly ordered pool requests placement');

const moveStart = html.indexOf('  function moveMember(');
const moveEnd = html.indexOf('\n  function postMove(', moveStart);
assert.ok(moveStart >= 0 && moveEnd > moveStart, 'move handler exists');
vm.runInContext(`${html.slice(moveStart, moveEnd)}; this.moveMember = moveMember;`, context);
const moves = [];
context.postMove = (from, nick, body) => { moves.push({ from, nick, body }); };
const movePrompts = [];
context.window.prompt = (message) => { movePrompts.push(message); return 'default'; };
context.currentViews = [
  { pool: 'source', priority: [], members: [{ nick: 'moving' }] },
  { pool: 'default', priority: [], members: [{ nick: 'a' }] },
];
context.moveMember('source', 'moving');
assert.equal(movePrompts.length, 1, 'move into sorted-default pool only asks for target');
assert.equal(moves.length, 1);
assert.equal(moves[0].body.placement, undefined, 'sorted-default move omits placement');

movePrompts.length = 0;
context.window.prompt = (message) => {
  movePrompts.push(message);
  return movePrompts.length === 1 ? 'ordered' : null;
};
context.currentViews = [
  { pool: 'source', priority: [], members: [{ nick: 'moving' }] },
  { pool: 'ordered', priority: ['a', 'b'], members: [{ nick: 'a' }, { nick: 'b' }] },
];
context.moveMember('source', 'moving');
assert.equal(movePrompts.length, 2, 'move into explicitly ordered pool asks for placement');
requests.length = 0;
vm.runInContext(`${html.slice(editStart, editEnd)}; this.editConcurrency = editConcurrency;`, context);
for (const raw of ['0', '4', 'abc']) {
  context.window.prompt = (message, value) => { promptPrefill = value; return raw; };
  context.editConcurrency('auto', 2, 3);
  assert.equal(requests.length, 0, `invalid ${raw} sends no request`);
}
assert.equal(promptPrefill, '2', 'prompt is pre-filled with current concurrency');
context.window.prompt = () => null;
context.editConcurrency('auto', 2, 3);
context.window.prompt = () => '2';
context.editConcurrency('auto', 2, 3);
assert.equal(requests.length, 0, 'Cancel and unchanged input send no request');
context.window.prompt = () => '3';
context.editConcurrency('auto', 2, 3);
assert.equal(requests.length, 1, 'valid changed input sends one request');
assert.equal(requests[0].url, '/_gateway/pool/auto/concurrency');
assert.equal(requests[0].body.concurrency, 3);
assert.equal(banners.length, 3, 'invalid input shows an error');

// "Reset & re-probe" (issue #350): shown on every out-of-rotation member,
// hidden on serving, idle and disabled ones.
for (const [member, want] of [
  [{ status: 'exhausted', parked: false, disabled: false }, true],
  [{ status: 'exhausted', parked: true, disabled: false }, true],
  [{ status: 'idle', parked: true, disabled: false }, true],
  [{ status: 'serving', parked: false, disabled: false }, false],
  [{ status: 'idle', parked: false, disabled: false }, false],
  [{ status: 'disabled', parked: false, disabled: true }, false],
  [{ status: 'disabled', parked: true, disabled: true }, false],
]) {
  assert.equal(context.showsReprobe(member), want, `reprobe visibility for ${JSON.stringify(member)}`);
}

context.setReprobing = () => {};
const reprobeStart = html.indexOf('  function reprobeMember(');
const reprobeEnd = html.indexOf('\n  function addSubscription(', reprobeStart);
assert.ok(reprobeStart >= 0 && reprobeEnd > reprobeStart, 'reprobe handler exists');
vm.runInContext(`${html.slice(reprobeStart, reprobeEnd)}; this.reprobeMember = reprobeMember;`, context);

// Poller badge (issue #425): run the real render, merge and live-status
// functions on a minimal DOM, in a context of their own.
{
  const slice = (from, to) => {
    const a = html.indexOf(from);
    const b = html.indexOf(to, a);
    assert.ok(a >= 0 && b > a, `dashboard source contains ${from.trim()}`);
    return html.slice(a, b);
  };
  const root = new FakeNode('main');
  const ui = {
    root,
    document: { createElement: (tag) => new FakeNode(tag) },
    cssEscape: (value) => value,
    configStale: false,
    renderMembers: () => {
      const table = new FakeNode('table');
      table.className = 'members';
      return table;
    },
    loadConfig: () => { throw new Error('poller change must not trigger a reconcile'); },
  };
  vm.createContext(ui);
  vm.runInContext([
    html.slice(start, end),
    slice('  function pollerState(', '  function sanitizeView('),
    slice('  function renderSection(', '  // orderedMembers returns'),
    slice('  function liveRoster(', '  function renderAll('),
  ].join('\n'), ui);

  const view = (pool) => ({ pool, concurrency: 1, priority: [], members: [] });
  const live = (pool, poller) => ({ pool, concurrency: 1, members: [], ...(poller && { poller }) });
  const badgesIn = (node) => node.querySelectorAll('[data-role="poller"]');
  const at = '2026-01-01T00:00:00Z';
  const ok = { last_success: at, consecutive_failures: 0, stale: false };
  const failing = { last_success: at, consecutive_failures: 3, stale: true, last_error: 'quota endpoint unreachable' };

  const section = ui.renderSection(view('zai'));
  const plain = ui.renderSection(view('claude'));
  root.appendChild(section);
  root.appendChild(plain);
  const apply = (poller) => ui.applyLiveStatus([live('zai', poller), live('claude')]);
  assert.equal(badgesIn(section).length, 0, 'config view alone has no poller badge');

  for (const [poller, state, label] of [
    [ok, 'ok', 'poller ok'],
    [{ last_success: at, consecutive_failures: 0, stale: true }, 'stale', 'poller stale'],
    [failing, 'failing', 'poller failing (3x)'],
    [{ last_success: null, consecutive_failures: 2, stale: true }, 'failing', 'poller failing (2x)'],
    [{ last_success: null, consecutive_failures: 0, stale: true }, 'never', 'never polled'],
  ]) {
    apply(null);
    assert.equal(badgesIn(section).length, 0, 'badge is removed when the poller block disappears');
    apply(poller);
    assert.equal(badgesIn(section).length, 1, `${label}: one badge`);
    const [badge] = badgesIn(section);
    assert.equal(badge.textContent, label);
    assert.equal(badge.getAttribute('data-state'), state);
    assert.ok(badge.classList.contains('poller'), 'badge carries the styled class');
    assert.equal(badge.title, poller.last_error ? `Last poll error: ${poller.last_error}` : '');
  }

  apply(failing);
  const [before] = badgesIn(section);
  apply(ok);
  assert.equal(badgesIn(section).length, 1, 'recovery leaves exactly one badge');
  assert.strictEqual(badgesIn(section)[0], before, 'recovery updates the same badge');
  assert.equal(before.textContent, 'poller ok');
  assert.equal(before.getAttribute('data-state'), 'ok');
  assert.equal(before.title, '', 'recovery clears the old error tooltip');
  assert.equal(badgesIn(plain).length, 0, 'untracked pool never shows a badge');

  const merged = ui.mergeLiveStatus([view('zai'), view('claude')], [live('zai', failing), live('claude')]);
  assert.deepEqual(merged[0].poller, failing, 'mergeLiveStatus keeps the poller block');
  assert.equal(badgesIn(ui.renderSection(merged[0]))[0].textContent, 'poller failing (3x)', 're-render keeps the badge');
  assert.equal(badgesIn(ui.renderSection(merged[1])).length, 0, 're-render adds no badge to an untracked pool');
}

// Model-scoped limits (issue #435): the real member row, before and after a
// poll that reports a scoped window and a family park.
{
  const slice = (from, to) => {
    const a = html.indexOf(from);
    const b = html.indexOf(to, a);
    assert.ok(a >= 0 && b > a, `dashboard source contains ${from.trim()}`);
    return html.slice(a, b);
  };
  const root = new FakeNode('main');
  const ui = {
    Date: FixedDate,
    root,
    document: { createElement: (tag) => new FakeNode(tag) },
    cssEscape: (value) => value,
    configStale: false,
    reprobing: {},
    loadConfig: () => { throw new Error('a model park must not trigger a reconcile'); },
  };
  vm.createContext(ui);
  vm.runInContext([
    html.slice(start, end),
    slice('  function pollerState(', '  function sanitizeView('),
    slice('  function renderSection(', '  function concurrencyInputAction('),
    slice('  function memberKey(', '  function reprobeMember('),
    slice('  function liveRoster(', '  function renderAll('),
  ].join('\n'), ui);

  const section = ui.renderSection({ pool: 'auto', concurrency: 1, priority: [], members: [{ nick: 'a' }] });
  root.appendChild(section);
  const role = (name) => section.querySelector(`[data-role="${name}"]`);
  const poll = (snapshot) => ui.applyLiveStatus([{
    pool: 'auto', concurrency: 1, members: [{ nick: 'a', status: 'serving', parked: false, snapshot }],
  }]);
  const visible = (name) => role(name).style.display !== 'none';
  assert.equal(visible('model-parks'), false, 'a config row names no parked family');

  const week = { unified_7d_utilization: 0.62, unified_7d_reset: '2026-01-04T00:00:00Z' };
  poll({
    ...week,
    unified_scoped: {
      '7d_oi': { status: 'rejected', utilization: 1, reset: '2026-01-05T02:00:00Z' },
      '7d_old': { status: 'rejected', utilization: 1, reset: '2025-12-31T00:00:00Z' },
      seven_day_opus: { status: 'rejected', reset: '2026-01-02T00:00:00Z' },
    },
    model_parks: { opus: '2026-01-02T00:00:00Z', fable: '2026-01-05T02:00:00Z', gone: '2025-12-31T00:00:00Z' },
  });
  const lines = (name) => role(name).querySelectorAll('.scoped-window').map((n) => n.textContent);
  assert.deepEqual(lines('quota-long'), ['7d_oi 100%', 'seven_day_opus rejected'], 'live scoped windows are listed');
  assert.deepEqual(lines('reset-long'), ['7d_oi 4d 2h 0m', 'seven_day_opus 1d 0h 0m'], 'each with its reset');
  assert.match(role('quota-long').textContent, /^62%/, 'the whole-seat window stays');
  assert.equal(role('status').textContent, 'serving', 'the seat still serves other models');
  assert.equal(role('model-parks').textContent, 'out for fable, opus');
  assert.match(role('model-parks').title, /^fable until 2026-01-05 .*\nopus until 2026-01-02 /);
  assert.equal(visible('model-parks'), true);
  assert.equal(visible('clear-park'), true, 'a family park can be cleared');
  assert.equal(visible('reprobe'), false, 'a re-probe uses another model, so it is not offered');

  poll(week);
  assert.deepEqual(lines('quota-long'), [], 'the next poll removes the scoped lines');
  assert.equal(visible('model-parks'), false);
  assert.equal(visible('clear-park'), false);
}

(async () => {
  // Let the earlier handlers' pending postJSON().then(refreshAfter) chains
  // settle before the stubs below are swapped in.
  await new Promise((resolve) => setImmediate(resolve));
  const reprobeRequests = [];
  const refreshes = [];
  let reprobeReply = { ok: true, status: 200, body: { healthy: true } };
  context.postJSON = (url, body) => {
    reprobeRequests.push({ url, body });
    return Promise.resolve(reprobeReply);
  };
  context.refreshAfter = (resp, msg) => { refreshes.push({ resp, msg }); return Promise.resolve(); };
  banners.length = 0;

  context.window.confirm = () => false;
  await context.reprobeMember('auto', 'ccxe');
  assert.equal(reprobeRequests.length, 0, 'Cancel sends no reprobe');
  assert.equal(refreshes.length, 0, 'Cancel does not refresh');

  context.window.confirm = () => true;
  await context.reprobeMember('auto', 'ccxe');
  assert.equal(reprobeRequests.length, 1, 'confirm sends one reprobe');
  assert.equal(reprobeRequests[0].url, '/_gateway/pool/auto/member/ccxe/reprobe');
  assert.equal(reprobeRequests[0].body, null);
  assert.equal(refreshes.length, 1, 'reprobe refreshes the view');
  assert.equal(banners.length, 0, 'healthy reprobe shows no banner');

  reprobeReply = { ok: true, status: 200, body: { healthy: false } };
  await context.reprobeMember('auto', 'ccxe');
  assert.equal(refreshes.length, 2, 'still-exhausted reprobe refreshes the view');
  assert.equal(banners.length, 1, 'still-exhausted reprobe reports it');
  assert.match(banners[0], /"ccxe" stays out of rotation: its quota is still exhausted or its key was rejected/);

  reprobeReply = { ok: false, status: 502, body: { error: 'credential rejected' } };
  await context.reprobeMember('auto', 'ccxe');
  assert.equal(refreshes.at(-1).resp, reprobeReply, 'a failed reprobe is reported through refreshAfter');
  assert.equal(refreshes.at(-1).msg, 'Re-probe failed');
})().catch((err) => { console.error(err); process.exitCode = 1; });

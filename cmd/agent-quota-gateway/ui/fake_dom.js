'use strict';

// Minimal DOM for the dashboard tests: only what index.html's script uses.

const assert = require('node:assert/strict');

class FakeNode {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.parent = null;
    this.attributes = {};
    this.listeners = {};
    this.className = '';
    this.text = '';
    this.title = '';
    this.style = {};
    this.disabled = false;
    this.typed = null;
    const names = () => this.className.split(' ').filter(Boolean);
    this.classList = {
      contains: (name) => names().includes(name),
      add: (name) => { this.className = [...new Set([...names(), name])].join(' '); },
      remove: (name) => { this.className = names().filter((n) => n !== name).join(' '); },
    };
  }
  get textContent() { return this.text + this.children.map((c) => c.textContent).join(''); }
  set textContent(value) { this.children = []; this.text = String(value); }
  set innerHTML(value) {
    assert.equal(value, '', 'the page only ever clears innerHTML');
    this.textContent = '';
  }
  // A select starts on its first option, like in a browser.
  get value() {
    if (this.typed !== null) return this.typed;
    return this.tag === 'select' && this.children.length ? this.children[0].value : '';
  }
  set value(value) { this.typed = String(value); }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  getAttribute(name) { return name in this.attributes ? this.attributes[name] : null; }
  removeAttribute(name) { delete this.attributes[name]; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  dispatchEvent(event) { (this.listeners[event.type] || []).forEach((fn) => fn(event)); }
  // A disabled button gets no click, like in a browser.
  click() { if (!this.disabled) this.dispatchEvent({ type: 'click' }); }
  focus() {}
  appendChild(child) { return this.insertBefore(child, null); }
  insertBefore(child, before) {
    const at = before ? this.children.indexOf(before) : this.children.length;
    assert.ok(at >= 0, 'insertBefore reference is a child');
    this.children.splice(at, 0, child);
    child.parent = this;
    return child;
  }
  remove() {
    this.parent.children.splice(this.parent.children.indexOf(this), 1);
    this.parent = null;
  }
  // Matches the last compound of a selector: tag, .class, [attr], [attr="v"].
  matches(selector) {
    const last = selector.split(' ').at(-1);
    const tag = last.match(/^[a-z0-9]+/);
    if (tag && tag[0] !== this.tag) return false;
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

module.exports = { FakeNode };

import { call } from 'ruza:js-code-mode/tools@0.1.0';

const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const stringify = JSON.stringify;
const parse = JSON.parse;
const finite = Number.isFinite;
const TypeErrorCtor = TypeError;
const stringifyError = String;
const isArray = Array.isArray;
const freeze = Object.freeze;
const encode = (value) => {
  const json = stringify(value, (_key, item) => {
    const type = typeof item;
    if (type === 'undefined' || type === 'function' || type === 'symbol' ||
        type === 'bigint' || (type === 'number' && !finite(item))) {
      throw new TypeErrorCtor('value must be strict JSON');
    }
    return item;
  });
  if (typeof json !== 'string') throw new TypeErrorCtor('value must be strict JSON');
  return json;
};

// Remove misleading platform stubs; the component import allowlist is the boundary.
for (const name of ['fetch', 'Request', 'Response', 'Headers', 'WebSocket',
  'XMLHttpRequest', 'EventSource', 'crypto', 'performance', 'setTimeout',
  'setInterval', 'clearTimeout', 'clearInterval']) {
  if (Object.getOwnPropertyDescriptor(globalThis, name)?.configurable) {
    delete globalThis[name];
  }
}

// Names that must not turn into tool calls: the bridge's own methods, and properties the language
// reads on its own, such as `then` when a script awaits the object.
const reserved = freeze({
  call: true, all: true, then: true, catch: true, finally: true, constructor: true,
  toString: true, valueOf: true, toJSON: true, __proto__: true, prototype: true,
  hasOwnProperty: true, isPrototypeOf: true, propertyIsEnumerable: true, toLocaleString: true,
});
const callTool = async (name, args) => {
  if (typeof name !== 'string') throw new TypeErrorCtor('tool name must be a string');
  return parse(call(name, encode(args)));
};
// The host import is synchronous, so a batch runs in order and stops at the first failure.
const callAll = async (calls) => {
  if (!isArray(calls)) throw new TypeErrorCtor('tools.all expects an array of calls');
  const requests = [];
  for (let i = 0; i < calls.length; i++) {
    const entry = calls[i];
    if (isArray(entry) && entry.length === 2) {
      requests[i] = { name: entry[0], args: entry[1] };
    } else if (entry !== null && typeof entry === 'object' && typeof entry.name === 'string') {
      requests[i] = { name: entry.name, args: entry.args === undefined ? {} : entry.args };
    } else {
      throw new TypeErrorCtor('each tools.all entry must be {name, args} or [name, args]');
    }
  }
  const results = [];
  for (let i = 0; i < requests.length; i++) {
    results[i] = await callTool(requests[i].name, requests[i].args);
  }
  return results;
};
const tools = new Proxy(freeze({ call: callTool, all: callAll }), {
  get(_target, name) {
    if (name === 'call') return callTool;
    if (name === 'all') return callAll;
    if (typeof name !== 'string' || reserved[name]) return undefined;
    return (args) => callTool(name, args === undefined ? {} : args);
  },
  set() { return false; },
  deleteProperty() { return false; },
});

export async function run(source) {
  try {
    const result = await new AsyncFunction('tools', '"use strict";\n' + source)(tools);
    return encode(result);
  } catch (error) {
    throw stringifyError(error?.message ?? error);
  }
}

export async function runResumableV1(source) {
  const unavailable = () => { throw new TypeErrorCtor('ambient time and randomness are unavailable in resumable code mode'); };
  for (const name of ['Date', 'Temporal', 'Intl', 'performance', 'WeakRef',
    'FinalizationRegistry', 'Atomics', 'SharedArrayBuffer']) {
    Object.defineProperty(globalThis, name, { value: undefined, writable: false, configurable: false });
  }
  Object.defineProperty(Math, 'random', { value: unavailable, writable: false, configurable: false });
  return run(source);
}

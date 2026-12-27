(function(host, hostBatch, source, resumable) {
    if (resumable) {
        // Rebuilding a suspended script must not observe a new clock or random seed.
        // Disable these ambient sources before compiling any user code.
        const unavailable = () => { throw new TypeError('ambient time and randomness are unavailable in resumable code mode'); };
        for (const name of ['Date', 'Atomics', 'SharedArrayBuffer']) {
            Object.defineProperty(globalThis, name, { value: undefined, writable: false, configurable: false });
        }
        Object.defineProperty(Math, 'random', { value: unavailable, writable: false, configurable: false });
    }
    const stringify = JSON.stringify;
    const parse = JSON.parse;
    const finite = Number.isFinite;
    const TypeErrorCtor = TypeError;
    const PromiseCtor = Promise;
    const isArray = Array.isArray;
    const freeze = Object.freeze;
    const ProxyCtor = Proxy;
    const resolved = PromiseCtor.resolve();
    const RESERVED = {
        call: true,
        all: true,
        then: true,
        catch: true,
        finally: true,
        constructor: true,
        toString: true,
        valueOf: true,
        toJSON: true,
        __proto__: true,
        prototype: true,
        hasOwnProperty: true,
        isPrototypeOf: true,
        propertyIsEnumerable: true,
        toLocaleString: true,
    };
    const encode = value => {
        const json = stringify(value, (key, item) => {
            const type = typeof item;
            if (type === 'undefined' || type === 'function' || type === 'symbol' || type === 'bigint' || (type === 'number' && !finite(item)))
                throw new TypeErrorCtor('value must be strict JSON');
            return item;
        });
        if (typeof json !== 'string') throw new TypeErrorCtor('value must be strict JSON');
        return json;
    };

    let pending = [];
    let scheduled = false;

    const flush = () => {
        scheduled = false;
        const batch = pending;
        pending = [];
        if (batch.length === 0) return;
        if (batch.length === 1) {
            const item = batch[0];
            try {
                item.resolve(parse(host(item.name, item.encoded)));
            } catch (err) {
                item.reject(err);
            }
            return;
        }
        let payload = '[';
        for (let i = 0; i < batch.length; i++) {
            if (i > 0) payload += ',';
            payload += '{"name":' + stringify(batch[i].name) + ',"args":' + batch[i].encoded + '}';
        }
        payload += ']';
        let rawResults;
        try {
            rawResults = parse(hostBatch(payload));
        } catch (err) {
            for (let i = 0; i < batch.length; i++) {
                batch[i].reject(err);
            }
            return;
        }
        if (!isArray(rawResults) || rawResults.length !== batch.length) {
            const err = new TypeErrorCtor('invalid host batch response');
            for (let i = 0; i < batch.length; i++) {
                batch[i].reject(err);
            }
            return;
        }
        for (let i = 0; i < batch.length; i++) {
            batch[i].resolve(rawResults[i]);
        }
    };

    const call = (name, arguments_) => {
        if (typeof name !== 'string') {
            return PromiseCtor.reject(new TypeErrorCtor('tool name must be a string'));
        }
        let encoded;
        try {
            encoded = encode(arguments_);
        } catch (err) {
            return PromiseCtor.reject(err);
        }
        return new PromiseCtor((resolve, reject) => {
            pending[pending.length] = { name, encoded, resolve, reject };
            if (!scheduled) {
                scheduled = true;
                resolved.then(flush);
            }
        });
    };

    const all = calls => {
        if (!isArray(calls)) {
            return PromiseCtor.reject(new TypeErrorCtor('tools.all expects an array of calls'));
        }
        const promises = [];
        for (let i = 0; i < calls.length; i++) {
            const entry = calls[i];
            if (isArray(entry) && entry.length === 2) {
                promises[i] = call(entry[0], entry[1]);
            } else if (entry !== null && typeof entry === 'object' && typeof entry.name === 'string') {
                promises[i] = call(entry.name, entry.args === undefined ? {} : entry.args);
            } else {
                return PromiseCtor.reject(new TypeErrorCtor('each tools.all entry must be {name, args} or [name, args]'));
            }
        }
        return PromiseCtor.all(promises);
    };

    const baseTools = freeze({ call, all });
    const tools = new ProxyCtor(baseTools, {
        get(target, prop) {
            if (prop === 'call') return call;
            if (prop === 'all') return all;
            if (typeof prop === 'string' && !RESERVED[prop]) {
                return arguments_ => call(prop, arguments_ === undefined ? {} : arguments_);
            }
            return undefined;
        },
        set() { return false; },
        deleteProperty() { return false; },
    });

    const AsyncFunction = (async function() {}).constructor;
    const execute = new AsyncFunction('tools', '"use strict";\n' + source);
    return (async () => encode(await execute(tools)))();
})

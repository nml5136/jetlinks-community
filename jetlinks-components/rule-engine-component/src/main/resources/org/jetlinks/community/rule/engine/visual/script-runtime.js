// One interpreter per running flow or replay. No Java objects are exposed to script functions.
(function (root) {
    'use strict';
    var compile = Function;
    var allowed = ('Object Array Function String Boolean Number Math Date RegExp Error EvalError RangeError ReferenceError ' +
        'SyntaxError TypeError URIError JSON NaN Infinity undefined isNaN isFinite parseFloat parseInt encodeURI decodeURI ' +
        'encodeURIComponent decodeURIComponent Map Set WeakMap WeakSet Symbol ArrayBuffer DataView ' +
        'Int8Array Uint8Array Int16Array Uint16Array Int32Array Uint32Array Float32Array Float64Array Uint8ClampedArray').split(' ');
    Object.getOwnPropertyNames(root).forEach(function (key) {
        if (allowed.indexOf(key) < 0) {
            var descriptor = Object.getOwnPropertyDescriptor(root, key);
            if (descriptor.configurable) delete root[key];
            else if (descriptor.writable) root[key] = undefined;
        }
    });
    var handlers = Object.create(null), scopes = Object.create(null);
    var stringify = JSON.stringify, parse = JSON.parse;
    function empty(v) { return v === undefined || v === null; }
    function unwrap(value) { return value instanceof Scalar ? value.value : value; }
    // Scope operations use a local synchronous result with the Mono combinators used in Pro flows.
    function Scalar(value) { this.value = value; }
    Scalar.prototype = {
        map: function (fn) { return empty(this.value) ? this : new Scalar(unwrap(fn(this.value))); },
        flatMap: function (fn) { return this.map(fn); },
        then: function (value) { return new Scalar(unwrap(value)); },
        thenReturn: function (value) { return new Scalar(value); },
        defaultIfEmpty: function (value) { return empty(this.value) ? new Scalar(value) : this; },
        switchIfEmpty: function (value) { return empty(this.value) ? value : this; },
        orElse: function (v) { return empty(this.value) ? v : this.value; },
        isPresent: function () { return !empty(this.value); },
        get: function () { return this.value; },
        block: function () { return this.value; }
    };
    function dictionary(obj) {
        if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return obj;
        var methods = {
            get: function (key) { return obj[key]; },
            put: function (key, value) { var old = obj[key]; obj[key] = value; return old; },
            containsKey: function (key) { return Object.prototype.hasOwnProperty.call(obj, key); },
            remove: function (key) { var old = obj[key]; delete obj[key]; return old; }
        };
        Object.keys(methods).forEach(function (key) {
            if (!(key in obj)) Object.defineProperty(obj, key, {value: methods[key], configurable: true});
        });
        return obj;
    }
    function scope(id) {
        if (!(id in scopes)) {
            if (Object.keys(scopes).length >= 128) throw Error('scope limit');
            scopes[id] = Object.create(null);
        }
        var s = scopes[id];
        function put(key, value) {
            if (!(key in s) && Object.keys(s).length >= 128) throw Error('scope limit');
            s[key] = value;
            return new Scalar();
        }
        return {
            get: function (k) { return new Scalar(s[k]); },
            put: put,
            putAll: function (values) {
                Object.keys(values).forEach(function (key) { put(key, values[key]); });
                return new Scalar();
            },
            clear: function () {
                Object.keys(s).forEach(function (key) { delete s[key]; });
                return new Scalar();
            },
            all: function () {
                var result = Object.create(null);
                var keys = arguments.length ? Array.prototype.slice.call(arguments) : Object.keys(s);
                keys.forEach(function (key) { result[key] = s[key]; });
                return new Scalar(dictionary(result));
            },
            counter: function (name) {
                var key = '$counter:' + (name || '');
                function current() { return Number(s[key] || 0); }
                function set(value) {
                    if (!isFinite(value)) throw Error('invalid counter');
                    put(key, Number(value));
                    return new Scalar(current());
                }
                return {
                    inc: function (n) { return set(current() + Number(empty(n) ? 1 : n)); },
                    dec: function (n) { return set(current() - Number(empty(n) ? 1 : n)); },
                    get: function () { return new Scalar(current()); },
                    getAndSet: function (n) { var old = current(); set(n); return new Scalar(old); },
                    setAndGet: set
                };
            },
            node: function (key) { return scope('node:' + key); }
        };
    }
    var logs = [], logger = {};
    ['info','debug','log','trace','warn','error'].forEach(function (level) {
        logger[level] = function (format) {
            if (logs.length >= 4) return;
            var args = arguments, index = 1;
            var text = String(format).replace(/\{\}/g, function () {
                var value = args[index++];
                return typeof value === 'object' ? stringify(value) : String(value);
            });
            logs.push(level + ' ' + text.substring(0, 256));
        };
    });
    function register(req) {
        var callback;
        var context = {
            node: function (key) { return scope('node:' + (key || req.node)); },
            flow: function (key) {
                if (key && key !== req.flow) throw Error('foreign flow');
                return scope('flow');
            },
            scope: function (key) { return scope('context:' + (key && key.contextId || key || req.flow)); },
            global: function () { return scope('global'); },
            getLogger: function () { return logger; },
            logger: function () { return logger; }
        };
        var handler = {
            onMessage: function (fn) { callback = fn; return handler; },
            newList: function () { return Array.prototype.slice.call(arguments); },
            blocking: function () { return handler; }
        };
        compile('handler', 'context', 'logger', '"use strict";\n' + req.source)(handler, context, logger);
        if (typeof callback !== 'function') throw Error('missing handler');
        handlers[req.node] = callback;
    }
    return function (request) {
        logs = [];
        var req = parse(request);
        if (req.source) register(req);
        var data = dictionary(req.data), headers = dictionary(req.headers || {});
        var msg = {
            data: data, id: req.id || data.messageId || '', contextId: req.contextId || req.flow,
            getData: function () { return this.data; },
            getId: function () { return this.id; },
            getContextId: function () { return this.contextId; },
            getHeaders: function () { return headers; },
            getHeader: function (key) { return new Scalar(Object.prototype.hasOwnProperty.call(headers, key) ? headers[key] : undefined); },
            dataToMap: function () { return dictionary(this.data); },
            async: function (value) { unwrap(value); return this; }
        };
        msg.original = {
            id: msg.id, data: data, contextId: msg.contextId,
            getData: msg.getData, getId: msg.getId, getContextId: msg.getContextId,
            getHeader: msg.getHeader, getHeaders: msg.getHeaders
        };
        msg.getOriginal = function () { return msg.original; };
        var fn = handlers[req.node];
        var result = unwrap(fn(msg));
        var ports = req.outputs === 0 || empty(result) ? [] :
            req.outputs > 1 && Array.isArray(result) ? result : [result];
        return stringify({logs: logs, ports: ports.map(function (v) {
            v = unwrap(v);
            return v === msg ? msg.data : v;
        })}, function (k, v) {
            if (typeof v === 'number' && !isFinite(v)) throw Error('invalid number');
            return v;
        });
    };
})(this)

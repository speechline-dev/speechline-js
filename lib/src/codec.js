// The codec (docs/sdk.md, "Messages"): protobuf binary <-> proto3 JSON objects, from the generated schema, by the
// rules lerna-server's bridge follows (core/json.c), so a message reads the same over gRPC and over the WebSocket:
//   - keys: each field's JSON name (lowerCamelCase); either name is read
//   - 64-bit integers as decimal strings (read: a string, a number or a BigInt); enums by name (an unknown number as
//     the number); bytes as base64 (read: base64 or a Uint8Array); floats in the shortest form that reads back,
//     "NaN", "Infinity" and "-Infinity" as strings
//   - a field at its default is left out, unless it is in a oneof or a message; empty lists and maps too
//   - google.protobuf.Any: {"@type": url, ...its fields} ({"@type", "value"} when it holds an Any); an Any of a type
//     the schema lacks reads as {"@type": url, "@bytes": base64}
// Encoding writes canonical binary: fields in number order, packed numeric lists, maps by key.
import * as schema from "./schema.js";

// FieldDescriptorProto.Type
const DOUBLE = 1, FLOAT = 2, INT64 = 3, UINT64 = 4, INT32 = 5, FIXED64 = 6, FIXED32 = 7, BOOL = 8, STRING = 9,
    MESSAGE = 11, BYTES = 12, UINT32 = 13, ENUM = 14, SFIXED32 = 15, SFIXED64 = 16, SINT32 = 17, SINT64 = 18;
const WIDE = new Set([INT64, UINT64, FIXED64, SFIXED64, SINT64]);
const SIGNED = new Set([INT32, SINT32, SFIXED32, INT64, SINT64, SFIXED64]);
const ANY = "google.protobuf.Any";
const MAX_DEPTH = 64;

// a value for an error message: JSON where it can be (a BigInt as 5n; a cycle, or anything else, by String; an object
// with no prototype by its tag)
function show(v) {
    let t;
    try {
        t = JSON.stringify(v, (k, x) => (typeof x === "bigint" ? `${x}n` : x));
    } catch {
        // (a cycle)
    }
    if (t === undefined) {
        try {
            t = String(v);
        } catch {
            t = Object.prototype.toString.call(v);
        }
    }
    return t.length > 200 ? `${t.slice(0, 200)}...` : t;
}

/** A byte view of bytes: a Uint8Array as it is, another typed array or a DataView by its bytes (not its elements), an
 * ArrayBuffer; anything else is a TypeError.
 * @param {ArrayBuffer|ArrayBufferView} b @returns {Uint8Array} */
export function bytesOf(b) {
    if (b instanceof Uint8Array) return b;
    if (ArrayBuffer.isView(b)) return new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
    if (b instanceof ArrayBuffer) return new Uint8Array(b);
    throw new TypeError("bytes: a typed array, a DataView or an ArrayBuffer");
}

export class CodecError extends Error {
    constructor(path, message) {
        super(`${path || "(the message)"}: ${message}`);
        this.name = "CodecError";
        this.path = path;
    }
}

// ---------------------------------------------------------------------------------------------------- base64, UTF-8
const B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const B64_IN = new Int16Array(256).fill(-1);
for (let i = 0; i < 64; i++) B64_IN[B64.charCodeAt(i)] = i;
B64_IN["-".charCodeAt(0)] = 62;  // (the URL-safe alphabet too)
B64_IN["_".charCodeAt(0)] = 63;

/** @param {Uint8Array} b @returns {string} standard base64, padded */
export function toBase64(b) {
    let s = "";
    for (let i = 0; i < b.length; i += 3) {
        const x = (b[i] << 16) | ((i + 1 < b.length ? b[i + 1] : 0) << 8) | (i + 2 < b.length ? b[i + 2] : 0);
        s += B64[x >> 18] + B64[(x >> 12) & 63] + (i + 1 < b.length ? B64[(x >> 6) & 63] : "=") +
             (i + 2 < b.length ? B64[x & 63] : "=");
    }
    return s;
}

/** @param {string} s base64, standard or URL-safe, padded or not @returns {Uint8Array} */
export function fromBase64(s, path = "") {
    let n = s.length;
    while (n > 0 && s[n - 1] === "=") n--;
    // padded: to a multiple of 4, with 1 or 2 "="; or not padded at all
    if (n % 4 === 1 || (n < s.length && (s.length % 4 !== 0 || s.length - n > 2))) throw new CodecError(path, "not base64");
    const out = new Uint8Array((n * 3) >> 2);
    let acc = 0, bits = 0, k = 0;
    for (let i = 0; i < n; i++) {
        const c = s.charCodeAt(i), v = c < 256 ? B64_IN[c] : -1;
        if (v < 0) throw new CodecError(path, "not base64");
        acc = ((acc << 6) | v) & 0xffffff;
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out[k++] = (acc >> bits) & 255;
        }
    }
    return out;
}

const utf8Enc = new TextEncoder();
const utf8Dec = new TextDecoder("utf-8", {fatal: true, ignoreBOM: true});  // (a leading U+FEFF is the string's)
const LONE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/;
const wellFormed = (s) => (s.isWellFormed ? s.isWellFormed() : !LONE.test(s));  // (UTF-16 that is UTF-8's)

// ---------------------------------------------------------------------------------------------------- numbers
// x (a float32's value) to p significant digits as printf's %.*g rounds it: the exact value, half to even (JS's
// toPrecision breaks an exact tie upward: 334794.625 to 8 digits is 334794.63 there, 334794.62 in C and Python)
function gFloat(x, p) {
    const dv = new DataView(new ArrayBuffer(4));
    dv.setFloat32(0, Math.abs(x));
    const bits = dv.getUint32(0), ex = bits >>> 23, frac = bits & 0x7fffff;
    const m = BigInt(ex ? frac | 0x800000 : frac), e = ex ? ex - 150 : -149;  // |x| = m * 2^e
    let d = e >= 0 ? m << BigInt(e) : m * 5n ** BigInt(-e), p10 = e >= 0 ? 0 : e;  // |x| = d * 10^p10, exactly
    const s = d.toString();
    if (s.length > p) {
        const cut = s.length - p, unit = 10n ** BigInt(cut), keep = d / unit, rest = d % unit, half = unit / 2n;
        d = rest > half || (rest === half && keep % 2n === 1n) ? keep + 1n : keep;
        p10 += cut;
    }
    return (x < 0 ? -1 : 1) * Number(`${d}e${p10}`);
}

// the shortest decimal that reads back as the same float32 (as Python and the bridge write it: 6 digits, then up to
// 9, by %.*g)
function shortestFloat(x) {
    if (Number.isNaN(x)) return "NaN";
    if (x === Infinity) return "Infinity";
    if (x === -Infinity) return "-Infinity";
    if (x === 0) return x;  // (0 and -0)
    for (let p = 6; p <= 9; p++) {
        const r = gFloat(x, p);
        if (Math.fround(r) === x) return r;
    }
    return x;
}

function real(x) {
    if (Number.isNaN(x)) return "NaN";
    if (x === Infinity) return "Infinity";
    if (x === -Infinity) return "-Infinity";
    return x;
}

const I32 = [-(2n ** 31n), 2n ** 31n - 1n], U32 = [0n, 2n ** 32n - 1n];
const I64 = [-(2n ** 63n), 2n ** 63n - 1n], U64 = [0n, 2n ** 64n - 1n];

// a JSON number's text as the exact integer it is (1e18, 1.5e1: BigInts), or null (a fraction, or not a number);
// JSON's own form: no spaces, no leading zeros
const JSON_NUMBER = /^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$/;
function exactInt(s) {
    const m = JSON_NUMBER.exec(s);
    if (!m) return null;
    const neg = s[0] === "-", frac = m[2] ? m[2].slice(1) : "", exp = m[3] ? Number(m[3].slice(1)) : 0;
    if (Math.abs(exp) > 400) return null;  // (no 64-bit integer is that long)
    let digits = m[1] + frac, shift = exp - frac.length;
    if (shift < 0) {
        if (!/^0*$/.test(digits.slice(digits.length + shift))) return null;  // a fraction left
        digits = digits.slice(0, digits.length + shift) || "0";
        shift = 0;
    }
    const v = BigInt(digits) * 10n ** BigInt(shift);
    return neg ? -v : v;
}

// a JSON value as an integer of the type: a BigInt for the 64-bit ones, a number otherwise
function intOf(type, v, path) {
    let b;
    if (typeof v === "bigint") {
        b = v;
    } else if (typeof v === "number") {
        if (!Number.isInteger(v)) throw new CodecError(path, `not an integer: ${v}`);
        b = BigInt(v);
    } else if (typeof v === "string") {
        b = exactInt(v);
        if (b === null) throw new CodecError(path, `not an integer: ${show(v)}`);
    } else {
        throw new CodecError(path, `not an integer: ${show(v)}`);
    }
    const [lo, hi] = WIDE.has(type) ? (SIGNED.has(type) ? I64 : U64) : SIGNED.has(type) ? I32 : U32;
    if (b < lo || b > hi) throw new CodecError(path, `out of range: ${b}`);
    return WIDE.has(type) ? b : Number(b);
}

function realOf(type, v, path) {
    let x;
    if (typeof v === "number") x = v;
    else if (v === "NaN") x = NaN;
    else if (v === "Infinity") x = Infinity;
    else if (v === "-Infinity") x = -Infinity;
    else if (typeof v === "string" && JSON_NUMBER.test(v)) {
        x = Number(v);
        if (!Number.isFinite(x)) throw new CodecError(path, `out of a double's range: ${v}`);  // (1e400)
    } else throw new CodecError(path, `not a number: ${show(v)}`);
    if (type === FLOAT && Number.isFinite(x) && !Number.isFinite(Math.fround(x)))
        throw new CodecError(path, `out of a float's range: ${v}`);
    return x;
}

// ---------------------------------------------------------------------------------------------------- the wire
class Writer {
    constructor() {
        this.b = new Uint8Array(64);
        this.n = 0;
    }
    room(k) {
        if (this.n + k <= this.b.length) return;
        let cap = this.b.length * 2;
        while (cap < this.n + k) cap *= 2;
        const nb = new Uint8Array(cap);
        nb.set(this.b.subarray(0, this.n));
        this.b = nb;
    }
    varint(x) {  // a number in [0, 2^31), or a BigInt (taken modulo 2^64)
        if (typeof x === "number" && x >= 0 && x < 0x80000000) {
            this.room(5);
            while (x > 127) {
                this.b[this.n++] = (x & 127) | 128;
                x >>>= 7;
            }
            this.b[this.n++] = x;
            return;
        }
        let v = BigInt.asUintN(64, BigInt(x));
        this.room(10);
        while (v > 127n) {
            this.b[this.n++] = Number(v & 127n) | 128;
            v >>= 7n;
        }
        this.b[this.n++] = Number(v);
    }
    tag(number, wt) {
        this.varint(number * 8 + wt);
    }
    bytes(b) {
        this.varint(b.length);
        this.room(b.length);
        this.b.set(b, this.n);
        this.n += b.length;
    }
    fixed32(x, type) {
        this.room(4);
        const dv = new DataView(this.b.buffer, this.b.byteOffset + this.n, 4);
        if (type === FLOAT) dv.setFloat32(0, x, true);
        else if (type === SFIXED32) dv.setInt32(0, x, true);
        else dv.setUint32(0, x, true);
        this.n += 4;
    }
    fixed64(x, type) {
        this.room(8);
        const dv = new DataView(this.b.buffer, this.b.byteOffset + this.n, 8);
        if (type === DOUBLE) dv.setFloat64(0, x, true);
        else if (type === SFIXED64) dv.setBigInt64(0, x, true);
        else dv.setBigUint64(0, x, true);
        this.n += 8;
    }
    done() {
        return this.b.slice(0, this.n);
    }
}

class Reader {
    constructor(b, path) {
        this.b = b;
        this.i = 0;
        this.path = path;
        this.dv = new DataView(b.buffer, b.byteOffset, b.byteLength);
    }
    fail(m) {
        throw new CodecError(this.path, m);
    }
    varint() {  // a BigInt in [0, 2^64)
        let x = 0n, shift = 0n;
        for (let k = 0; k < 10; k++) {
            if (this.i >= this.b.length) this.fail("the message ends inside a varint");
            const c = this.b[this.i++];
            x |= BigInt(c & 127) << shift;
            if (!(c & 128)) return BigInt.asUintN(64, x);
            shift += 7n;
        }
        return this.fail("a varint over 10 bytes");
    }
    key() {  // a field's key: [its number, its wire type], in protobuf's bounds (32 bits in 5 bytes; numbers from 1)
        const at = this.i;
        const k = this.varint();
        if (k > 0xffffffffn || this.i - at > 5) this.fail("a field key past 32 bits or 5 bytes");
        const n = Number(k >> 3n);
        if (n === 0) this.fail("field number 0");
        return [n, Number(k & 7n)];
    }
    len() {
        const n = this.varint();
        if (n > BigInt(this.b.length - this.i)) this.fail("a length past the message's end");
        return Number(n);
    }
    take(n) {
        const s = this.b.subarray(this.i, this.i + n);
        this.i += n;
        return s;
    }
    fixed(n) {  // where an n-byte fixed value starts
        if (this.i + n > this.b.length) this.fail("the message ends inside a fixed field");
        const at = this.i;
        this.i += n;
        return at;
    }
    skip(wt, number = 0, depth = 0) {
        switch (wt) {
            case 0: return void this.varint();
            case 1: return void this.fixed(8);
            case 2: return void this.take(this.len());
            case 5: return void this.fixed(4);
            case 3: {  // a group (proto2's): its fields, to the end-group of the same number
                if (depth > MAX_DEPTH) return this.fail(`groups nested over ${MAX_DEPTH}`);
                for (;;) {
                    if (this.i >= this.b.length) return this.fail("a group with no end");
                    const [n, w] = this.key();
                    if (w === 4) return n === number ? undefined : this.fail("a group's end that is not its own");
                    this.skip(w, n, depth + 1);
                }
            }
            default: return this.fail(`wire type ${wt}`);
        }
    }
    utf8(s) {
        try {
            return utf8Dec.decode(s);
        } catch {
            return this.fail("a string that is not UTF-8");
        }
    }
}

function wireType(type) {
    switch (type) {
        case DOUBLE: case FIXED64: case SFIXED64: return 1;
        case FLOAT: case FIXED32: case SFIXED32: return 5;
        case STRING: case BYTES: case MESSAGE: return 2;
        default: return 0;
    }
}

// a checked value (what scalarIn returns) at its default
function isDefault(type, x) {
    switch (type) {
        case STRING: case BYTES: return x.length === 0;
        case BOOL: return x === false;
        case DOUBLE: case FLOAT: return x === 0 && !Object.is(x, -0);
        default: return x === 0 || x === 0n;
    }
}

function putScalar(w, type, x) {
    switch (type) {
        case DOUBLE: case FIXED64: case SFIXED64: return w.fixed64(x, type);
        case FLOAT: case FIXED32: case SFIXED32: return w.fixed32(x, type);
        case STRING: return w.bytes(utf8Enc.encode(x));
        case BYTES: return w.bytes(x);
        case BOOL: return w.varint(x ? 1 : 0);
        case SINT32: return w.varint(((x << 1) ^ (x >> 31)) >>> 0);
        case SINT64: return w.varint((BigInt.asUintN(64, x) << 1n) ^ BigInt.asUintN(64, x >> 63n));
        case INT32: case ENUM: return w.varint(x < 0 ? BigInt(x) : x);  // (negative: sign-extended, 10 bytes)
        default: return w.varint(x);  // uint32, int64, uint64
    }
}

function concat(a, b) {
    const c = new Uint8Array(a.length + b.length);
    c.set(a, 0);
    c.set(b, a.length);
    return c;
}

function mapKeyOrder(type) {
    if (type === STRING) return (a, b) => (a < b ? -1 : a > b ? 1 : 0);
    if (type === BOOL) return (a, b) => (a === b ? 0 : a === "false" ? -1 : 1);
    return (a, b) => {
        const x = BigInt(a), y = BigInt(b);
        return x < y ? -1 : x > y ? 1 : 0;
    };
}

// ---------------------------------------------------------------------------------------------------- the codec
/** A codec over a schema: schema.js's tables (the default export), or a test's.
 * @param {{messages: Object, enums: Object}} sch
 * @returns {{encode: function(string, Object): Uint8Array, decode: function(string, Uint8Array): Object,
 *     normalize: function(string, Object): Object, has: function(string): boolean}} */
export function createCodec(sch) {
    const {messages, enums} = sch;
    const types = new Map(), enumTabs = new Map();

    // a message type's fields, indexed (built once)
    function typeOf(full) {
        let t = types.get(full);
        if (t) return t;
        const m = Object.hasOwn(messages, full) ? messages[full] : null;
        if (!m) throw new CodecError("", `no message type ${full}`);
        t = {full, fields: [], byNumber: new Map(), byKey: new Map()};
        types.set(full, t);
        for (const [number, name, json, type, repeated, packed, typeName, oneof] of m[0]) {
            const f = {number, name, json, type, repeated: !!repeated, packed: !!packed, typeName, oneof};
            t.fields.push(f);
            t.byNumber.set(number, f);
            t.byKey.set(json, f);
            if (!t.byKey.has(name)) t.byKey.set(name, f);
        }
        t.fields.sort((a, b) => a.number - b.number);
        for (const f of t.fields) {
            if (f.type === MESSAGE && Object.hasOwn(messages, f.typeName) && messages[f.typeName][2]) {
                const e = typeOf(f.typeName);
                f.map = true;
                f.key = e.byNumber.get(1);
                f.value = e.byNumber.get(2);
            }
        }
        return t;
    }

    function enumOf(full) {
        let e = enumTabs.get(full);
        if (e) return e;
        const vals = Object.hasOwn(enums, full) ? enums[full] : null;
        if (!vals) throw new CodecError("", `no enum type ${full}`);
        e = {byName: new Map(), byNumber: new Map()};
        for (const [name, number] of vals) {
            e.byName.set(name, number);
            if (!e.byNumber.has(number)) e.byNumber.set(number, name);  // the first name of a number
        }
        enumTabs.set(full, e);
        return e;
    }

    function typeOfUrl(url) {
        const name = url.slice(url.lastIndexOf("/") + 1);
        return Object.hasOwn(messages, name) ? name : null;
    }

    // ------------------------------------------------------------------------------------------------ encode
    // a scalar's value from JSON, checked: numbers, BigInts (64-bit), booleans, strings, Uint8Arrays
    function scalarIn(f, type, v, path) {
        switch (type) {
            case DOUBLE: case FLOAT: return realOf(type, v, path);
            case BOOL:
                if (typeof v === "boolean") return v;
                throw new CodecError(path, `not a boolean: ${show(v)}`);
            case STRING:
                if (typeof v === "string" && wellFormed(v)) return v;
                throw new CodecError(path, typeof v === "string" ? "a string with a lone surrogate (not UTF-8)"
                    : `not a string: ${show(v)}`);
            case BYTES:
                if (v instanceof Uint8Array) return v;
                if (v instanceof ArrayBuffer) return new Uint8Array(v);
                if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
                if (typeof v === "string") return fromBase64(v, path);
                throw new CodecError(path, `not bytes: ${show(v)}`);
            case ENUM:
                if (typeof v === "number") return intOf(INT32, v, path);
                if (typeof v === "string" && enumOf(f.typeName).byName.has(v)) return enumOf(f.typeName).byName.get(v);
                throw new CodecError(path, `not a ${f.typeName}: ${show(v)}`);
            default: return intOf(type, v, path);
        }
    }

    function mapKeyIn(kf, k, path) {
        switch (kf.type) {
            case STRING:
                if (!wellFormed(k)) throw new CodecError(path, "a key with a lone surrogate (not UTF-8)");
                return k;
            case BOOL:
                if (k === "true") return true;
                if (k === "false") return false;
                throw new CodecError(path, `not a boolean key: ${show(k)}`);
            default: return intOf(kf.type, k, path);
        }
    }

    function encodeInto(w, t, obj, path, depth) {
        if (depth > MAX_DEPTH) throw new CodecError(path, `nesting over ${MAX_DEPTH}`);
        if (obj === null || typeof obj !== "object" || Array.isArray(obj) || ArrayBuffer.isView(obj))
            throw new CodecError(path, `not an object: ${show(obj)}`);
        if (t.full === ANY) return encodeAny(w, obj, path, depth);
        const set = [], oneofSeen = new Map(), given = new Set();
        for (const key of Object.keys(obj)) {
            const v = obj[key];
            const f = t.byKey.get(key);
            if (!f) throw new CodecError(path, `no field ${show(key)} in ${t.full}`);
            if (given.has(f)) throw new CodecError(path, `${f.json} given twice (by both its names)`);
            given.add(f);
            if (v === null || v === undefined) continue;  // (null: the default)
            if (f.oneof >= 0) {
                const prev = oneofSeen.get(f.oneof);
                if (prev && prev !== f) throw new CodecError(path, `${prev.json} and ${f.json} are one oneof's`);
                oneofSeen.set(f.oneof, f);
            }
            set.push([f, v]);
        }
        set.sort((a, b) => a[0].number - b[0].number);
        for (const [f, v] of set) {
            const fp = path ? `${path}.${f.json}` : f.json;
            if (f.map) {
                if (typeof v !== "object" || Array.isArray(v)) throw new CodecError(fp, "not an object (a map)");
                const ents = Object.keys(v).map((k) => [mapKeyIn(f.key, k, `${fp}[${show(k)}]`), v[k], k]);
                ents.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
                for (const [k, x, raw] of ents) {
                    const ep = `${fp}[${show(raw)}]`;
                    const e = new Writer();
                    if (!isDefault(f.key.type, k)) e.tag(1, wireType(f.key.type)), putScalar(e, f.key.type, k);
                    if (x === null || x === undefined) throw new CodecError(ep, "a null map value");
                    if (f.value.type === MESSAGE) {
                        const sub = new Writer();
                        encodeInto(sub, typeOf(f.value.typeName), x, ep, depth + 1);
                        e.tag(2, 2), e.bytes(sub.done());
                    } else {
                        const y = scalarIn(f.value, f.value.type, x, ep);
                        if (!isDefault(f.value.type, y)) e.tag(2, wireType(f.value.type)), putScalar(e, f.value.type, y);
                    }
                    w.tag(f.number, 2);
                    w.bytes(e.done());
                }
            } else if (f.repeated) {
                if (!Array.isArray(v)) throw new CodecError(fp, "not a list");
                if (f.packed && v.length) {
                    const p = new Writer();
                    v.forEach((x, i) => putScalar(p, f.type, scalarIn(f, f.type, x, `${fp}[${i}]`)));
                    w.tag(f.number, 2);
                    w.bytes(p.done());
                } else {
                    v.forEach((x, i) => putOne(w, f, x, `${fp}[${i}]`, depth, true));
                }
            } else {
                putOne(w, f, v, fp, depth, f.oneof >= 0);
            }
        }
    }

    // one value; at its default only when always (a list's element, a oneof's member)
    function putOne(w, f, v, path, depth, always) {
        if (f.type === MESSAGE) {
            const sub = new Writer();
            encodeInto(sub, typeOf(f.typeName), v, path, depth + 1);
            w.tag(f.number, 2);
            w.bytes(sub.done());
            return;
        }
        const x = scalarIn(f, f.type, v, path);
        if (!always && isDefault(f.type, x)) return;
        w.tag(f.number, wireType(f.type));
        putScalar(w, f.type, x);
    }

    function encodeAny(w, obj, path, depth) {
        const keys = Object.keys(obj);
        if (!keys.length) return;
        const url = obj["@type"];
        if (typeof url !== "string" || !url) throw new CodecError(path, "an Any with no @type");
        const inner = typeOfUrl(url);
        if (!inner) throw new CodecError(path, `an Any of an unknown type ${show(url)}`);
        const sub = new Writer();
        if (inner === ANY) {
            for (const k of keys)
                if (k !== "@type" && k !== "value") throw new CodecError(path, `no field ${show(k)} in ${ANY}`);
            if (obj.value === undefined || obj.value === null) throw new CodecError(path, "an Any of an Any with no value");
            encodeInto(sub, typeOf(ANY), obj.value, `${path}.value`, depth + 1);
        } else {
            const rest = {};
            for (const k of keys) if (k !== "@type") rest[k] = obj[k];
            encodeInto(sub, typeOf(inner), rest, path, depth + 1);
        }
        w.tag(1, 2);
        w.bytes(utf8Enc.encode(url));
        const val = sub.done();
        if (val.length) w.tag(2, 2), w.bytes(val);
    }

    // ------------------------------------------------------------------------------------------------ decode
    // a scalar off the wire, as its JSON value
    function scalarOut(f, type, r) {
        switch (type) {
            case DOUBLE: return real(r.dv.getFloat64(r.fixed(8), true));
            case FLOAT: return shortestFloat(r.dv.getFloat32(r.fixed(4), true));
            case FIXED32: return r.dv.getUint32(r.fixed(4), true);
            case SFIXED32: return r.dv.getInt32(r.fixed(4), true);
            case FIXED64: return r.dv.getBigUint64(r.fixed(8), true).toString();
            case SFIXED64: return r.dv.getBigInt64(r.fixed(8), true).toString();
            case STRING: return r.utf8(r.take(r.len()));
            case BYTES: return toBase64(r.take(r.len()));
            case BOOL: return r.varint() !== 0n;
            case INT32: return Number(BigInt.asIntN(32, r.varint()));
            case UINT32: return Number(BigInt.asUintN(32, r.varint()));
            case SINT32: {
                const v = Number(BigInt.asUintN(32, r.varint()));
                return (v >>> 1) ^ -(v & 1);
            }
            case INT64: return BigInt.asIntN(64, r.varint()).toString();
            case UINT64: return r.varint().toString();
            case SINT64: {
                const v = r.varint();
                return ((v >> 1n) ^ -(v & 1n)).toString();
            }
            case ENUM: {
                const n = Number(BigInt.asIntN(32, r.varint()));
                const name = enumOf(f.typeName).byNumber.get(n);
                return name === undefined ? n : name;
            }
            default: return r.fail(`a field of type ${type}`);
        }
    }

    // a JSON value at its default: left out of the object (an enum at the number 0, whatever its name)
    function jsonDefault(f, v) {
        switch (f.type) {
            case STRING: case BYTES: return v === "";
            case BOOL: return v === false;
            case DOUBLE: case FLOAT: return v === 0 && !Object.is(v, -0);
            case ENUM: return v === 0 || enumOf(f.typeName).byName.get(v) === 0;
            default: return WIDE.has(f.type) ? v === "0" : v === 0;
        }
    }

    function defaultJson(f) {
        switch (f.type) {
            case STRING: case BYTES: return "";
            case BOOL: return false;
            case ENUM: {
                const name = enumOf(f.typeName).byNumber.get(0);
                return name === undefined ? 0 : name;
            }
            default: return WIDE.has(f.type) ? "0" : 0;
        }
    }

    function decodeFrom(t, b, path, depth) {
        if (depth > MAX_DEPTH) throw new CodecError(path, `nesting over ${MAX_DEPTH}`);
        if (t.full === ANY) return decodeAny(b, path, depth);
        const r = new Reader(b, path);
        const vals = new Map();  // field number -> its value: a list (repeated), a Map (a map), {bytes} (a message)
        const oneofLast = new Map();
        const list = (n) => {
            let l = vals.get(n);
            if (!l) vals.set(n, (l = []));
            return l;
        };
        const member = (f) => {  // the last member of a oneof wins
            const prev = oneofLast.get(f.oneof);
            if (prev !== undefined && prev !== f.number) vals.delete(prev);
            oneofLast.set(f.oneof, f.number);
        };
        while (r.i < b.length) {
            const [number, wt] = r.key();
            const f = t.byNumber.get(number);
            if (!f) {
                r.skip(wt, number);
                continue;
            }
            const fp = path ? `${path}.${f.json}` : f.json;
            const packable = f.repeated && wt === 2 && f.type !== MESSAGE && f.type !== STRING && f.type !== BYTES;
            if (wireType(f.type) !== wt && !packable) {  // a known field on a wire type it cannot take: unknown
                r.skip(wt, number);
            } else if (f.map) {
                const e = new Reader(r.take(r.len()), fp);
                let k = defaultJson(f.key), v = null, vb = null;
                while (e.i < e.b.length) {
                    const [en, ew] = e.key();
                    const ef = en === 1 ? f.key : en === 2 ? f.value : null;
                    if (!ef || wireType(ef.type) !== ew) {
                        e.skip(ew, en);
                    } else if (en === 2 && ef.type === MESSAGE) {
                        const s = e.take(e.len());
                        vb = vb ? concat(vb, s) : s;
                    } else if (en === 1) {
                        k = scalarOut(ef, ef.type, e);
                    } else {
                        v = scalarOut(ef, ef.type, e);
                    }
                }
                if (f.value.type === MESSAGE) v = decodeFrom(typeOf(f.value.typeName), vb || new Uint8Array(0), fp, depth + 1);
                else if (v === null) v = defaultJson(f.value);
                let m = vals.get(number);
                if (!m) vals.set(number, (m = new Map()));
                m.set(String(k), v);
            } else if (packable) {
                const p = new Reader(r.take(r.len()), fp);  // packed
                const l = list(number);
                while (p.i < p.b.length) l.push(scalarOut(f, f.type, p));
            } else if (f.type === MESSAGE) {
                const sub = r.take(r.len());
                if (f.repeated) {
                    list(number).push(decodeFrom(typeOf(f.typeName), sub, fp, depth + 1));
                } else {
                    const prev = vals.get(number);  // a message seen twice merges: its bytes concatenated
                    vals.set(number, {bytes: prev ? concat(prev.bytes, sub) : sub});
                    if (f.oneof >= 0) member(f);
                }
            } else if (f.repeated) {
                list(number).push(scalarOut(f, f.type, r));
            } else {
                vals.set(number, scalarOut(f, f.type, r));
                if (f.oneof >= 0) member(f);
            }
        }
        const out = {};
        for (const f of t.fields) {
            if (!vals.has(f.number)) continue;
            const v = vals.get(f.number);
            if (f.map) {  // (own properties: a key "__proto__" too)
                out[f.json] = Object.fromEntries([...v.keys()].sort(mapKeyOrder(f.key.type)).map((k) => [k, v.get(k)]));
            } else if (f.repeated) {
                if (v.length) out[f.json] = v;
            } else if (f.type === MESSAGE) {
                out[f.json] = decodeFrom(typeOf(f.typeName), v.bytes, path ? `${path}.${f.json}` : f.json, depth + 1);
            } else if (f.oneof >= 0 || !jsonDefault(f, v)) {
                out[f.json] = v;
            }
        }
        return out;
    }

    function decodeAny(b, path, depth) {
        const r = new Reader(b, path);
        let url = "", val = new Uint8Array(0);
        while (r.i < b.length) {
            const [n, wt] = r.key();
            if ((n === 1 || n === 2) && wt === 2) {
                const s = r.take(r.len());
                if (n === 1) url = r.utf8(s);
                else val = s;  // (both scalars: the last wins)
            } else {
                r.skip(wt, n);
            }
        }
        if (!url && !val.length) return {};
        const inner = typeOfUrl(url);
        if (!inner) return {"@type": url, "@bytes": toBase64(val)};
        if (inner === ANY) return {"@type": url, value: decodeFrom(typeOf(ANY), val, `${path}.value`, depth + 1)};
        return {"@type": url, ...decodeFrom(typeOf(inner), val, path, depth + 1)};
    }

    /** A message from its proto3 JSON object (or a plain object with Uint8Arrays and BigInts), as binary. */
    function encode(type, obj) {
        const w = new Writer();
        encodeInto(w, typeOf(type), obj || {}, "", 1);
        return w.done();
    }

    /** A message's binary as its proto3 JSON object. */
    function decode(type, bytes) {
        return decodeFrom(typeOf(type), bytes, "", 1);
    }

    /** An object as proto3 JSON, checked against its type: what the bridge reads, and what decode() gives back
     * (Uint8Arrays as base64, BigInts as strings, defaults left out). */
    function normalize(type, obj) {
        return decode(type, encode(type, obj));
    }

    return {encode, decode, normalize, has: (full) => Object.hasOwn(messages, full)};
}

const codec = createCodec(schema);

/** @type {function(string, Object): Uint8Array} the message type's full name, its object: its binary */
export const encode = codec.encode;
/** @type {function(string, Uint8Array): Object} the message type's full name, its binary: its object */
export const decode = codec.decode;
/** @type {function(string, Object): Object} an object as the bridge would write it back */
export const normalize = codec.normalize;

// The session helper (docs/sdk.md, "Sessions"): PipelineService.Session as an object. Open, then Ready; audio in;
// live controls and commands, each awaited to its answer; RunEvents out; RunEnd last.
import {bytesOf, encode} from "./codec.js";
import {PipelineError, Queue, status} from "./errors.js";

const REQ = "lerna.pipeline.v1.SessionRequest";
const MAX_TIMER_MS = 2 ** 31 - 1;  // (setTimeout's own bound: a timeout past it, or Infinity, is none)
const KEEP = 4096;  // (S19) the Inputs' send times kept, and each measure's last values for the summary
const MEASURES = ["serverMs", "networkMs", "roundTripMs", "inferenceMs", "engineMs"];
const clock = () => (globalThis.performance ? globalThis.performance.now() : Date.now());

// (S19) a sorted list's q-quantile (nearest rank)
function quantile(sorted, q) {
    return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil(q * sorted.length) - 1))];
}

// (S19) a measure's last value, p50 and p95 (null for none)
function stats(a) {
    if (!a.length) return null;
    const s = [...a].sort((x, y) => x - y);
    return {last: a[a.length - 1], p50: quantile(s, 0.5), p95: quantile(s, 0.95)};
}

/** (S23) Each engine's compute in metrics (Metric messages, or RunMetrics with sum): {asr: ms, llm: ms}, by the
 * name before ".inference_ms" (asr.inference_ms, llm.inference_ms). @param {Object[]} metrics
 * @param {string} [field] the value's field: "value" (a Metric), "sum" (a RunMetric) */
export function inferenceByEngine(metrics, field = "value") {
    const out = {};
    for (const m of metrics || []) {
        const n = m.name || "";
        if (!n.endsWith(".inference_ms")) continue;
        const k = n.slice(0, -".inference_ms".length);
        out[k] = (out[k] || 0) + (m[field] || 0);
    }
    return out;
}

/** (S23) A translation's parts (docs/sdk.md, "Translation") from a Transcript (an event's data): null for a source
 * transcript (no target); else {target, sourceSegment, segment, text, final, locked, tail}: locked is the text's
 * first `stable` code points, what later partials keep unless a word the ASR had settled changes (with display
 * rollout; append's never changes); tail the rest, which may change. @param {Object} t a lerna.pipeline.v1.Transcript
 * (proto3 JSON) */
export function translationOf(t) {
    if (!t || !t.target) return null;
    const cps = Array.from(t.text || "");  // (code points, as the server counts them; a JS string's units are UTF-16)
    const k = Math.min(cps.length, Math.max(0, Number(t.stable || 0)));
    return {target: t.target, sourceSegment: t.sourceSegment || "", segment: t.segment || "", text: t.text || "",
        final: Boolean(t.final), locked: cps.slice(0, k).join(""), tail: cps.slice(k).join("")};
}

/** (S19) An event's timing from its response's lerna.v1.Timing (docs/sdk.md, "Timing"): serverMs (its time on the
 * server: the arrival of the Input that completed it to its hand-off), roundTripMs (the send of that Input, sentAt
 * its time on this clock, to now), networkMs (the round trip less the server's time), inferenceMs (the engines'
 * compute: every *.inference_ms), (S23) inference (each engine's: {asr: ms, llm: ms}), engineMs (the engine servers'
 * time: engine_ms), inputSeq, metrics (as they came). Each is null when unknown (no input completed it, a watcher's
 * has no round trip); inference has the engines that measured it.
 * @param {Object} t @param {number} [sentAt] */
export function timingOf(t, sentAt) {
    const inputSeq = Number(t.inputSeq || 0);
    const sum = (want) => {
        let v = null;
        for (const m of t.metrics || []) if (want(m.name || "")) v = (v || 0) + (m.value || 0);
        return v;
    };
    const serverMs = t.latencyMs > 0 ? t.latencyMs : null;
    const roundTripMs = inputSeq > 0 && sentAt !== undefined ? clock() - sentAt : null;
    return {
        serverMs, roundTripMs,
        networkMs: roundTripMs !== null && serverMs !== null ? Math.max(0, roundTripMs - serverMs) : null,
        inferenceMs: sum((n) => n.endsWith(".inference_ms")),
        inference: inferenceByEngine(t.metrics),
        engineMs: sum((n) => n === "engine_ms"),
        inputSeq,
        metrics: t.metrics || []};
}

// a timer for ms, past 0 (none for null, NaN, Infinity or past setTimeout's bound): its id, or null
function timer(fn, ms) {
    return ms !== null && ms <= MAX_TIMER_MS ? setTimeout(fn, ms) : null;
}
let lastId = 0;

/** Settings from a plain object: {"lid.mode": "fixed", "output.partials": true, "beam": 4, "langs": ["uk", "en"]}
 * @param {Object<string, boolean|number|bigint|string|string[]>} obj
 * @returns {Array<{name: string, value: Object}>} lerna.v1.Setting objects */
export function settings(obj) {
    return Object.entries(obj || {}).map(([name, v]) => {
        let value;
        if (typeof v === "boolean") value = {boolValue: v};
        else if (typeof v === "bigint") value = {intValue: v.toString()};
        else if (typeof v === "number") value = Number.isInteger(v) ? {intValue: String(v)} : {doubleValue: v};
        else if (typeof v === "string") value = {stringValue: v};
        else if (Array.isArray(v)) value = {listValue: {values: v.map(String)}};
        else throw new TypeError(`setting ${name}: a boolean, number, string or list of strings`);
        return {name, value};
    });
}

export class Session {
    /**
     * @param {import("./client.js").Client} client
     * @param {Object} open an Open message: {dsl | templateId | graph, params, overrides, subscription, requestId,
     *     format}
     * @param {import("./client.js").CallOptions} [opts]
     */
    constructor(client, open, opts) {
        this.call = client.pipeline.session(opts);
        this.events = new Queue();  // RunEvents, in seq order; ends with RunEnd (or throws the call's error)
        /** @type {Object|null} a fatal lerna.v1.Error, once one came */
        this.error = null;
        /** @type {Array<Object>} the session's non-fatal Errors that no waiting request takes: those that name none
         * (bad_input, after_finish) and a FINISH's refusal: kept here, in order */
        this.warnings = [];
        this.waits = [];
        this.closed = false;  // finish() or cancel() called
        // (S19) the Inputs sent (send()), each one's send time by its number; the measures of the results so far
        this.inputs = 0;
        this.sentAt = new Map();
        this.results = 0;
        this.values = Object.fromEntries(MEASURES.map((k) => [k, []]));
        this.engines = {};  // (S23) each engine's inference values
        let ready, end;
        /** @type {Promise<Object>} Ready: the run id, the graph as it runs, each node's state */
        this.ready = new Promise((resolve, reject) => (ready = {resolve, reject}));
        /** @type {Promise<Object>} RunEnd (a failed or cancelled run too: its state and reason); a refused or broken
         * call (no RunEnd) rejects */
        this.end = new Promise((resolve, reject) => (end = {resolve, reject}));
        this.ready.catch(() => {});
        this.end.catch(() => {});
        try {
            encode(REQ, {open});
        } catch (e) {  // (an Open the codec refuses: the call cancelled, no run)
            this.call.cancel();
            ready.reject(e);
            end.reject(e);
            this.events.end(e);
            return;
        }
        this.call.send({open}).catch(() => {});  // (a send that fails ends the call: read() has its status)
        this.read(ready, end);
    }

    /** @type {boolean} the session is over */
    get ended() {
        return this.call.ended;
    }

    async read(ready, end) {
        let runEnd = null, gotReady = false;
        try {
            for await (const m of this.call) {
                if (m.ready) {
                    gotReady = true;
                    ready.resolve(m.ready);
                } else if (m.event) {
                    this.events.push(m.timing ? this.timed(m.event, m.timing) : m.event);
                } else if (m.controlApplied) {
                    this.answer((m.controlApplied.applied || {}).id, m.controlApplied);
                } else if (m.commandDone) {
                    this.answer((m.commandDone.done || {}).id, m.commandDone);
                } else if (m.error) {
                    if (m.error.fatal) this.error = m.error;
                    else this.refuse(m.error);
                } else if (m.end) {
                    runEnd = m.end;
                }
            }
            this.over(ready, end, runEnd, new PipelineError(status(13, "the session ended with no RunEnd")), gotReady);
        } catch (e) {  // (a refused Open; a cancel: after a CancelRun, RunEnd came first, then CANCELLED)
            this.over(ready, end, runEnd, e, gotReady);
        }
    }

    over(ready, end, runEnd, err, gotReady) {
        if (!gotReady) ready.reject(err);
        const why = runEnd ? new PipelineError(status(9, "the session ended first")) : err;
        for (const w of this.waits.splice(0)) w.reject(why);
        if (runEnd) {
            this.events.end();
            end.resolve(runEnd);
        } else {
            this.events.end(err);
            end.reject(err);
        }
    }

    // (S19) An event's timing (docs/sdk.md, "Timing"), from its SessionResponse.timing: the server's time, the round
    // trip from the send of the Input that completed it, the network's share (the round trip less the server's), the
    // engines' compute (every *.inference_ms) and the engine servers' time (engine_ms)
    timed(ev, t) {
        ev.timing = timingOf(t, this.sentAt.get(Number(t.inputSeq || 0)));
        this.results++;
        for (const k of MEASURES) {
            if (ev.timing[k] === null) continue;
            const a = this.values[k];
            a.push(ev.timing[k]);
            if (a.length > KEEP) a.shift();
        }
        for (const [k, v] of Object.entries(ev.timing.inference)) {
            const a = this.engines[k] || (this.engines[k] = []);
            a.push(v);
            if (a.length > KEEP) a.shift();
        }
        return ev;
    }

    /** (S19) The results' timing so far (docs/sdk.md, "Timing"): results (the events with a timing), and for each of
     * serverMs, networkMs, roundTripMs, inferenceMs and engineMs its last value, p50 and p95 over the last 4096 (null
     * while none has one); (S23) inference: each engine's, over the results it measured ({asr: {...}, llm: {...}}).
     * @type {{results: number, serverMs: ?{last: number, p50: number, p95: number}, networkMs: ?Object,
     *     roundTripMs: ?Object, inferenceMs: ?Object, engineMs: ?Object, inference: Object<string, Object>}} */
    get metrics() {
        const out = {results: this.results};
        for (const k of MEASURES) out[k] = stats(this.values[k]);
        out.inference = Object.fromEntries(Object.entries(this.engines).map(([k, a]) => [k, stats(a)]));
        return out;
    }

    answer(id, msg) {
        const i = this.waits.findIndex((w) => w.id === id);
        if (i >= 0) this.waits.splice(i, 1)[0].resolve(msg);  // (a command to "" answers once per node: the first)
    }

    /** @type {boolean} the input has ended (finish(), cancel()) or the session is over */
    get inputEnded() {
        return this.closed || this.ended;
    }

    live() {  // (a request may go: FAILED_PRECONDITION at once after finish() or the end, whatever its timeout)
        if (this.ended) throw new PipelineError(status(9, "the session is over"));
        if (this.closed) throw new PipelineError(status(9, "a message after the input ended"));
    }

    refuse(error) {
        const i = error.controlId ? this.waits.findIndex((w) => w.id === error.controlId) : -1;
        if (i < 0) return void this.warnings.push(error);
        const st = status(error.code || 2, error.message || "", {"lerna-error-reason": error.reason || "",
            "lerna-error-setting": error.setting || ""});
        this.waits.splice(i, 1)[0].reject(new PipelineError(st));
    }

    wait(id, timeoutMs) {
        const w = {id};
        const now = timeoutMs !== null && timeoutMs <= 0;  // (0 or a negative: over at once, as Python's result(0))
        w.promise = new Promise((resolve, reject) => {
            const late = () => reject(new PipelineError(status(4, `no answer to ${id} in ${timeoutMs} ms`)));
            const t = now ? null : timer(() => (this.drop(w), late()), timeoutMs);
            w.timer = t;
            w.resolve = (x) => (clearTimeout(t), resolve(x));
            w.reject = (e) => (clearTimeout(t), reject(e));
            if (now) late();
        });
        w.promise.catch(() => {});  // (it may settle while its send waits: the caller takes it after)
        if (!now) this.waits.push(w);
        return w;
    }

    drop(w) {  // (a wait its request never left for: gone, never settled)
        clearTimeout(w.timer);
        const i = this.waits.indexOf(w);
        if (i >= 0) this.waits.splice(i, 1);
    }

    // a request that waits for its answer, within timeoutMs from now: the wait for room in a call held back by flow
    // control counts. The wait is made before the send (the answer may come first) and dropped when the send fails
    // (its error is the answer). A request the codec refuses throws its CodecError before (the session goes on).
    async ask(id, req, timeoutMs) {
        this.live();
        encode(REQ, req);
        const w = this.wait(id, timeoutMs);
        this.call.send(req).catch((e) => {
            this.drop(w);
            w.reject(e);
        });
        return w.promise;
    }

    /** Audio for the run's source=client input, in the Open's format (PCM s16le, 16 kHz, mono by default): a
     * Uint8Array, another typed array or DataView (by its bytes), or an ArrayBuffer. It rejects after finish() and
     * once the session is over (FAILED_PRECONDITION).
     * @param {Uint8Array|ArrayBufferView|ArrayBuffer} pcm */
    async send(pcm) {
        if (this.ended) throw new PipelineError(status(9, "the session is over"));
        const b = bytesOf(pcm);  // (a TypeError before it counts: it was never sent)
        const n = ++this.inputs;  // (S19) its number, as the server counts the session's Inputs, and its send time
        this.sentAt.set(n, clock());
        if (this.sentAt.size > KEEP) this.sentAt.delete(n - KEEP);
        return this.call.sendBulk(b);
    }

    /** (S27) Text for the run's source=client text node (or node's): one segment, spoken as it comes by a tts node
     * after it (docs/sdk.md, "Speech"). At most 64 KiB of UTF-8 (past it the server ends the session: INVALID_ARGUMENT
     * too_long); it counts as an Input, so a result it completed has its round trip. A text the codec refuses (a lone
     * surrogate) throws CodecError, uncounted, the session going on; it rejects after finish() and once the session is
     * over. @param {string} text @param {{node?: string}} [opts] */
    async sendText(text, opts = {}) {
        if (this.ended) throw new PipelineError(status(9, "the session is over"));
        if (typeof text !== "string") throw new TypeError("sendText: a string");
        const req = {input: {node: opts.node || "", text}};
        encode(REQ, req);  // (before it counts: one the codec refuses was never sent)
        const n = ++this.inputs;  // (its number and send time, as send()'s)
        this.sentAt.set(n, clock());
        if (this.sentAt.size > KEEP) this.sentAt.delete(n - KEEP);
        return this.call.send(req);
    }

    /** A node's live settings: NodeControlApplied, or a PipelineError (the Error's reason; DEADLINE_EXCEEDED with
     * no answer in timeoutMs, 10 s, null for none; FAILED_PRECONDITION after finish() and once the session is
     * over). A setting settings() cannot take throws TypeError, a request the codec refuses CodecError: the session
     * goes on.
     * @param {string} node @param {Object} set as settings() takes them @param {string[]} [reset] */
    async control(node, set, reset = [], timeoutMs = 10000) {
        const id = `c${++lastId}`;
        return this.ask(id, {control: {node, control: {id, set: settings(set), reset}}}, timeoutMs);
    }

    /** FLUSH, RESET or PING, to a node or ("") the run: NodeCommandDone (from "": the first node's), or a
     * PipelineError (DEADLINE_EXCEEDED with no answer in timeoutMs: 10 s, null for none). FINISH has no answer of its
     * own: from "", RunEnd once the run drained; to an input, null once sent (a refusal then comes as a warning naming
     * it); no timeout unless timeoutMs is given. The wait for room in a held-back call counts. A kind not of these:
     * CodecError (the session goes on).
     * @param {string} node @param {"FINISH"|"FLUSH"|"RESET"|"PING"} kind @param {number} [timeoutMs] */
    async command(node, kind, timeoutMs) {
        const id = `k${++lastId}`;
        const req = {command: {node, command: {kind: `COMMAND_KIND_${kind}`, id}}};
        if (kind !== "FINISH") return this.ask(id, req, timeoutMs === undefined ? 10000 : timeoutMs);
        this.live();
        encode(REQ, req);
        const sent = this.call.send(req);
        const over = node ? sent.then(() => null) : sent.then(() => this.end);
        if (timeoutMs == null) return over;
        if (timeoutMs <= 0) {  // (0 or a negative: at once, as Python's: to an input, sent; from "", no end yet)
            over.catch(() => {});
            if (node) return null;
            throw new PipelineError(status(4, `the run did not end in ${timeoutMs} ms`));
        }
        let t;
        const late = new Promise((_, reject) => (t = timer(() => reject(new PipelineError(status(4, node
            ? `FINISH to ${node} not sent in ${timeoutMs} ms` : `the run did not end in ${timeoutMs} ms`))), timeoutMs)));
        return Promise.race([over, late]).finally(() => clearTimeout(t));
    }

    /** Replaces the session's subscription from here on. @param {Object} subscription */
    async subscribe(subscription) {
        this.live();
        encode(REQ, {subscription});
        return this.call.send({subscription});
    }

    /** The end of the input: the run drains; end resolves with RunEnd. */
    finish() {
        this.closed = true;
        this.call.halfClose();
        return this.end;
    }

    cancel() {
        this.closed = true;
        this.call.cancel();
    }
}

/**
 * Sends PCM in chunks: at its own pace ("realtime", the default) or as fast as the server takes it ("fast"); it stops
 * once the session is over.
 * @param {Session} session
 * @param {Uint8Array|ArrayBufferView|ArrayBuffer} pcm
 * @param {{pace?: "realtime"|"fast", chunkMs?: number, sampleRate?: number, channels?: number}} [opts] the PCM's
 *     format (s16le), 16 kHz mono by default
 */
export async function streamPcm(session, pcm, opts = {}) {
    const {pace = "realtime", chunkMs = 100, sampleRate = 16000, channels = 1} = opts;
    const b = bytesOf(pcm);  // (a TypeError for anything not bytes, as send()'s)
    const bytesPerMs = (sampleRate * channels * 2) / 1000;
    const step = Math.max(2 * channels, Math.round(chunkMs * bytesPerMs / (2 * channels)) * 2 * channels);
    const t0 = Date.now();
    for (let at = 0, i = 0; at < b.length && !session.inputEnded; at += step, i++) {
        if (pace === "realtime") {
            const due = t0 + i * chunkMs - Date.now();
            if (due > 0) await new Promise((r) => setTimeout(r, due));
            if (session.inputEnded) break;
        }
        try {
            await session.send(b.subarray(at, Math.min(b.length, at + step)));
        } catch (e) {
            if (session.inputEnded) break;  // (it ended between the check and the send)
            throw e;
        }
    }
}

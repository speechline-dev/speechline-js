// Jobs (docs/sdk.md, "Jobs"): upload media, create a job, watch it to its end, download its artifacts.
import {bytesOf} from "./codec.js";
import {PipelineError, Queue, status} from "./errors.js";
import {inferenceByEngine, timingOf} from "./session.js";
import {sha256Hex} from "./sha256.js";

const CHUNK = 256 * 1024;
const MAX_TIMER_MS = 2 ** 31 - 1;  // (setTimeout's own bound: a deadline past it, or Infinity, is none)

/**
 * Uploads a file (MediaService.UploadMedia, in chunks): its Media, once probed. A refusal is thrown; bytes (a typed
 * array or a DataView by its bytes, an ArrayBuffer) or (S17) a Blob, a page's File, read a chunk at a time, else
 * TypeError before any call. opts.onProgress(sent, total, ms): after each chunk went to the transport (it may still be
 * queued there), ms the time since the upload began; (S20) then once more when the server has taken and probed it
 * all: that last call's ms is the upload's time. opts.signal (an AbortSignal): its abort cancels the upload
 * (CANCELLED thrown; the server keeps nothing).
 * @param {import("./client.js").Client} client
 * @param {Uint8Array|ArrayBufferView|ArrayBuffer|Blob} data
 * @param {{filename?: string, contentType?: string, deadlineMs?: number,
 *     onProgress?: function(number, number, number): void, signal?: AbortSignal}} [opts]
 * @returns {Promise<Object>} the Media
 */
export async function upload(client, data, opts = {}) {
    const blob = typeof Blob !== "undefined" && data instanceof Blob ? data : null;
    const b = blob ? null : bytesOf(data);
    const total = blob ? blob.size : b.length;
    const aborted = () => opts.signal && opts.signal.aborted;
    if (aborted()) throw new PipelineError(status(1, "the upload was cancelled"));  // (no call opened)
    const t0 = globalThis.performance ? globalThis.performance.now() : Date.now();
    const elapsed = () => (globalThis.performance ? globalThis.performance.now() : Date.now()) - t0;
    const c = client.media.uploadMedia(opts.deadlineMs ? {deadlineMs: opts.deadlineMs} : {});
    const stop = () => c.cancel();
    if (opts.signal) opts.signal.addEventListener("abort", stop, {once: true});
    try {
        await c.send({start: {filename: opts.filename || "", contentType: opts.contentType || "", size: String(total)}});
        for (let i = 0; i < total && !c.ended && !aborted(); i += CHUNK) {
            const end = Math.min(total, i + CHUNK);
            await c.sendBulk(blob ? new Uint8Array(await blob.slice(i, end).arrayBuffer()) : b.subarray(i, end));
            if (opts.onProgress) opts.onProgress(end, total, elapsed());
        }
        if (aborted()) throw new PipelineError(status(1, "the upload was cancelled"));
        const media = (await c.close()).media;
        if (opts.onProgress) opts.onProgress(total, total, elapsed());  // (S20) every byte in, probed
        return media;
    } catch (e) {  // (no call left open)
        c.cancel();
        throw aborted() ? new PipelineError(status(1, "the upload was cancelled")) : e;
    } finally {
        if (opts.signal) opts.signal.removeEventListener("abort", stop);
    }
}

/**
 * (S19) A run's timing from its record (GetRun's Run, a Job's run) and, for one still going or a watch's end, its
 * RunEnd's metrics (docs/sdk.md, "Timing"): queuedMs (created to started), runningMs (started to ended, or to now),
 * inferenceMs (every *.inference_ms summed: a job's engine compute), (S23) inference (each engine's: {asr: ms, llm:
 * ms}), engineMs and engineQueueMs (its engine calls' own time and their wait for a worker, summed), serverMs (its
 * results' p50 and p95 at the output nodes, else at any), and metrics: the RunMetric list.
 * @param {Object} run a Run @param {Object} [end] a RunEnd (its metrics are newer than a running Run's)
 */
export function runMetrics(run, end) {
    const ms = (v) => Number(v || 0);
    const metrics = (end && end.metrics) || run.metrics || [];
    const sum = (want) => {
        let v = null;
        for (const m of metrics) if (want(m.name || "")) v = (v || 0) + (m.sum || 0);
        return v;
    };
    const created = ms(run.createdUnixMs), started = ms(run.startedUnixMs), ended = ms(run.endedUnixMs);
    const outs = new Set(((run.graph || {}).nodes || []).filter((n) => n.kind === "output").map((n) => n.id));
    const server = metrics.filter((m) => m.name === "server_ms");
    const at = server.find((m) => outs.has(m.node)) || server[0];
    return {
        queuedMs: started ? started - created : null,
        runningMs: started ? (ended || Date.now()) - started : null,
        inferenceMs: sum((n) => n.endsWith(".inference_ms")),
        inference: inferenceByEngine(metrics, "sum"),
        engineMs: sum((n) => n === "engine_ms"),
        engineQueueMs: sum((n) => n === "engine_queue_ms"),
        serverMs: at ? {p50: at.p50 || 0, p95: at.p95 || 0, count: Number(at.count || 0)} : null,
        metrics};
}

/** CreateJob's Job. @param {import("./client.js").Client} client @param {Object} req a CreateJobRequest
 * @param {import("./client.js").CallOptions} [opts] */
export async function createJob(client, req, opts) {
    return (await client.jobs.createJob(req, opts)).job;
}

/**
 * WatchJob as an object: job (the first message), events (RunEvents, every attempt's; (S19) a result's with its timing,
 * as a session's but no round trip), end (RunEnd); cancel() ends the watch (leaving events early does not).
 * @param {import("./client.js").Client} client
 * @param {string} jobId
 * @param {{subscription?: Object, deadlineMs?: number}} [opts]
 */
export function watchJob(client, jobId, opts = {}) {
    const req = {jobId};
    if (opts.subscription) req.subscription = opts.subscription;
    const call = client.jobs.watchJob(req, opts);
    const events = new Queue();
    let job, end;
    const jobP = new Promise((resolve, reject) => (job = {resolve, reject}));
    const endP = new Promise((resolve, reject) => (end = {resolve, reject}));
    jobP.catch(() => {});
    endP.catch(() => {});
    (async () => {
        let got = null, first = false;
        try {
            for await (const m of call) {
                if (m.job) first = true, job.resolve(m.job);
                else if (m.event) events.push(m.timing ? Object.assign(m.event, {timing: timingOf(m.timing)})
                                                       : m.event);
                else if (m.end) got = m.end;
            }
        } catch (e) {
            if (!got) {
                job.reject(e);
                events.end(e);
                return end.reject(e);
            }
        }
        const err = new PipelineError(status(13, "the watch ended with no RunEnd"));
        if (!first) job.reject(err);
        events.end();
        if (got) end.resolve(got);
        else end.reject(err);
    })();
    return {job: jobP, events, end: endP, cancel: () => call.cancel()};
}

// HTTP's status as gRPC's (google.rpc's mapping)
function grpcOf(http) {
    return ({400: 3, 401: 16, 403: 7, 404: 5, 409: 10, 416: 11, 429: 8, 499: 1, 500: 13, 501: 12, 503: 14,
        504: 4})[http] || (http >= 500 ? 14 : 2);
}

// (S16) path on the client's HTTP base, its user, query and fragment left out (as download's)
function absolute(client, path) {
    let base = null;
    try {
        base = client.http ? new URL(client.http, globalThis.location ? globalThis.location.href : undefined) : null;
    } catch {
        // (not a URL)
    }
    if (!base || !/^https?:$/.test(base.protocol))
        throw new PipelineError(status(9, `no HTTP base (connect({http})): ${JSON.stringify(client.http)}`));
    return `${base.origin}${base.pathname.replace(/\/+$/, "")}${path}`;
}

/**
 * (S16) A link that downloads the media with no key (a player's <video src>, a plain <a href>), Range and all: the
 * absolute URL GetMediaLink gives. @param {import("./client.js").Client} client @param {string} mediaId
 * @param {{ttlS?: number}} [opts] ttlS: its life, 1 to 86,400 s (0: an hour)
 */
export async function mediaLink(client, mediaId, opts = {}) {
    return absolute(client, (await client.media.getMediaLink({mediaId, ttlS: opts.ttlS || 0})).url);
}

/** (S16) The same for one of a run's complete artifacts (GetArtifactLink). @param {import("./client.js").Client} client
 * @param {string} runId @param {string} file @param {{ttlS?: number}} [opts] */
export async function artifactLink(client, runId, file, opts = {}) {
    return absolute(client, (await client.runs.getArtifactLink({runId, file, ttlS: opts.ttlS || 0})).url);
}

/**
 * An artifact's bytes (GET /v1/runs/{run}/artifacts/{file}), checked against its ETag (the SHA-256). Not all in by
 * deadlineMs (as a call's: 0, Infinity or past 2^31 ms none): DEADLINE_EXCEEDED; no connection, or a body cut short:
 * UNAVAILABLE; no HTTP base: FAILED_PRECONDITION.
 * @param {import("./client.js").Client} client
 * @param {string} runId
 * @param {string} file
 * @param {{deadlineMs?: number}} [opts]
 * @returns {Promise<Uint8Array>}
 */
export async function download(client, runId, file, opts = {}) {
    let base = null;
    try {  // (a relative one, in a page: against it)
        base = client.http ? new URL(client.http, globalThis.location ? globalThis.location.href : undefined) : null;
    } catch {
        // (not a URL)
    }
    if (!base || !/^https?:$/.test(base.protocol))
        throw new PipelineError(status(9, `no HTTP base (connect({http})): ${JSON.stringify(client.http)}`));
    // (its origin and path: its user, query and fragment left out, as Python's)
    const url = `${base.origin}${base.pathname.replace(/\/+$/, "")}/v1/runs/${encodeURIComponent(runId)}/artifacts/` +
        encodeURIComponent(file);
    const init = client.transport.token ? {headers: {authorization: `Bearer ${client.transport.token}`}} : {};
    const ms = opts.deadlineMs;
    if (ms < 0) throw new PipelineError(status(4, `GET ${url}: a negative deadline (${ms} ms)`));  // (not sent)
    let timer = null, late = false;
    if (ms && !(ms > MAX_TIMER_MS)) {  // (as a call's: 0, NaN, Infinity, past the bound none)
        const ac = new AbortController();
        init.signal = ac.signal;
        timer = setTimeout(() => (late = true, ac.abort()), Math.ceil(ms));
    }
    let r, b;
    try {
        r = await fetch(url, init);
        if (r.status === 200) b = new Uint8Array(await r.arrayBuffer());
    } catch (e) {
        throw new PipelineError(status(late ? 4 : 14, `GET ${url}: ${late ? `not in ${ms} ms` : e && e.message}`));
    } finally {
        clearTimeout(timer);
    }
    if (r.status !== 200) throw new PipelineError(status(grpcOf(r.status), `GET ${url}: HTTP ${r.status}`));
    const etag = (r.headers.get("etag") || "").replace(/"/g, "");
    const got = await sha256Hex(b);
    if (etag && got !== etag) throw new PipelineError(status(15, `${file}: its SHA-256 ${got} is not its ETag ${etag}`));
    return b;
}

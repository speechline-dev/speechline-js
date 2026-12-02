// The client (docs/sdk.md, "The client"): every method of every lerna.pipeline.v1 service, from the schema, over a
// transport (ws.js in the browser and in Node, grpc.js in Node). Messages are plain proto3 JSON objects (codec.js).
//   unary            await client.pipeline.parse({dsl})                       the answer, or a PipelineError thrown
//   server streaming for await (const m of client.jobs.watchJob({jobId}))     the iterator throws a failed status
//   client streaming const c = client.media.uploadMedia(); c.send(..); await c.close()   the answer
//   bidi             const c = client.pipeline.session(); c.send(..); for await (const m of c) ...
import {services} from "./schema.js";
import {bytesOf, encode} from "./codec.js";
import {PipelineError, Queue, status} from "./errors.js";

const PKG = "lerna.pipeline.v1.";
const SERVICE_KEYS = {PipelineService: "pipeline", RunService: "runs", MediaService: "media",
    TemplateService: "templates", JobService: "jobs", PoolService: "pools", AdminService: "admin"};
// each streaming method's bulk field: a binary WebSocket frame, or this message's bytes over gRPC
const BULK = {
    "/lerna.pipeline.v1.PipelineService/Session": (b) => ({input: {audio: b}}),
    "/lerna.pipeline.v1.MediaService/UploadMedia": (b) => ({chunk: b}),
};

const lowerFirst = (s) => s[0].toLowerCase() + s.slice(1);

// a call whose deadline had passed before it started (a negative deadlineMs): never sent, DEADLINE_EXCEEDED at once
function expired() {
    const messages = new Queue();
    messages.end();
    return {send: () => Promise.resolve(), halfClose() {}, cancel() {}, ended: () => true, messages,
        status: Promise.resolve(status(4, "deadline exceeded (before the call: a negative deadline)"))};
}

/** A call's options: its deadline (ms) and, over gRPC, extra metadata.
 * @typedef {{deadlineMs?: number, metadata?: Object<string, string>}} CallOptions */

// what every kind of call gives back: the messages, and the end as a thrown PipelineError
class Call {
    constructor(raw, path) {
        this.raw = raw;
        this.path = path;
        /** @type {Promise<import("./errors.js").Status>} settles once, with the call's end */
        this.status = raw.status;
    }
    /** a request message: resolves once the transport takes more (backpressure). It rejects with the codec's
     * CodecError for a message not of its type (the call cancelled), FAILED_PRECONDITION after the half-close. */
    send(msg) {
        return this.guard(() => this.raw.send(msg));
    }
    /** the method's bulk bytes (Session's audio, UploadMedia's chunk): a binary frame over the WebSocket. Bytes only:
     * a Uint8Array, another typed array or DataView (by its bytes), or an ArrayBuffer; anything else rejects
     * (TypeError) on either transport. */
    sendBulk(bytes) {
        let b;
        try {
            b = bytesOf(bytes);
        } catch (e) {
            return Promise.reject(e);
        }
        if (this.raw.sendBinary) return this.guard(() => this.raw.sendBinary(b));
        const make = BULK[this.path];
        if (!make) return Promise.reject(new Error(`${this.path} has no bulk field`));
        return this.guard(() => this.raw.send(make(b)));
    }
    guard(fn) {
        try {
            return Promise.resolve(fn());
        } catch (e) {
            if (!(e instanceof PipelineError)) this.raw.cancel();  // (a message that is not its type's: no call left open)
            return Promise.reject(e);
        }
    }
    halfClose() {
        this.raw.halfClose();
    }
    cancel() {
        this.raw.cancel();
    }
    /** @type {boolean} the call is over (its status settled) */
    get ended() {
        return this.raw.ended();
    }
    /** the answers; a failed status thrown at the end. Leaving the loop early cancels the call. */
    async* [Symbol.asyncIterator]() {
        try {
            for await (const m of this.raw.messages) yield m;
            const st = await this.raw.status;
            if (st.code) throw new PipelineError(st);
        } finally {
            if (!this.raw.ended()) this.raw.cancel();
        }
    }
}

export class Client {
    /**
     * @param {{transport: {start: Function, close: Function}, http?: string}} opts the transport, and the HTTP base
     *     for downloads ("http://host:port"; in a page, its origin)
     */
    constructor(opts) {
        this.transport = opts.transport;
        /** @type {string} */
        this.http = (opts.http || (globalThis.location ? globalThis.location.origin : "")).replace(/\/$/, "");
        for (const [full, methods] of Object.entries(services)) {
            if (!full.startsWith(PKG)) continue;
            const key = SERVICE_KEYS[full.slice(PKG.length)] || lowerFirst(full.slice(PKG.length));
            const svc = (this[key] = {});
            for (const [name, input, output, cs, ss] of methods) {
                const path = `/${full}/${name}`;
                const kind = {clientStreaming: !!cs, serverStreaming: !!ss};
                const start = (opts2) => new Call(opts2 && opts2.deadlineMs < 0 ? expired()
                    : this.transport.start(path, input, output, kind, opts2 || {}), path);
                let fn;
                if (!cs && !ss) {
                    fn = async (req, o) => {
                        encode(input, req || {});  // (a CodecError before any call starts)
                        const c = start(o);
                        await c.send(req || {});
                        c.halfClose();
                        let answer = null;
                        for await (const m of c.raw.messages) if (answer === null) answer = m;
                        const st = await c.status;
                        if (st.code) throw new PipelineError(st);
                        if (answer === null) throw new PipelineError(status(13, "OK with no answer"));
                        return answer;
                    };
                } else if (!cs) {
                    fn = (req, o) => {
                        encode(input, req || {});  // (a CodecError thrown here, before any call starts)
                        const c = start(o);
                        c.send(req || {}).catch(() => {});  // (a send that fails ends the call: the iterator throws)
                        c.halfClose();
                        return c;
                    };
                } else if (!ss) {
                    fn = (o) => {
                        const c = start(o);
                        /** half-closes, then the answer (or a PipelineError thrown) */
                        c.close = async () => {
                            c.halfClose();
                            let answer = null;
                            for await (const m of c.raw.messages) if (answer === null) answer = m;
                            const st = await c.status;
                            if (st.code) throw new PipelineError(st);
                            if (answer === null) throw new PipelineError(status(13, "OK with no answer"));
                            return answer;
                        };
                        return c;
                    };
                } else {
                    fn = (o) => start(o);
                }
                svc[lowerFirst(name)] = fn;
            }
        }
    }

    /** Ends the calls in flight (CANCELLED) and closes the connection (gRPC); the client can still make calls. */
    close() {
        this.transport.close();
    }
}

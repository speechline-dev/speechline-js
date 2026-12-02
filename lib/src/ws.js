// lerna-server's WebSocket bridge (docs/sdk.md, "Transports"): one call per socket. Text frames are JSON envelopes
// (open, message, half_close, cancel; from the server message and status); a binary frame is one request whose bulk
// field (Session's input.audio, UploadMedia's chunk) holds its bytes. The browser's WebSocket, or Node's.
import {bytesOf, normalize} from "./codec.js";
import {PipelineError, Queue, status} from "./errors.js";

const HIGH_WATER = 256 << 10;  // bytes buffered in the socket past which send() waits
const MAX_TIMEOUT_MS = 99999999;  // the open envelope's timeout_ms (the bridge's grpc-timeout: 8 digits of ms, 27.8 h)
const MAX_TIMER_MS = 2 ** 31 - 1;

// the socket's URL from the HTTP base: its /ws (under the base's path; a relative base, in a page, against it)
function wsUrl(http) {
    const u = new URL(http, globalThis.location ? globalThis.location.href : undefined);
    u.protocol = u.protocol === "https:" ? "wss:" : u.protocol === "http:" ? "ws:" : u.protocol;
    u.pathname = `${u.pathname.replace(/\/+$/, "")}/ws`;
    u.search = u.hash = "";
    return u.toString();
}

export class WsTransport {
    /** @param {string} url the HTTP base ("http://host:port") or the socket's ("ws://host:port/ws")
     * @param {{token?: string, WebSocket?: Function}} [opts] token: an API key, sent as the open envelope's metadata
     *     (authorization: Bearer): a browser cannot set a WebSocket's headers, and a key must not ride the URL */
    constructor(url, opts = {}) {
        this.url = /^wss?:/.test(url) ? url : wsUrl(url);
        this.token = opts.token || "";
        this.WebSocket = opts.WebSocket || globalThis.WebSocket;
        this.calls = new Set();
        if (!this.WebSocket) throw new Error("no WebSocket here: pass opts.WebSocket");
    }

    /** Ends the calls in flight (CANCELLED). */
    close() {
        for (const c of [...this.calls]) c.cancel();
    }

    start(path, reqType, resType, kind, opts = {}) {
        const ws = new this.WebSocket(this.url);
        ws.binaryType = "arraybuffer";
        const q = new Queue();
        const pending = [];  // frames sent before the socket opened
        let open = false, settled = null, halfClosed = false, resolveStatus;
        const statusP = new Promise((r) => (resolveStatus = r));
        const call = {};
        let timer = null;
        const settle = (x) => {
            if (settled) return;
            settled = x;
            if (timer) clearTimeout(timer);
            this.calls.delete(call);
            q.end();
            resolveStatus(x);
        };
        // (the server's deadline too, a little later: a server that never answers)
        if (opts.deadlineMs && opts.deadlineMs + 2000 <= MAX_TIMER_MS) {
            timer = setTimeout(() => {
                settle(status(4, "deadline exceeded (the client's)"));
                try {
                    ws.close(1000);
                } catch {
                    // (not open yet: it closes as it opens)
                }
            }, Math.max(0, opts.deadlineMs + 2000));  // (a negative one: at once, with no warning)
            timer.unref?.();
        }
        const put = (frame) => {
            if (settled) return;
            if (open) ws.send(frame);
            else pending.push(frame);
        };
        const envelope = {method: path};
        if (opts.deadlineMs) envelope.timeout_ms = Math.min(MAX_TIMEOUT_MS, Math.max(1, Math.ceil(opts.deadlineMs)));
        if (this.token) envelope.metadata = {authorization: `Bearer ${this.token}`};
        ws.onopen = () => {
            if (settled) return ws.close(1000);  // (cancelled before it opened: no open, so no run)
            open = true;
            ws.send(JSON.stringify({open: envelope}));
            for (const f of pending) ws.send(f);
            pending.length = 0;
        };
        ws.onmessage = (ev) => {
            if (typeof ev.data !== "string") return;  // (the server sends text frames only)
            let env;
            try {
                env = JSON.parse(ev.data);
            } catch {
                return settle(status(13, "a frame that is not JSON"));
            }
            if (env.message !== undefined) {
                q.push(env.message);
            } else if (env.status) {
                const t = env.status.trailers || {};
                settle(status(env.status.code || 0, env.status.message || "", t));
            }
        };
        ws.onclose = (ev) => settle(status(14, `the WebSocket closed (${ev.code}${ev.reason ? ` ${ev.reason}` : ""}) with no status`));
        ws.onerror = () => {};
        const drained = () => new Promise((r) => {
            const wait = () => (settled || ws.bufferedAmount < HIGH_WATER ? r() : setTimeout(wait, 5));
            wait();
        });
        const ready = () => (open && !settled && ws.bufferedAmount >= HIGH_WATER ? drained() : Promise.resolve());
        // unary and server-streaming calls half-close by themselves after their one message
        const oneShot = !kind.clientStreaming;
        Object.assign(call, {
            send(msg) {
                if (settled) return Promise.resolve();
                if (halfClosed) throw new PipelineError(status(9, "a message after the half-close"));
                put(JSON.stringify({message: normalize(reqType, msg)}));
                return ready();
            },
            /** the method's bulk field's bytes, as one binary frame */
            sendBinary(bytes) {
                if (settled) return Promise.resolve();
                if (halfClosed) throw new PipelineError(status(9, "a message after the half-close"));
                put(bytesOf(bytes));
                return ready();
            },
            halfClose() {
                if (settled || halfClosed) return;
                halfClosed = true;
                if (!oneShot) put(JSON.stringify({half_close: {}}));
            },
            cancel() {
                if (settled) return;
                if (open) ws.send(JSON.stringify({cancel: {}}));
                settle(status(1, "cancelled by the client"));
                if (open) setTimeout(() => ws.close(1000), 50);  // (not open yet: onopen closes it)
            },
            ended: () => !!settled,
            messages: q,
            status: statusP,
        });
        this.calls.add(call);
        return call;
    }
}

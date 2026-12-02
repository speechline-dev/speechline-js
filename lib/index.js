// lerna-pipeline's SDK for the browser (docs/sdk.md): the WebSocket bridge, no build step, no dependencies.
//   import {connect} from "./sdk/ts/index.js";
//   const client = connect({http: location.origin});
// Node: ./node.js (gRPC as well).
import {Client} from "./src/client.js";
import {WsTransport} from "./src/ws.js";
import {Session, settings, streamPcm} from "./src/session.js";
import {upload, createJob, watchJob, download, mediaLink, artifactLink, runMetrics} from "./src/jobs.js";

export {Client} from "./src/client.js";
export {PipelineError, CODES} from "./src/errors.js";
export {CodecError, encode, decode, normalize, toBase64, fromBase64} from "./src/codec.js";
export {Session, settings, streamPcm, timingOf, inferenceByEngine, translationOf} from "./src/session.js";
export {upload, createJob, watchJob, download, mediaLink, artifactLink, runMetrics} from "./src/jobs.js";
export {audioOf, floatsOf, wavOf} from "./src/audio.js";

/**
 * A client over the WebSocket bridge (the server's --playground).
 * @param {{http?: string, url?: string, token?: string, WebSocket?: Function}} [opts] http: the server's HTTP base
 *     (a page: its origin by default); url: the socket's, if not http's /ws
 * @returns {Client & {session: Function, upload: Function, createJob: Function, watchJob: Function, download: Function,
 *     mediaLink: Function, artifactLink: Function}}
 */
export function connect(opts = {}) {
    const http = opts.http || (globalThis.location ? globalThis.location.origin : "");
    return withHelpers(new Client({transport: new WsTransport(opts.url || http, opts), http}));
}

/** @param {Client} c */
export function withHelpers(c) {
    c.session = (open, o) => new Session(c, open, o);
    c.upload = (data, o) => upload(c, data, o);
    c.createJob = (req, o) => createJob(c, req, o);
    c.watchJob = (id, o) => watchJob(c, id, o);
    c.download = (runId, file, o) => download(c, runId, file, o);
    c.mediaLink = (mediaId, o) => mediaLink(c, mediaId, o);
    c.artifactLink = (runId, file, o) => artifactLink(c, runId, file, o);
    c.settings = settings;
    c.streamPcm = streamPcm;
    c.runMetrics = runMetrics;  // (S19)
    return c;
}

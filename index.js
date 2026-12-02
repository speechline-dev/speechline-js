// @speechline/sdk (apps/speechline/sdk, A5): lerna-pipeline's TS SDK (lib/) with Speechline's address and key by
// default, over the WebSocket (Node 22+), its public services alone (pipeline, runs, media, templates, jobs).
//   import {connect} from "@speechline/sdk";
//   const client = connect();                 // SPEECHLINE_API_KEY from the environment
//   const client = connect({token: key});     // or the key given
import {Client} from "./lib/src/client.js";
import {WsTransport} from "./lib/src/ws.js";
import {withHelpers} from "./lib/index.js";

export * from "./lib/index.js";

export const API = "https://api.speechline.ai";
const OPERATORS = ["pools", "admin"];  // (an operator's services: a customer's key is refused there)

/**
 * A client of Speechline's API over the WebSocket.
 * @param {{token?: string, http?: string}} [opts] token: the API key (SPEECHLINE_API_KEY by default); http: the API's
 *     base (SPEECHLINE_API_URL, else https://api.speechline.ai)
 */
export function connect(opts = {}) {
    const env = globalThis.process?.env || {};
    const http = (opts.http || env.SPEECHLINE_API_URL || API).replace(/\/+$/, "");
    const token = opts.token ?? env.SPEECHLINE_API_KEY ?? "";
    const c = withHelpers(new Client({transport: new WsTransport(http, {...opts, token}), http}));
    for (const name of OPERATORS) delete c[name];
    return c;
}

// Errors and the status of a call (docs/sdk.md, "Errors").

/** gRPC's status codes by number */
export const CODES = ["OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND",
    "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE",
    "UNIMPLEMENTED", "INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED"];

/**
 * A call's end: its gRPC status, and the server's reason (the trailer lerna-error-reason) and setting
 * (lerna-error-setting). Branch on reason, never on message.
 * @typedef {Object} Status
 * @property {number} code 0: OK
 * @property {string} message
 * @property {string} reason
 * @property {string} setting
 * @property {Object<string, string>} trailers
 */

/** A call that ended with a status other than OK, or a message the codec refused. */
export class PipelineError extends Error {
    /** @param {Status} st */
    constructor(st) {
        const name = CODES[st.code] || `code ${st.code}`;
        super(`${name}${st.reason ? ` ${st.reason}` : ""}${st.message ? `: ${st.message}` : ""}`);
        this.name = "PipelineError";
        /** @type {number} */
        this.code = st.code;
        /** @type {string} e.g. "NOT_FOUND" */
        this.codeName = name;
        /** @type {string} e.g. "unknown_template" */
        this.reason = st.reason || "";
        /** @type {string} the setting it concerns, if any */
        this.setting = st.setting || "";
        /** @type {string} for people */
        this.details = st.message || "";
        /** @type {Object<string, string>} */
        this.trailers = st.trailers || {};
    }
}

/** @param {number} code @param {string} message @returns {Status} */
export function status(code, message, trailers = {}) {
    return {code, message, reason: trailers["lerna-error-reason"] || "", setting: trailers["lerna-error-setting"] || "",
        trailers};
}

// An async queue: push() and end() on one side, an async iterator on the other (one reader).
export class Queue {
    constructor() {
        this.items = [];
        this.waiting = null;
        this.done = false;
        this.error = null;
    }
    push(x) {
        if (this.done) return;
        if (this.waiting) {
            const w = this.waiting;
            this.waiting = null;
            w.resolve({value: x, done: false});
        } else {
            this.items.push(x);
        }
    }
    end(error = null) {
        if (this.done) return;
        this.done = true;
        this.error = error;
        if (this.waiting) {
            const w = this.waiting;
            this.waiting = null;
            if (error) w.reject(error);
            else w.resolve({value: undefined, done: true});
        }
    }
    next() {
        if (this.items.length) return Promise.resolve({value: this.items.shift(), done: false});
        if (this.done) return this.error ? Promise.reject(this.error) : Promise.resolve({value: undefined, done: true});
        return new Promise((resolve, reject) => (this.waiting = {resolve, reject}));
    }
    [Symbol.asyncIterator]() {
        return this;
    }
}

// (S27) Speech out (docs/sdk.md, "Speech"): an output.audio event's audio as samples with what it is (an AudioChunk:
// its target, segment, clip, the clip's first and last chunk), its samples as floats for WebAudio, and a WAV file of
// chunks.
import {bytesOf, fromBase64} from "./codec.js";

const num = (v) => (v === undefined || v === null ? 0 : Number(v));  // (proto3 JSON: int64 as strings, absent as 0)

/**
 * An output.audio event's audio: null for another event; else {pcm, encoding, sampleRate, channels, samples, startMs,
 * target, segment, sourceSegment, sourceStartMs, sourceEndMs, clip, offset, first, last, synthetic, text, voice,
 * finish}. pcm: the chunk's samples, interleaved (an Int16Array for pcm_s16le, a Float32Array for pcm_f32le; its own
 * copy); a clip's last chunk has none (its finish and voice); its first, the clip's text.
 * @param {Object} e a RunEvent (a session's, or a watch's)
 */
export function audioOf(e) {
    if (!e || e.kind !== "output.audio" || !e.data) return null;
    const c = e.data, f = c.format || {};
    const raw = typeof e.bulk === "string" ? fromBase64(e.bulk) : e.bulk ? bytesOf(e.bulk) : new Uint8Array(0);
    const f32 = f.encoding === "ENCODING_PCM_F32LE";
    const width = f32 ? 4 : 2, n = raw.length - (raw.length % width);
    const buf = new Uint8Array(raw.subarray(0, n)).buffer;  // (a copy of its own, aligned: a Buffer's is a pool's)
    return {
        pcm: f32 ? new Float32Array(buf) : new Int16Array(buf),
        encoding: f32 ? "pcm_f32le" : "pcm_s16le",
        sampleRate: num(f.sampleRate) || 22050,
        channels: num(f.channels) || 1,
        samples: num(c.samples),
        startMs: num(c.startMs),
        target: c.target || "",
        segment: c.segment || "",
        sourceSegment: c.sourceSegment || "",
        sourceStartMs: num(c.sourceStartMs),
        sourceEndMs: num(c.sourceEndMs),
        clip: num(c.clip),
        offset: num(c.offset),
        first: Boolean(c.first),
        last: Boolean(c.last),
        synthetic: Boolean(c.synthetic),
        text: c.text || "",
        voice: c.voice || "",
        finish: c.finish || "",
    };
}

/**
 * An audio chunk's samples as floats in [-1, 1], as WebAudio takes them (interleaved, as they came).
 * @param {{pcm: Int16Array|Float32Array}} a audioOf's
 * @returns {Float32Array}
 */
export function floatsOf(a) {
    if (a.pcm instanceof Float32Array) return a.pcm;
    const out = new Float32Array(a.pcm.length);
    for (let i = 0; i < a.pcm.length; i++) out[i] = a.pcm[i] / 32768;
    return out;
}

/**
 * A WAV file of chunks' PCM, in their order (audioOf's; the empty ones add nothing): one format, else TypeError.
 * @param {Array<{pcm: Int16Array|Float32Array, encoding: string, sampleRate: number, channels: number}>} chunks
 * @returns {Uint8Array}
 */
export function wavOf(chunks) {
    const parts = chunks.filter((a) => a && a.pcm && a.pcm.length);
    const first = parts[0] || {encoding: "pcm_s16le", sampleRate: 22050, channels: 1};
    for (const a of parts)
        if (a.encoding !== first.encoding || a.sampleRate !== first.sampleRate || a.channels !== first.channels)
            throw new TypeError("wavOf: chunks in more than one format");
    const f32 = first.encoding === "pcm_f32le", width = f32 ? 4 : 2, ch = first.channels;
    const data = parts.reduce((n, a) => n + a.pcm.length * width, 0);
    const head = f32 ? 58 : 44;  // (a float WAV: fmt's cbSize, and a fact chunk)
    const out = new Uint8Array(head + data), v = new DataView(out.buffer);
    const tag = (at, s) => [...s].forEach((c, i) => (out[at + i] = c.charCodeAt(0)));
    tag(0, "RIFF");
    v.setUint32(4, head - 8 + data, true);
    tag(8, "WAVE");
    tag(12, "fmt ");
    v.setUint32(16, f32 ? 18 : 16, true);
    v.setUint16(20, f32 ? 3 : 1, true);
    v.setUint16(22, ch, true);
    v.setUint32(24, first.sampleRate, true);
    v.setUint32(28, first.sampleRate * width * ch, true);
    v.setUint16(32, width * ch, true);
    v.setUint16(34, width * 8, true);
    let at = 36;
    if (f32) {
        v.setUint16(36, 0, true);
        tag(38, "fact");
        v.setUint32(42, 4, true);
        v.setUint32(46, data / (width * ch), true);
        at = 50;
    }
    tag(at, "data");
    v.setUint32(at + 4, data, true);
    at += 8;
    for (const a of parts) {
        out.set(new Uint8Array(a.pcm.buffer, a.pcm.byteOffset, a.pcm.length * width), at);
        at += a.pcm.length * width;
    }
    return out;
}

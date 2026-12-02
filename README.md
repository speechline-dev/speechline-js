# @speechline/sdk

Speechline's API from Node 22 or later: transcription, translation and speech, live and from files. No
dependencies; every call goes over the WebSocket.

```sh
npm config set @speechline:registry https://pkg.speechline.ai/npm/ --location project   # our registry: .npmrc
npm install @speechline/sdk
export SPEECHLINE_API_KEY=lp_...    # the app's Keys page: https://app.speechline.ai
```

The `.npmrc` line points the `@speechline` scope at Speechline's own registry (npmjs.org holds an old 0.1.0). Without
it: `npm install https://pkg.speechline.ai/npm/_tarballs/@speechline/sdk-VERSION.tgz`, or a release's tag of the source,
`npm install github:speechline-dev/speechline-js#vVERSION` (https://github.com/speechline-dev/speechline-js).

## Transcribe a file

```js
import {readFileSync} from "node:fs";
import {connect} from "@speechline/sdk";

const client = connect();
const media = await client.upload(readFileSync("talk.wav"), {filename: "talk.wav", contentType: "audio/wav"});
const job = await client.createJob({templateId: "file-transcription",
    params: [{name: "media", value: {stringValue: media.id}}]});
const w = client.watchJob(job.run.id);
for await (const _ of w.events) ;
const end = await w.end;
console.log(new TextDecoder().decode(await client.download(end.runId, "subtitles.srt")));
client.close();
```

`file-translation` takes `targets` too (`{listValue: {values: ["de", "uk"]}}`); `file-speech` takes `text`.

## Live

A session streams audio in and results out as they come: 16 kHz mono PCM (s16le) by default, or the rate given in
`format`.

```js
import {connect, streamPcm, translationOf} from "@speechline/sdk";

const client = connect();
const s = client.session({templateId: "stream-translation",
    params: [{name: "targets", value: {listValue: {values: ["de"]}}}]});
const reading = (async () => {
    for await (const e of s.events) {
        if (e.kind !== "output.transcript") continue;
        const t = translationOf(e.data);  // null: the transcript itself
        if (e.data.final) console.log(t ? `${t.target}: ${t.text}` : e.data.text);
    }
})();
await s.ready;
await streamPcm(s, pcm, {pace: "realtime"});  // a microphone's chunks: s.send(chunk)
await s.finish();
await reading;
client.close();
```

`stream-transcription` transcribes alone; `stream-speech` speaks the text you send (`s.sendText(text)`, `audioOf(e)`
for the audio).

## A pipeline of your own

Any graph of the elements, in one line:

```js
const s = client.session({dsl: "input source=client ! queue policy=block ! asr ! translate targets=[de] " +
    "mode=final ! tts targets=[de] ! output to=client"});
```

## Errors

A refused call throws `PipelineError`: `codeName` and `reason` (branch on the reason: `no_key`, `bad_key`,
`scope`, ...), and a message for people.

The API: https://www.speechline.ai/docs. Licence: Apache-2.0.

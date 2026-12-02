# Fetch Lifecycle Check

Control a local HTTP response from your test while real `fetch()` reads it. Use it to release bytes after an earlier read, close a partially delivered response, or verify that cancelling a request caused the server to observe a disconnect. Each exchange gets a single-use URL and its own lifecycle state. The Node fixture has zero runtime dependencies.

## Install

```sh
npm install --save-dev https://github.com/go165/fetch-lifecycle-check/releases/download/v0.1.0/fetch-lifecycle-check-0.1.0.tgz
```

Requires Node.js 22 or newer and an ESM test runner or test module. To build the same installable tarball from a checkout, run `npm pack` and install the resulting `.tgz`.

## Check cancellation at the server

```js
import assert from 'node:assert/strict';
import { createFetchFixture } from 'fetch-lifecycle-check';

const fixture = await createFetchFixture();
try {
  const stream = fixture.stream();
  const pending = fetch(stream.url);
  assert.equal(await stream.requested, true);

  stream.start();
  const reader = (await pending).body.getReader();
  await stream.write('X');
  assert.deepEqual(await reader.read(), { done: false, value: new Uint8Array([88]) });

  await reader.cancel();
  assert.deepEqual(await stream.terminal, { kind: 'peer-closed', bytesWritten: 1 });
} finally {
  await fixture.close();
}
```

This example sends one byte before awaiting a read. For longer writes, accumulate the bytes expected at each barrier because TCP and Fetch may split or combine writes. The full example checks simultaneous responses, a source interruption, and a consumer that leaves its body unread.

```sh
node node_modules/fetch-lifecycle-check/examples/lifecycle.js
```

## API

`await createFetchFixture()` listens on a new `127.0.0.1` port. `fixture.origin` includes that port. `GET /` serves a blank same-origin page for browser tests. `fixture.stream()` reserves one URL and can be called concurrently. A successful GET claims the URL. Later GETs return 404, and other methods return 405 without claiming a reservation.

| Member | Behavior |
| --- | --- |
| `stream.url` | The absolute single-use URL. |
| `stream.requested` | Resolves to `true` on the first GET, or `false` if the fixture closes before a GET claims it. |
| `stream.start()` | After the GET arrives, sends HTTP 200 and flushes the response headers. |
| `await stream.write(chunk)` | Takes text encoded as UTF-8 or a `Uint8Array`. Resolves when Node finishes handling the write. Keep a supplied byte array stable until the promise settles. |
| `await stream.end()` | Ends the started response and waits for its terminal outcome. |
| `await stream.fail()` | Destroys the connection for a started response and waits for its terminal outcome. |
| `await stream.terminal` | Resolves once to `{ kind, bytesWritten }`. |
| `await fixture.close()` | Stops accepting connections, interrupts active responses, and releases unused reservations. Repeated calls return the same promise. |

Drive tests with `requested`, actual client reads, and `terminal`. Invalid calls such as writing before `start()` reject or throw. An exchange that closes during a pending write settles that write. Its terminal outcome records what the server observed.

| `kind` | Server observation |
| --- | --- |
| `finished` | The response emitted Node's `finish` event. |
| `peer-closed` | The response or its connection closed before `finish`, without a source failure or fixture shutdown for this exchange. |
| `source-error` | `fail()` destroyed the exchange's connection. |
| `fixture-closed` | Fixture cleanup interrupted the exchange or released it before a request arrived. |

`bytesWritten` counts bytes submitted to Node, including bytes that might have been buffered when the connection stopped. A client read is the acknowledgement that those bytes actually reached the application. On HTTP/1.1, requests sharing a pipelined connection share its fate if the socket is destroyed.

## Browser tests and compatibility

Start the fixture in the Node test process, navigate the page to `fixture.origin`, and fetch `stream.url` inside the browser. The project tests browser cancellation through `AbortController.abort()` and then waits for the terminal outcome. The Node tests also cover `reader.cancel()`. A reader cancellation promise describes the local stream, so verify its transport effect with `stream.terminal` when the test needs it. On the Firefox 157 build used here, `reader.cancel()` by itself completed locally while the server was still holding the response open until test teardown.

The fixture serves HTTP/1.1 GET response bodies with `application/octet-stream`. Use an independent test timeout to report a stalled assertion. The built-in Node and Playwright suites use request and read barriers to drive each operation. Browser engines can choose different read boundaries and error messages.

## Development

```sh
npm ci
npx playwright install chromium firefox
npm test
npm run example
```

`npm test` runs the Node suite and the Chromium and Firefox suites. `ci/github-actions.yml` contains the workflow template for Windows and Linux. The test data are synthetic. OpenAI Codex assisted with the design, implementation, tests, and verification.

import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect } from 'node:net';
import { test as base } from 'node:test';
import { createFetchFixture } from 'fetch-lifecycle-check';
import { readBytes } from './read-bytes.js';

const test = (name, run) => base(name, { timeout: 15_000 }, async (t) => {
  const fixture = await createFetchFixture();
  t.after(() => fixture.close());
  await run(fixture);
});

test('flushes headers and delivers a controlled response', async (fixture) => {
  assert.equal(new URL(fixture.origin).hostname, '127.0.0.1');
  const stream = fixture.stream();
  const response = fetch(stream.url);
  assert.equal(await stream.requested, true);
  stream.start();
  const reply = await response;
  assert.equal(reply.status, 200);
  assert.equal(reply.headers.get('content-type'), 'application/octet-stream');

  const reader = reply.body.getReader();
  await stream.write('hi');
  assert.deepEqual(await readBytes(reader, 2), new TextEncoder().encode('hi'));
  await stream.write(new Uint8Array([0, 255]));
  assert.deepEqual(await readBytes(reader, 2), new Uint8Array([0, 255]));
  assert.deepEqual(await stream.end(), { kind: 'finished', bytesWritten: 4 });
  assert.equal((await reader.read()).done, true);
  assert.deepEqual(await stream.terminal, { kind: 'finished', bytesWritten: 4 });
});

test('runs parallel exchanges and observes cancellation independently', async (fixture) => {
  const cancelled = fixture.stream();
  const completed = fixture.stream();
  const replies = Promise.all([fetch(cancelled.url), fetch(completed.url)]);
  assert.deepEqual(await Promise.all([cancelled.requested, completed.requested]), [true, true]);
  cancelled.start();
  completed.start();
  await Promise.all([cancelled.write('A'), completed.write('B')]);
  const [first, second] = (await replies).map(({ body }) => body.getReader());
  assert.deepEqual(await readBytes(first, 1), new Uint8Array([65]));
  assert.deepEqual(await readBytes(second, 1), new Uint8Array([66]));
  await first.cancel();
  assert.deepEqual(await cancelled.terminal, { kind: 'peer-closed', bytesWritten: 1 });
  await completed.write('C');
  assert.deepEqual(await readBytes(second, 1), new Uint8Array([67]));
  assert.deepEqual(await completed.end(), { kind: 'finished', bytesWritten: 2 });
  assert.equal((await second.read()).done, true);
});

test('observes an abort before any response headers', async (fixture) => {
  const stream = fixture.stream();
  const controller = new AbortController();
  const rejected = assert.rejects(fetch(stream.url, { signal: controller.signal }), { name: 'AbortError' });
  assert.equal(await stream.requested, true);
  controller.abort();
  await rejected;
  assert.deepEqual(await stream.terminal, { kind: 'peer-closed', bytesWritten: 0 });
});

test('fails the pending read after the client acknowledged the preceding bytes', async (fixture) => {
  const stream = fixture.stream();
  const response = fetch(stream.url);
  await stream.requested;
  stream.start();
  await stream.write('x');
  const reader = (await response).body.getReader();
  assert.deepEqual(await readBytes(reader, 1), new Uint8Array([120]));
  const rejected = assert.rejects(reader.read(), { name: 'TypeError' });
  assert.deepEqual(await stream.fail(), { kind: 'source-error', bytesWritten: 1 });
  await rejected;
});

test('close settles idle, unclaimed, and pre-header exchanges', async (fixture) => {
  const idle = fixture.stream();
  const neverRequested = fixture.stream();
  const waiting = fixture.stream();
  const idleResponse = fetch(idle.url);
  const rejected = assert.rejects(fetch(waiting.url));
  assert.deepEqual(await Promise.all([idle.requested, waiting.requested]), [true, true]);
  idle.start();
  const { body } = await idleResponse;
  const closing = fixture.close();
  assert.equal(fixture.close(), closing);
  await closing;
  assert.equal(await neverRequested.requested, false);
  const result = { kind: 'fixture-closed', bytesWritten: 0 };
  assert.deepEqual(await Promise.all([idle.terminal, neverRequested.terminal, waiting.terminal]), [result, result, result]);
  await Promise.all([rejected, assert.rejects(body.getReader().read())]);
  assert.throws(() => fixture.stream(), /closed/);
});

test('claims each URL once and rejects invalid lifecycle operations', async (fixture) => {
  const stream = fixture.stream();
  assert.throws(() => stream.start(), /request/);
  await assert.rejects(stream.write('early'), /start/);
  assert.equal((await fetch(stream.url, { method: 'POST' })).status, 405);
  const response = fetch(stream.url);
  await stream.requested;
  assert.equal((await fetch(stream.url)).status, 404);
  stream.start();
  assert.throws(() => stream.start(), /started/);
  await assert.rejects(stream.write(42), TypeError);
  await stream.write('é');
  assert.deepEqual(await stream.end(), { kind: 'finished', bytesWritten: 2 });
  assert.equal(await (await response).text(), 'é');
  await assert.rejects(stream.write('late'), /ended/);
  assert.equal((await fetch(`${fixture.origin}/`)).status, 200);
});

test('settles a queued write when a shared pipelined socket closes', async (fixture) => {
  const first = fixture.stream();
  const queued = fixture.stream();
  const { hostname, port } = new URL(fixture.origin);
  const socket = connect({ host: hostname, port: Number(port) });
  try {
    await once(socket, 'connect');
    socket.write([first, queued].map(({ url }) => [
      `GET ${new URL(url).pathname} HTTP/1.1`, `Host: ${hostname}:${port}`, '', '',
    ].join('\r\n')).join(''));
    assert.deepEqual(await Promise.all([first.requested, queued.requested]), [true, true]);
    queued.start();
    const rejected = assert.rejects(queued.write('q'), /ended during write/);
    socket.destroy();
    assert.deepEqual(await first.terminal, { kind: 'peer-closed', bytesWritten: 0 });
    assert.deepEqual(await queued.terminal, { kind: 'peer-closed', bytesWritten: 1 });
    await rejected;
  } finally {
    socket.destroy();
  }
});

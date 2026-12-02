import assert from 'node:assert/strict';
import { createFetchFixture } from 'fetch-lifecycle-check';

const fixture = await createFetchFixture();

async function readByte(reader, expected) {
  const { done, value } = await reader.read();
  assert.equal(done, false);
  assert.deepEqual(value, new Uint8Array([expected]));
}

try {
  // Start both requests. The server sends each chunk after the test permits it.
  const cancelled = fixture.stream();
  const completed = fixture.stream();
  const responses = Promise.all([fetch(cancelled.url), fetch(completed.url)]);
  await Promise.all([cancelled.requested, completed.requested]);
  cancelled.start();
  completed.start();
  const [first, second] = (await responses).map(({ body }) => body.getReader());
  await Promise.all([cancelled.write('a'), completed.write('b')]);
  await Promise.all([readByte(first, 97), readByte(second, 98)]);
  await first.cancel();
  assert.equal((await cancelled.terminal).kind, 'peer-closed');
  await completed.write('c');
  await readByte(second, 99);
  assert.equal((await completed.end()).kind, 'finished');
  assert.equal((await second.read()).done, true);
  console.log('Parallel responses reached peer-closed and finished.');

  const broken = fixture.stream();
  const brokenResponse = fetch(broken.url);
  await broken.requested;
  broken.start();
  const brokenReader = (await brokenResponse).body.getReader();
  await broken.write('x');
  await readByte(brokenReader, 120);
  const readRejected = assert.rejects(brokenReader.read(), { name: 'TypeError' });
  assert.equal((await broken.fail()).kind, 'source-error');
  await readRejected;
  console.log('A client read rejected after the source interrupted the response.');

  const abandoned = fixture.stream();
  const abandonedFetch = fetch(abandoned.url);
  await abandoned.requested;
  abandoned.start();
  const unread = await abandonedFetch;
  await fixture.close();
  assert.equal((await abandoned.terminal).kind, 'fixture-closed');
  await assert.rejects(unread.text(), { name: 'TypeError' });
  console.log('Fixture cleanup stopped a consumer that left its body unread.');
} finally {
  await fixture.close();
}

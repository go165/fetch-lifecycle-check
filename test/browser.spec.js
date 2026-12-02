import { expect, test as base } from '@playwright/test';
import { createFetchFixture } from 'fetch-lifecycle-check';
import { readBytes } from './read-bytes.js';

const test = base.extend({
  fixture: async ({ page }, use) => {
    const fixture = await createFetchFixture();
    try {
      await page.addInitScript({ content: `globalThis.readBytes = ${readBytes.toString()}` });
      await page.goto(fixture.origin);
      await use(fixture);
    } finally {
      await fixture.close();
    }
  },
});

function begin(page, ...streams) {
  return page.evaluate((urls) => {
    globalThis.exchanges = urls.map((url) => {
      const controller = new AbortController();
      const response = fetch(url, { signal: controller.signal });
      response.catch(() => {});
      return { controller, response, reader: undefined };
    });
  }, streams.map(({ url }) => url));
}

function read(page, slot, length) {
  return page.evaluate(async ([index, size]) => {
    const exchange = globalThis.exchanges[index];
    exchange.reader ??= (await exchange.response).body.getReader();
    return [...await globalThis.readBytes(exchange.reader, size)];
  }, [slot, length]);
}

test('runs simultaneous consumers and observes cancellation at the server', async ({ fixture, page }) => {
  const first = fixture.stream();
  const second = fixture.stream();
  await begin(page, first, second);
  expect(await Promise.all([first.requested, second.requested])).toEqual([true, true]);
  first.start();
  second.start();
  await Promise.all([first.write(new Uint8Array([0, 255])), second.write('B')]);
  expect(await Promise.all([read(page, 0, 2), read(page, 1, 1)])).toEqual([[0, 255], [66]]);

  const outcome = await page.evaluate(async () => {
    const { controller, reader } = globalThis.exchanges[0];
    const pending = reader.read().then(() => 'fulfilled', (error) => error.name);
    controller.abort();
    return pending;
  });
  expect(outcome).toBe('AbortError');
  expect(await first.terminal).toEqual({ kind: 'peer-closed', bytesWritten: 2 });
  await second.write('C');
  expect(await read(page, 1, 1)).toEqual([67]);
  expect(await second.end()).toEqual({ kind: 'finished', bytesWritten: 2 });
  expect(await page.evaluate(async () => (await globalThis.exchanges[1].reader.read()).done)).toBe(true);
});

test('observes a pre-header abort', async ({ fixture, page }) => {
  const stream = fixture.stream();
  await begin(page, stream);
  expect(await stream.requested).toBe(true);
  const result = await page.evaluate(async () => {
    const { controller, response } = globalThis.exchanges[0];
    controller.abort();
    return response.then(() => 'fulfilled', (error) => error.name);
  });
  expect(result).toBe('AbortError');
  expect(await stream.terminal).toEqual({ kind: 'peer-closed', bytesWritten: 0 });
});

test('rejects body reads after a source failure', async ({ fixture, page }) => {
  const stream = fixture.stream();
  await begin(page, stream);
  expect(await stream.requested).toBe(true);
  stream.start();
  await stream.write('x');
  expect(await read(page, 0, 1)).toEqual([120]);
  await page.evaluate(() => {
    const exchange = globalThis.exchanges[0];
    exchange.pendingRead = exchange.reader.read().then(() => 'fulfilled', (error) => error.name);
  });
  expect(await stream.fail()).toEqual({ kind: 'source-error', bytesWritten: 1 });
  expect(await page.evaluate(() => globalThis.exchanges[0].pendingRead)).toBe('TypeError');
});

test('closes a consumer that has received headers without reading its body', async ({ fixture, page }) => {
  const stream = fixture.stream();
  await begin(page, stream);
  expect(await stream.requested).toBe(true);
  stream.start();
  await stream.write('idle');
  expect(await page.evaluate(async () => (await globalThis.exchanges[0].response).status)).toBe(200);
  await fixture.close();
  expect(await stream.terminal).toEqual({ kind: 'fixture-closed', bytesWritten: 4 });
  const result = await page.evaluate(async () => {
    const response = await globalThis.exchanges[0].response;
    return response.text().then(() => 'fulfilled', (error) => error.name);
  });
  expect(result).toBe('TypeError');
});

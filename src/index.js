import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { isUint8Array } from 'node:util/types';

const host = '127.0.0.1';

function createExchange(url, forget) {
  const requested = Promise.withResolvers();
  const terminal = Promise.withResolvers();
  const pendingWrites = new Set();
  let response;
  let socket;
  let detach;
  let phase = 'waiting';
  let interrupt;
  let bytesWritten = 0;

  function settle(kind) {
    if (phase === 'ended') return;
    phase = 'ended';
    detach?.();
    detach = undefined;
    response = undefined;
    socket = undefined;
    forget();
    requested.resolve(false);
    terminal.resolve(Object.freeze({ kind, bytesWritten }));
    for (const reject of pendingWrites) reject(new Error(`Response ended during write (${kind})`));
    pendingWrites.clear();
  }

  function disconnect() {
    settle(interrupt ?? 'peer-closed');
  }

  function attach(reply, connection, unregister) {
    response = reply;
    socket = connection;
    phase = 'requested';
    const finished = () => settle('finished');
    reply.once('finish', finished);
    reply.once('close', disconnect);
    detach = () => {
      reply.off('finish', finished);
      reply.off('close', disconnect);
      unregister();
    };
    requested.resolve(true);
  }

  function dispose() {
    if (phase === 'waiting') settle('fixture-closed');
    if (socket) {
      interrupt ??= 'fixture-closed';
      socket.destroy();
    }
    return terminal.promise;
  }

  function assertOpen() {
    if (phase === 'ending' || phase === 'ended') throw new Error('The response has ended');
    if (phase !== 'open') throw new Error('Call start() before operating on the response');
  }

  return {
    attach,
    disconnect,
    dispose,
    controls: Object.freeze({
      url,
      requested: requested.promise,
      terminal: terminal.promise,
      start() {
        if (phase === 'waiting') throw new Error('Wait for the request before calling start()');
        if (phase !== 'requested') throw new Error('The response was already started or closed');
        phase = 'open';
        response.writeHead(200, {
          'content-type': 'application/octet-stream',
          'cache-control': 'no-store',
        });
        response.flushHeaders();
      },
      async write(chunk) {
        assertOpen();
        const string = typeof chunk === 'string';
        if (!string && !isUint8Array(chunk)) throw new TypeError('Expected a string or Uint8Array');
        return new Promise((resolve, reject) => {
          pendingWrites.add(reject);
          try {
            response.write(chunk, (error) => {
              if (!pendingWrites.delete(reject)) return;
              if (error) reject(error);
              else resolve();
            });
            bytesWritten += string ? Buffer.byteLength(chunk) : chunk.byteLength;
          } catch (error) {
            pendingWrites.delete(reject);
            reject(error);
          }
        });
      },
      end() {
        assertOpen();
        phase = 'ending';
        response.end();
        return terminal.promise;
      },
      fail() {
        assertOpen();
        phase = 'ending';
        interrupt = 'source-error';
        socket.destroy();
        return terminal.promise;
      },
    }),
  };
}

/** Start an HTTP/1.1 response-stream fixture on a fresh IPv4 loopback port. */
export async function createFetchFixture() {
  const routes = new Map();
  const exchanges = new Set();
  const sockets = new Map();
  const server = createServer((request, reply) => {
    if (request.method !== 'GET') {
      reply.writeHead(405, { allow: 'GET' }).end();
      return;
    }
    if (request.url === '/') {
      reply.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
      reply.end('<!doctype html><html lang="en"><meta charset="utf-8"><title>Fetch fixture</title></html>');
      return;
    }
    const exchange = routes.get(request.url);
    if (!exchange) {
      reply.writeHead(404, { 'cache-control': 'no-store' }).end();
      return;
    }
    routes.delete(request.url);
    const active = sockets.get(request.socket);
    active.add(exchange);
    exchange.attach(reply, request.socket, () => active.delete(exchange));
  });
  server.on('connection', (socket) => {
    const active = new Set();
    sockets.set(socket, active);
    socket.once('close', () => {
      sockets.delete(socket);
      // A queued HTTP/1.1 response may never be assigned the pipelined socket.
      for (const exchange of active) exchange.disconnect();
    });
  });

  const listening = once(server, 'listening');
  server.listen({ host, port: 0, exclusive: true });
  await listening;
  const origin = `http://${host}:${server.address().port}`;
  let closing;

  return Object.freeze({
    origin,
    stream() {
      if (closing) throw new Error('The fixture is closed');
      const path = `/__fetch-lifecycle/${randomUUID()}`;
      const exchange = createExchange(origin + path, () => {
        routes.delete(path);
        exchanges.delete(exchange);
      });
      routes.set(path, exchange);
      exchanges.add(exchange);
      return exchange.controls;
    },
    close() {
      if (!closing) {
        const stopped = new Promise((resolve, reject) => {
          server.close((error) => {
            if (error) reject(error);
            else resolve();
          });
        });
        const outcomes = [...exchanges].map((exchange) => exchange.dispose());
        for (const socket of sockets.keys()) socket.destroy();
        closing = Promise.all([stopped, ...outcomes]).then(() => undefined);
      }
      return closing;
    },
  });
}

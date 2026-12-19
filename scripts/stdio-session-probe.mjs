#!/usr/bin/env node
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { relaySession } from '../dist/transports/stdio-session.js';

const [port, scenario] = process.argv.slice(2);
if (port) {
  let attempts = 0;
  try {
    await relaySession(async (signal) => {
      if (++attempts === 2 && scenario === 'blocked') {
        process.send('waiting');
        await once(process, 'message', { signal });
      }
      const socket = connect(Number(port), '127.0.0.1');
      await once(socket, 'connect', { signal });
      return socket;
    });
  } catch (error) {
    if (scenario !== 'rapid' || !/repeatedly disconnected/.test(error.message)) throw error;
    process.send('stopped');
  } finally {
    process.disconnect();
  }
} else {
  await probe('rapid');
  await probe('blocked');
  console.log('Large responses, cancellation, rapid failure and reconnect shutdown passed.');
}

function lines(stream) {
  const reader = createInterface({ input: stream })[Symbol.asyncIterator]();
  return async () => {
    const { value, done } = await reader.next();
    assert.ok(!done, 'Unexpected EOF');
    return JSON.parse(value);
  };
}

async function probe(mode) {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const child = fork(new URL(import.meta.url), [String(server.address().port), mode], {
    stdio: ['pipe', 'pipe', 'inherit', 'ipc'],
  });
  const exit = once(child, 'exit');
  const notice = Promise.race([once(child, 'message'), exit]);
  const reply = lines(child.stdout);
  const request = (id) =>
    child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'ping', id })}\n`);
  const signal = AbortSignal.timeout(20000);
  const accept = () => once(server, 'connection', { signal });
  const stop = () => child.kill();
  signal.addEventListener('abort', stop, { once: true });
  let host;
  try {
    [host] = await accept();
    const read = lines(host);
    request(1);
    request(2);
    assert.equal((await read()).id, 1);
    assert.equal((await read()).id, 2);
    if (mode === 'blocked') {
      host.destroy();
      assert.equal((await reply()).id, 1);
      assert.equal((await reply()).id, 2);
      assert.equal((await notice)[0], 'waiting');
      child.stdin.end();
      const deadline = setTimeout(() => child.kill(), 2000);
      try {
        assert.equal((await exit)[0], 0, 'EOF did not cancel reconnect');
      } finally {
        clearTimeout(deadline);
      }
      return;
    }
    const data = 'a'.repeat(11 * 1024 * 1024);
    host.write(`${JSON.stringify({ jsonrpc: '2.0', id: 1, result: { data } })}\n`);
    const large = await reply();
    assert.equal(large.id, 1);
    assert.ok(large.result?.data === data);
    child.stdin.write(
      `${JSON.stringify({
        jsonrpc: '2.0',
        method: 'notifications/cancelled',
        params: { requestId: 2 },
      })}\n`,
    );
    assert.equal((await read()).method, 'notifications/cancelled');
    for (const id of [3, 4, 5]) {
      const current = id === 3 ? read : lines(host);
      request(id);
      assert.equal((await current()).id, id);
      const next = id < 5 ? accept() : null;
      host.destroy();
      const [response, replacement] = await Promise.all([reply(), next]);
      assert.equal(response.id, id, 'Cancelled request received a response');
      assert.equal(response.error.code, -32603);
      if (replacement) [host] = replacement;
    }
    assert.equal((await notice)[0], 'stopped');
    assert.equal((await exit)[0], 0);
  } finally {
    signal.removeEventListener('abort', stop);
    host?.destroy();
    child.kill();
    server.close();
  }
}

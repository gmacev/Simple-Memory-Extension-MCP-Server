import { once } from 'node:events';
import { rm } from 'node:fs/promises';
import { createServer, type Socket } from 'node:net';
import { StdioServerTransport, serveStdio } from '@modelcontextprotocol/server/stdio';
import { loadConfig } from '../config.js';
import { buildMcpServer } from '../mcp/server.js';
import { withProcessLock } from '../operations/process-lock.js';
import { startServer } from '../server.js';
import { address, authenticate, localEndpoint, readTicket } from './local-endpoint.js';

// The SDK pauses its input on a protocol-level close (including oversized
// frames). Unlike process.stdin, the per-client stream belongs to us.
class SessionTransport extends StdioServerTransport {
  constructor(private readonly socket: Socket) {
    super(socket, socket);
  }

  override async close(): Promise<void> {
    try {
      await super.close();
    } finally {
      this.socket.destroy();
    }
  }
}

async function main() {
  const config = loadConfig();
  if (!process.send || config.transport !== 'stdio')
    throw new Error('Expected a local stdio launcher');
  const endpoint = await localEndpoint(config);
  const key = await readTicket(endpoint);
  const pipe = address(endpoint, key);
  if (pipe !== process.argv[2]) throw new Error('Shared host launch was superseded');
  const app = await startServer(config);
  const clients = new Set<Socket>();
  const pending = new Set<Socket>();
  let closing = false;
  const server = createServer((socket) => {
    socket.on('error', () => socket.destroy());
    if (closing || pending.size >= 32) {
      socket.destroy();
      return;
    }
    pending.add(socket);
    void accept(socket)
      .catch(() => socket.destroy())
      .finally(() => pending.delete(socket));
  });

  // Attach and last-client shutdown use the same lock. A relaunch either joins
  // this generation before shutdown or waits for its database lease to drain.
  async function stop(force = false) {
    await withProcessLock(endpoint.lock, async () => {
      if (closing || (!force && clients.size)) return;
      closing = true;
      clearTimeout(firstClient);
      server.close();
      for (const socket of [...pending, ...clients]) socket.destroy();
      const timeout = setTimeout(() => process.exit(1), 15000);
      timeout.unref();
      try {
        if ((await readTicket(endpoint)).equals(key)) await rm(endpoint.ticket);
      } finally {
        await app.close();
      }
    });
  }
  async function accept(socket: Socket) {
    await authenticate(socket, key, 'host');
    if (closing || socket.destroyed) {
      socket.destroy();
      return;
    }
    const handle = serveStdio(
      () => buildMcpServer(app.service, app.authorization, app.authorization.context()),
      {
        transport: new SessionTransport(socket),
        legacy: 'serve',
        onerror: (error) => app.logger.error('MCP stdio request failed', { error: error.message }),
      },
    );
    clients.add(socket);
    clearTimeout(firstClient);
    socket.once('close', () => {
      void handle.close().catch((error) => app.logger.warn('Session close failed', String(error)));
      clients.delete(socket);
      if (!closing && !clients.size) void stop();
    });
  }
  const firstClient = setTimeout(() => void stop(), 15000);
  process.once('SIGINT', () => void stop(true));
  process.once('SIGTERM', () => void stop(true));
  server.listen(pipe);
  await once(server, 'listening');
  process.send('listening');
  app.startPendingIndexDrain();
}

main().catch((error: unknown) => {
  process.stderr.write(`${String(error)}\n`);
  if (process.connected && process.send) process.send(String(error), () => process.exit(1));
  else process.exit(1);
});

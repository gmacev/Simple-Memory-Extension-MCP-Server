import { constants } from 'node:buffer';
import type { Socket } from 'node:net';
import type { JSONRPCMessage, JSONRPCRequest } from '@modelcontextprotocol/server';
import { StdioServerTransport } from '@modelcontextprotocol/server/stdio';

// A supervisor can reap the detached host along with its first launcher.
// Keep the client's stdio lifetime independent of any one host generation.
export async function relaySession(
  connect: (signal: AbortSignal) => Promise<Socket>,
): Promise<void> {
  const client = new StdioServerTransport();
  const shutdown = new AbortController();
  const { signal } = shutdown;
  const pending = new Set<string | number>();
  let initialize: JSONRPCRequest | undefined;
  let negotiated = false;
  let initialized: JSONRPCMessage | undefined;
  let socket: Socket | undefined;
  let forward: ((message: JSONRPCMessage) => void) | undefined;
  const queued: JSONRPCMessage[] = [];
  let queuedBytes = 0;
  client.onclose = () => {
    shutdown.abort();
    socket?.destroy();
  };
  client.onerror = (error) => process.stderr.write(`${error.message}\n`);
  // Keep consuming stdin during election and negotiation so EOF cancels both.
  // Only messages never dispatched to a host may wait for a new connection.
  client.onmessage = (message) => {
    if ('method' in message && message.method === 'notifications/cancelled') {
      const id = message.params?.requestId;
      if (typeof id === 'string' || typeof id === 'number') {
        pending.delete(id);
        if (!forward) {
          const index = queued.findIndex((item) => 'id' in item && item.id === id);
          if (index >= 0) {
            queuedBytes -= Buffer.byteLength(JSON.stringify(queued[index]));
            queued.splice(index, 1);
          }
          return;
        }
      }
    }
    if (forward) return forward(message);
    queuedBytes += Buffer.byteLength(JSON.stringify(message));
    if (queued.length >= 1024 || queuedBytes > 10 * 1024 * 1024) {
      process.stderr.write('Simple Memory connection queue full\n');
      void client.close();
      return;
    }
    queued.push(message);
  };

  async function serve(connection: Socket) {
    // The SDK's default 10 MiB input cap remains on the external client.
    // Authenticated host responses can include a full history in two formats.
    const host = new StdioServerTransport(connection, connection, {
      maxBufferSize: constants.MAX_STRING_LENGTH,
    });
    const disconnected = Promise.withResolvers<void>();
    const restored = Promise.withResolvers<void>();
    let restoring = negotiated;
    const disconnect = () => {
      if (socket !== connection) return;
      forward = undefined;
      if (!signal.aborted) process.stdin.resume();
      connection.destroy();
      disconnected.resolve();
    };
    connection.once('close', disconnect);
    host.onclose = disconnect;
    host.onerror = disconnect;
    host.onmessage = (message) => {
      if ('id' in message && !('method' in message) && message.id != null) {
        if (message.id === initialize?.id && restoring) {
          if ('error' in message)
            restored.reject(new Error('Host rejected MCP session restoration'));
          else restored.resolve();
          return;
        }
        if (!negotiated && message.id === initialize?.id) {
          if ('error' in message) initialize = undefined;
          else negotiated = true;
        }
        pending.delete(message.id);
      }
      const sent = client.send(message);
      if (process.stdout.writableNeedDrain) {
        connection.pause();
        void sent.then(() => connection.resume(), disconnect);
      }
      void sent.catch(() => client.close());
    };
    const send = (message: JSONRPCMessage) => {
      if ('method' in message) {
        if ('id' in message) {
          pending.add(message.id);
          if (message.method === 'initialize') initialize ??= message;
        } else if (message.method === 'notifications/initialized') initialized = message;
      }
      const sent = host.send(message);
      if (connection.writableNeedDrain) {
        process.stdin.pause();
        void sent.then(() => {
          if (!connection.destroyed && !signal.aborted) process.stdin.resume();
        }, disconnect);
      } else void sent.catch(disconnect);
    };

    await host.start();
    // Modern MCP carries its version and capabilities on each request.
    // Only legacy sessions need an initialize exchange on a new transport.
    if (initialize) {
      await host.send(initialize);
      if (restoring) {
        const timeout = setTimeout(
          () => restored.reject(new Error('MCP session restoration timed out')),
          10000,
        );
        try {
          await Promise.race([restored.promise, disconnected.promise]);
        } finally {
          clearTimeout(timeout);
        }
        restoring = false;
        if (initialized && !connection.destroyed) await host.send(initialized);
      }
    }
    if (!connection.destroyed && !signal.aborted) {
      forward = send;
      for (const message of queued) send(message);
      queued.length = 0;
      queuedBytes = 0;
    }
    await disconnected.promise;
    await host.close();
  }

  try {
    let recentFailures = 0;
    await client.start();
    while (!signal.aborted) {
      socket = await connect(signal);
      if (signal.aborted) break;
      const connectedAt = performance.now();
      await serve(socket);
      if (signal.aborted) break;
      // Bound repeated startup failures even for an idle, stateless client.
      recentFailures = performance.now() - connectedAt < 5000 ? recentFailures + 1 : 0;
      // The host may have committed a write before losing the response.
      for (const id of pending) {
        if (recentFailures < 3 && !negotiated && id === initialize?.id) continue;
        pending.delete(id);
        await client.send({
          jsonrpc: '2.0',
          id,
          error: {
            code: -32603,
            message:
              'Simple Memory host disconnected. Operation outcome unknown. Check before retrying.',
          },
        });
      }
      if (recentFailures >= 3) throw new Error('Simple Memory host repeatedly disconnected');
    }
  } catch (error) {
    if (!signal.aborted) throw error;
  } finally {
    socket?.destroy();
    await client.close();
  }
}

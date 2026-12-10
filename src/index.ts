#!/usr/bin/env node
import { setTimeout as delay } from 'node:timers/promises';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { AuthorizationService } from './access/authorization.js';
import { createMemoryService } from './application/create-service.js';
import { loadConfig } from './config.js';
import { Logger } from './logger.js';
import { buildMcpServer } from './mcp/server.js';
import { managedModelRuntime } from './models/managed-runtime.js';
import {
  acquireDatabaseServerLease,
  withDatabaseMaintenance,
  withEmbeddingUpgrade,
} from './operations/database-runtime.js';
import { prepareSqliteBinaries } from './storage/sqlite.js';
import { startHttpServer } from './transports/http.js';
import { SIMPLE_MEMORY_VERSION } from './version.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = new Logger(config.logLevel);
  const authorization = new AuthorizationService(config.access);
  prepareSqliteBinaries(config.dataDir);
  const modelRuntime = managedModelRuntime(config, logger);
  const startup = new AbortController();
  const startupIndexCutoff = new Date().toISOString();
  const serverLease = await acquireDatabaseServerLease(config.databasePath);
  let service: ReturnType<typeof createMemoryService>;
  try {
    service = await withDatabaseMaintenance(config.databasePath, 'schema', () =>
      createMemoryService(config, { modelRuntime }),
    );
  } catch (error) {
    await serverLease.release();
    throw error;
  }
  let closeTransport = async (): Promise<void> => {};
  let pendingIndexDrain = Promise.resolve();
  const startPendingIndexDrain = (): void => {
    const prepareAndIndex = async () => {
      if (!modelRuntime) return service.reindexPending(startupIndexCutoff);
      await modelRuntime.prepare(startup.signal);
      await modelRuntime.warmOnChange((progress) => service.warmModels(progress));
      return withEmbeddingUpgrade(
        config.databasePath,
        SIMPLE_MEMORY_VERSION,
        async () => {
          startup.signal.throwIfAborted();
          await service.upgradeEmbeddingIndex((message) => logger.info(message), startup.signal);
          modelRuntime.markReady();
        },
        startup.signal,
      );
    };
    const retryPreparation = async () => {
      for (let attempt = 1; ; attempt += 1) {
        try {
          return await prepareAndIndex();
        } catch (error) {
          if (!modelRuntime || startup.signal.aborted || attempt >= 3) throw error;
          logger.warn('Local model preparation will retry', { error: String(error), attempt });
          await delay(30_000 * attempt, undefined, { signal: startup.signal });
        }
      }
    };
    pendingIndexDrain = retryPreparation()
      .then(async (recovered) => {
        if (recovered && (recovered.indexed > 0 || recovered.failed > 0)) {
          logger.info('Finished recovered indexing work', recovered);
        }
        while (modelRuntime && !startup.signal.aborted) {
          try {
            if (service.hasPendingIndexWork()) {
              await service.reindexPending(undefined, startup.signal);
            }
          } catch (error) {
            if (startup.signal.aborted) return;
            logger.warn('Pending indexing will retry', { error: String(error) });
          }
          await delay(5_000, undefined, { signal: startup.signal, ref: false });
        }
      })
      .catch((error: unknown) => {
        if (!startup.signal.aborted) {
          modelRuntime?.markFailed(error);
          logger.warn('Local model preparation or indexing remains pending', {
            error: String(error),
          });
        }
      });
  };
  let closing = false;
  const close = async (): Promise<void> => {
    if (closing) return;
    closing = true;
    startup.abort();
    try {
      await closeTransport();
      if (modelRuntime) await service.stopModels();
      await pendingIndexDrain;
    } finally {
      try {
        await service.close();
      } finally {
        await serverLease.release();
      }
    }
  };
  process.once('SIGINT', () => void close().finally(() => process.exit(0)));
  process.once('SIGTERM', () => void close().finally(() => process.exit(0)));
  process.once('beforeExit', () => void close());

  if (config.transport === 'http') {
    if (config.access.mode === 'fixed') {
      throw new Error('SIMPLE_MEMORY_ACCESS_MODE=fixed is only supported with stdio transport');
    }
    const http = await startHttpServer(config, service, authorization, logger);
    closeTransport = () => http.close();
    startPendingIndexDrain();
    return;
  }
  if (config.access.mode === 'oauth') {
    throw new Error('SIMPLE_MEMORY_ACCESS_MODE=oauth requires Streamable HTTP transport');
  }
  const accessContext = authorization.context();
  const stdio = serveStdio(() => buildMcpServer(service, authorization, accessContext), {
    legacy: 'serve',
    onerror: (error) => logger.error('MCP stdio request failed', { error: error.message }),
  });
  closeTransport = () => stdio.close();
  process.stdin.once('end', () => void close());
  logger.info('Simple Memory MCP listening on stdio');
  startPendingIndexDrain();
}

main().catch((error: unknown) => {
  process.stderr.write(`Simple Memory failed: ${String(error)}\n`);
  process.exitCode = 1;
});

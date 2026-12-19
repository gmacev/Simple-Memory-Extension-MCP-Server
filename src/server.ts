import { AuthorizationService } from './access/authorization.js';
import { createMemoryService } from './application/create-service.js';
import type { AppConfig } from './config.js';
import { Logger } from './logger.js';
import { managedModelRuntime } from './models/managed-runtime.js';
import {
  acquireDatabaseServerLease,
  withDatabaseMaintenance,
} from './operations/database-runtime.js';
import { prepareSqliteBinaries } from './storage/sqlite.js';

export async function startServer(config: AppConfig) {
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
  let pendingIndexDrain = Promise.resolve();
  const startPendingIndexDrain = (): void => {
    pendingIndexDrain = modelRuntime
      ? modelRuntime.run(service, startup.signal)
      : config.modelsEnabled
        ? service.runModelTasks(startup.signal)
        : service
            .reindexPending(startupIndexCutoff)
            .then((recovered) => {
              if (recovered.indexed || recovered.failed)
                logger.info('Finished recovered indexing work', recovered);
            })
            .catch((error: unknown) =>
              logger.warn('Indexing remains pending', { error: String(error) }),
            );
  };
  let closing = false;
  const close = async (): Promise<void> => {
    if (closing) return;
    closing = true;
    startup.abort();
    try {
      if (config.modelsEnabled) await service.stopModels();
      await pendingIndexDrain;
    } finally {
      try {
        await service.close();
      } finally {
        await serverLease.release();
      }
    }
  };
  return { service, authorization, logger, close, startPendingIndexDrain };
}

export async function serveHttp(config: AppConfig): Promise<void> {
  const { startHttpServer } = await import('./transports/http.js');
  const app = await startServer(config);
  const http = await startHttpServer(config, app.service, app.authorization, app.logger).catch(
    async (error) => {
      await app.close();
      throw error;
    },
  );
  const close = async () => {
    try {
      await http.close();
    } finally {
      await app.close();
    }
  };
  process.once('SIGINT', () => void close().finally(() => process.exit(0)));
  process.once('SIGTERM', () => void close().finally(() => process.exit(0)));
  process.once('beforeExit', () => void close());
  app.startPendingIndexDrain();
}

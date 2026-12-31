import type { AppConfig } from '../config.js';
import { Indexer } from '../indexing/indexer.js';
import { Logger } from '../logger.js';
import type { ManagedModelRuntime } from '../models/managed-runtime.js';
import { ModelClient } from '../models/model-client.js';
import {
  acquireDatabaseServerLease,
  withDatabaseMaintenance,
} from '../operations/database-runtime.js';
import { SearchEngine } from '../retrieval/search-engine.js';
import { MemoryStore } from '../storage/memory-store.js';
import { MemoryService } from './memory-service.js';

interface ServiceOptions {
  useSearchWorker?: boolean;
  forwardModelStderr?: boolean;
  modelRuntime?: ManagedModelRuntime | null;
}

export async function openMemoryService(config: AppConfig, options: ServiceOptions) {
  const lease = await acquireDatabaseServerLease(config.databasePath);
  try {
    const service = await withDatabaseMaintenance(config.databasePath, 'schema', () =>
      createMemoryService(config, options, lease.owner),
    );
    return {
      service,
      async close() {
        try {
          await service.close();
        } finally {
          await lease.release();
        }
      },
    };
  } catch (error) {
    await lease.release();
    throw error;
  }
}

export function createMemoryService(
  config: AppConfig,
  options: ServiceOptions = {},
  claimOwner: string | null = null,
): MemoryService {
  const logger = new Logger(config.logLevel);
  const store = new MemoryStore(config, logger, claimOwner, options.useSearchWorker);
  const runtime = options.modelRuntime ?? null;
  const models = new ModelClient(config, logger, options.forwardModelStderr ?? false, runtime);
  const indexer = new Indexer(config, store, models, logger, runtime);
  const search = new SearchEngine(config, store, models, logger, runtime);
  return new MemoryService(config, store, indexer, search, models, logger, runtime);
}

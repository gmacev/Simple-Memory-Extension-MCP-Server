import type { AppConfig } from '../config.js';
import { Indexer } from '../indexing/indexer.js';
import { Logger } from '../logger.js';
import type { ManagedModelRuntime } from '../models/managed-runtime.js';
import { ModelClient } from '../models/model-client.js';
import { SearchEngine } from '../retrieval/search-engine.js';
import { MemoryStore } from '../storage/memory-store.js';
import { MemoryService } from './memory-service.js';

export function createMemoryService(
  config: AppConfig,
  options: { forwardModelStderr?: boolean; modelRuntime?: ManagedModelRuntime | null } = {},
): MemoryService {
  const logger = new Logger(config.logLevel);
  const store = new MemoryStore(config, logger);
  const runtime = options.modelRuntime ?? null;
  const models = new ModelClient(config, logger, options.forwardModelStderr ?? false, runtime);
  const indexer = new Indexer(config, store, models, logger, runtime);
  const search = new SearchEngine(config, store, models, logger, runtime);
  return new MemoryService(config, store, indexer, search, models, logger, runtime);
}

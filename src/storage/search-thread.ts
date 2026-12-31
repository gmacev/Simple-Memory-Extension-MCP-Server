import { parentPort, workerData } from 'node:worker_threads';
import { SIMPLE_MEMORY_VERSION } from '../version.js';
import { CandidateQueries, type CandidateRequest } from './candidate-queries.js';
import type { ReaderOptions, ReaderReply } from './search-worker.js';
import { loadVectorExtension, openDatabase } from './sqlite.js';
import { SqliteSession } from './sqlite-session.js';

const port = parentPort;
if (!port) throw new Error('Expected a search worker');
const { databasePath, extension, version }: ReaderOptions = workerData;
// npx may have replaced this package since the host started.
if (version !== SIMPLE_MEMORY_VERSION) throw new Error('Search worker package version changed');
const database = openDatabase(databasePath, { readOnly: true });
database.exec('PRAGMA query_only=ON; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-2048');
let vectorAvailable = false;
if (extension) {
  try {
    loadVectorExtension(database, extension);
    vectorAvailable = true;
  } catch {
    // Text queries remain usable if the extension disappeared after host startup.
  }
} else database.enableLoadExtension(false);
const queries = new CandidateQueries(new SqliteSession(database, vectorAvailable));
port.postMessage('ready');

port.on('message', async (request: CandidateRequest | null) => {
  if (!request) {
    database.close();
    port.close();
    return;
  }
  let reply: ReaderReply;
  try {
    if (request.kind === 'semantic' && !vectorAvailable) {
      throw new Error('SQLite vector extension unavailable in search reader');
    }
    reply = { candidates: await queries.queryCandidates(request) };
  } catch (error) {
    reply = { error: error instanceof Error ? error.message : String(error) };
  }
  port.postMessage(reply);
});

import { Worker } from 'node:worker_threads';
import { SIMPLE_MEMORY_VERSION } from '../version.js';
import type { CandidateRequest, RankedSegment } from './candidate-queries.js';

export interface ReaderOptions {
  databasePath: string;
  extension: string | null;
  version: string;
}

export class SearchWorkerUnavailable extends Error {}

type CandidateResult = RankedSegment[] | null;
export type ReaderReply = { candidates: CandidateResult } | { error: string };
type Job = PromiseWithResolvers<CandidateResult> & { request: CandidateRequest };

const MAX_PENDING = 64;
const entry = new URL(
  import.meta.url.endsWith('.ts') ? './search-thread.ts' : './search-thread.js',
  import.meta.url,
);

export class SearchWorker {
  private worker: Worker | undefined;
  private readonly pending: Job[] = [];
  private closing: Promise<void> | undefined;

  public constructor(private readonly options: Omit<ReaderOptions, 'version'>) {}

  public async read(request: CandidateRequest): Promise<CandidateResult> {
    if (this.closing) throw new Error('Search reader is closed');
    if (this.pending.length >= MAX_PENDING) throw new Error('Search queue is full');
    const worker = this.worker ?? this.start();
    const job = { request, ...Promise.withResolvers<CandidateResult>() };
    this.pending.push(job);
    if (this.pending.length === 1) this.dispatch(worker);
    return job.promise;
  }

  // Keep the queue here so shutdown only waits for the one SQLite read in progress.
  private dispatch(worker: Worker): void {
    while (this.pending[0]) {
      try {
        worker.postMessage(this.pending[0].request);
        return;
      } catch (error) {
        this.pending.shift()?.reject(error);
      }
    }
  }

  private start(): Worker {
    const worker = new Worker(entry, {
      workerData: { ...this.options, version: SIMPLE_MEMORY_VERSION } satisfies ReaderOptions,
    });
    this.worker = worker;
    let ready = false;
    worker.on('message', (reply: ReaderReply | 'ready') => {
      if (reply === 'ready') {
        ready = true;
        return;
      }
      const job = this.pending.shift();
      if (!job) return;
      if ('error' in reply) job.reject(new Error(reply.error));
      else job.resolve(reply.candidates);
      this.dispatch(worker);
    });
    let failure: Error | undefined;
    worker.once('error', (error) => {
      failure = ready ? error : new SearchWorkerUnavailable(error.message, { cause: error });
    });
    worker.once('exit', (code) => {
      this.worker = undefined;
      this.rejectPending(failure ?? new Error(`Search reader exited with code ${code}`));
    });
    return worker;
  }

  private rejectPending(error: Error): void {
    for (const job of this.pending.splice(0)) job.reject(error);
  }

  public close(): Promise<void> {
    if (this.closing) return this.closing;
    const worker = this.worker;
    this.rejectPending(new Error('Search reader is closed'));
    this.closing = worker
      ? new Promise<void>((resolve) => {
          worker.once('exit', () => resolve());
          worker.postMessage(null);
        })
      : Promise.resolve();
    return this.closing;
  }
}

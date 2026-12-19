#!/usr/bin/env node
import { loadConfig } from './config.js';

async function main(): Promise<void> {
  const config = loadConfig();
  if (config.transport === 'http') {
    const { serveHttp } = await import('./server.js');
    return serveHttp(config);
  }
  const { bridgeStdio } = await import('./transports/stdio-bridge.js');
  return bridgeStdio(config);
}

main().catch((error: unknown) => {
  process.stderr.write(`Simple Memory failed: ${String(error)}\n`);
  process.exitCode = 1;
});

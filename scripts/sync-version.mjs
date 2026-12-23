import { readFileSync, writeFileSync } from 'node:fs';
import pkg from '../package.json' with { type: 'json' };
import lock from '../package-lock.json' with { type: 'json' };

if (lock.version !== pkg.version || lock.packages[''].version !== pkg.version) {
  throw new Error('package-lock.json version must match package.json');
}

const server = JSON.parse(readFileSync('server.json', 'utf8'));
const npmPackage = server.packages.find((entry) => entry.registryType === 'npm');
if (server.name !== pkg.mcpName || npmPackage?.identifier !== pkg.name) {
  throw new Error('server.json registry identity must match package.json');
}
if (server.version !== pkg.version || npmPackage.version !== pkg.version) {
  if (!process.argv.includes('--write')) throw new Error('Version mismatch in server.json');
  server.version = pkg.version;
  npmPackage.version = pkg.version;
  writeFileSync('server.json', `${JSON.stringify(server, null, 2)}\n`);
}

const projectVersion = /(name = "simple-memory-models"\r?\nversion = ")[^"]+"/;
for (const [file, pattern] of [
  ['python/pyproject.toml', projectVersion],
  ['python/uv.lock', projectVersion],
  ['python/src/simple_memory_models/__init__.py', /^(__version__ = ")[^"]+"/m],
]) {
  const source = readFileSync(file, 'utf8');
  if (!pattern.test(source)) throw new Error(`Missing version in ${file}`);
  const updated = source.replace(pattern, (_, prefix) => `${prefix}${pkg.version}"`);
  if (updated === source) continue;
  if (!process.argv.includes('--write')) throw new Error(`Version mismatch in ${file}`);
  writeFileSync(file, updated);
}

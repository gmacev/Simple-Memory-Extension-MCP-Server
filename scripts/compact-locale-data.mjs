import { readFile, writeFile } from 'node:fs/promises';

const file = new URL('../dist/retrieval/locale-date-data.json', import.meta.url);
const data = JSON.parse(await readFile(file, 'utf8'));
await writeFile(file, JSON.stringify(data));

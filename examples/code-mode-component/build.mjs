import { componentize } from '@bytecodealliance/componentize-js';
import { componentWit } from '@bytecodealliance/jco';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';

const [sourcePath, witPath, output] = process.argv.slice(2);
if (!sourcePath || !witPath || !output) throw new Error('Expected source, WIT and output paths');
const { component } = await componentize({
  sourcePath,
  witWorld: await readFile(witPath, 'utf8'),
  worldName: 'backend-resumable',
  disableFeatures: ['stdio', 'random', 'clocks', 'http', 'fetch-event'],
  env: {},
});
const world = await componentWit(component);
const imports = [...world.matchAll(/^\s*import (.+);$/gm)].map((match) => match[1]);
if (imports.length !== 1 || imports[0] !== 'ruza:js-code-mode/tools@0.1.0') {
  throw new Error(`Unexpected component imports: ${JSON.stringify(imports)}`);
}
await mkdir(dirname(resolve(output)), { recursive: true });
await writeFile(output, component);
console.log(`Built ${output} (${component.length} bytes)`);

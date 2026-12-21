import { cp, mkdir, rm } from 'fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';

const root = path.dirname(fileURLToPath(import.meta.url));
if (!process.env.ESBUILD_BINARY_PATH) process.env.ESBUILD_BINARY_PATH = path.join(root, 'node_modules/esbuild/bin/esbuild');
const { build } = await import('esbuild');
const output = path.join(root, 'dist');
await rm(output, { recursive: true, force: true });
await mkdir(output, { recursive: true });
await build({
  entryPoints: [path.join(root, 'src/main.cjs')],
  outfile: path.join(output, 'main.js'),
  bundle: true,
  platform: 'node',
  target: 'node12',
  format: 'cjs',
  packages: 'bundle',
  sourcemap: false,
  minify: false
});
await cp(path.join(root, 'src/core.cjs'), path.join(output, 'core.cjs'));
await cp(path.join(root, 'src/group-chat.cjs'), path.join(output, 'group-chat.cjs'));
await cp(path.join(root, 'src/checkpoints.cjs'), path.join(output, 'checkpoints.cjs'));
await cp(path.join(root, 'src/model-pool.cjs'), path.join(output, 'model-pool.cjs'));
await mkdir(path.join(output, 'pages'), { recursive: true });
await cp(path.join(root, 'src/config.html'), path.join(output, 'pages/config.html'));
await cp(path.join(root, 'agents'), path.join(output, 'agents'), { recursive: true });
console.log('Built dist/main.js and copied role prompts');

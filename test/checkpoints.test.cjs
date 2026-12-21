'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const checkpointWorkspace = fs.mkdtempSync(path.join(os.tmpdir(), 'local-teamwork-checkpoint-'));
process.env.AICODE_WORKSPACE = checkpointWorkspace;
const { safeId, workspaceRoot, saveCheckpoint, loadCheckpoint, boundedState, validCheckpointPath } = require('../src/checkpoints.cjs');

async function main() {
  assert.match(safeId('session:one'), /^session_one-[0-9a-f]{16}$/);
  assert.equal(workspaceRoot('~/workspace/project'), '~/workspace/project/.aicode/teamwork');
  assert.equal(workspaceRoot('../outside'), '');
  assert.equal(workspaceRoot('/tmp/../outside'), '');
  assert.equal(workspaceRoot('/tmp/project'), '/tmp/project/.aicode/teamwork');
  assert.throws(() => boundedState({ value: 'x'.repeat(600 * 1024) }), /512 KiB/);
  const root = '/tmp/project/.aicode/teamwork';
  assert.equal(validCheckpointPath(root, `${root}/checkpoints/a.json`), true);
  assert.equal(validCheckpointPath(root, `${root}/checkpoints/a/b.json`), false);
  assert.equal(validCheckpointPath(root, `${root}/other.json`), false);
  const files = new Map();
  const calls = [];
  const hostCall = async (method, args) => {
    calls.push({ method, args });
    if (method === 'host.fs.read') return files.has(args.path) ? { content: files.get(args.path) } : null;
    if (method === 'host.fs.write') { files.set(args.path, args.content); return { ok: true }; }
    if (method === 'host.fs.mkdir') return { ok: true };
    throw new Error(method);
  };
  const result = await saveCheckpoint(hostCall, checkpointWorkspace, 'session:one', { status: 'paused', tasks: [], turnId: 'turn-1' });
  assert.equal(result.persisted, true);
  assert.equal(result.storage, 'native-fs');
  assert.equal(files.size, 0);
  assert(fs.existsSync(path.join(checkpointWorkspace, '.aicode/teamwork/index.json')));
  assert(fs.existsSync(path.join(checkpointWorkspace, '.aicode/teamwork/index.md')));
  const loaded = await loadCheckpoint(hostCall, checkpointWorkspace, 'session:one');
  assert.equal(loaded.status, 'paused');

  const slowFiles = new Map();
  let activeWrites = 0;
  let maxActiveWrites = 0;
  const slowHost = async (method, args) => {
    if (method === 'host.fs.read') return slowFiles.has(args.path) ? { content: slowFiles.get(args.path) } : null;
    if (method === 'host.fs.mkdir') return { ok: true };
    if (method === 'host.fs.write') {
      activeWrites += 1; maxActiveWrites = Math.max(maxActiveWrites, activeWrites);
      await new Promise(resolve => setTimeout(resolve, 2));
      slowFiles.set(args.path, args.content);
      activeWrites -= 1;
      return { ok: true };
    }
    throw new Error(method);
  };
  const concurrent = await Promise.all([
    saveCheckpoint(slowHost, '/tmp/project', 'one', { status: 'running', turnId: 'one', checkpointRevision: 1 }),
    saveCheckpoint(slowHost, '/tmp/project', 'two', { status: 'running', turnId: 'two', checkpointRevision: 1 }),
    saveCheckpoint(slowHost, '/tmp/project', 'one', { status: 'paused', turnId: 'one', checkpointRevision: 2 })
  ]);
  assert(concurrent.every(item => item.persisted));
  assert.equal(maxActiveWrites, 1);
  const index = JSON.parse(slowFiles.get('/tmp/project/.aicode/teamwork/index.json'));
  assert.equal(Object.keys(index).length, 2);
  console.log('PASS checkpoint bounded-state, path validation, serialized persistence, and reload');
}
main().catch(error => { console.error(error.stack || error); process.exitCode = 1; });

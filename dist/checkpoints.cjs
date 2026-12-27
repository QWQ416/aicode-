'use strict';

const crypto = require('node:crypto');
const fs = require('node:fs').promises;
const path = require('node:path');

let checkpointSequence = 0;
const checkpointQueues = new Map();

function safeId(value, max = 96) {
  const raw = String(value || '');
  const digest = crypto.createHash('sha256').update(raw).digest('hex').slice(0, 16);
  const prefix = raw.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, Math.max(1, max - 17));
  return `${prefix || 'key'}-${digest}`;
}

function workspaceRoot(workspacePath) {
  const value = String(workspacePath || '').trim().replace(/\/+$/, '');
  if (!value || value.includes('\0') || /(^|[\\/])\.\.?([\\/]|$)/.test(value)) return '';
  return `${value}/.aicode/teamwork`;
}

function nativeWorkspaceEnabled(workspacePath) {
  const configuredWorkspace = process.env.AICODE_WORKSPACE ? path.resolve(process.env.AICODE_WORKSPACE) : '';
  if (!configuredWorkspace) return false;
  const candidate = path.resolve(String(workspacePath || ''));
  return candidate === configuredWorkspace || candidate.startsWith(`${configuredWorkspace}${path.sep}`);
}

function boundedState(state) {
  const text = JSON.stringify(state);
  if (Buffer.byteLength(text, 'utf8') > 512 * 1024) throw new Error('checkpoint exceeds 512 KiB');
  return text;
}

function validCheckpointPath(root, value) {
  if (typeof value !== 'string') return false;
  const prefix = `${root}/checkpoints/`;
  const relative = value.startsWith(prefix) ? value.slice(prefix.length) : '';
  return Boolean(relative) && !relative.includes('/') && !relative.includes('\\') && !relative.includes('..');
}

function enqueueCheckpoint(root, operation) {
  const previous = checkpointQueues.get(root) || Promise.resolve();
  const next = previous.catch(() => {}).then(operation);
  checkpointQueues.set(root, next);
  next.finally(() => {
    if (checkpointQueues.get(root) === next) checkpointQueues.delete(root);
  }).catch(() => {});
  return next;
}

async function nativeRead(filePath) {
  try { return await fs.readFile(filePath, 'utf8'); }
  catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw error;
  }
}

async function nativeWrite(filePath, content) {
  const directory = path.dirname(filePath);
  const temporary = `${filePath}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
  await fs.mkdir(directory, { recursive: true });
  try {
    await fs.writeFile(temporary, content, 'utf8');
    await fs.rename(temporary, filePath);
  } catch (error) {
    await fs.unlink(temporary).catch(() => {});
    throw error;
  }
}

async function hasNativeState(root) {
  return Boolean(await nativeRead(path.join(root, 'index.json')) || await nativeRead(path.join(root, 'index.md')));
}

async function resolveStorageRoot(workspacePath) {
  const primary = workspaceRoot(workspacePath);
  if (!primary) return '';
  if (!nativeWorkspaceEnabled(workspacePath)) return primary;
  if (await hasNativeState(primary)) return primary;
  const configuredWorkspace = process.env.AICODE_WORKSPACE ? path.resolve(process.env.AICODE_WORKSPACE) : '';
  const legacy = configuredWorkspace ? workspaceRoot(configuredWorkspace) : '';
  if (legacy && legacy !== primary && await hasNativeState(legacy)) return legacy;
  return primary;
}

function checkpointPaths(root, key, checkpointId) {
  return {
    indexPath: path.join(root, 'index.json'),
    indexPrevPath: path.join(root, 'index.prev.json'),
    markdownIndexPath: path.join(root, 'index.md'),
    checkpointPath: path.join(root, 'checkpoints', `${checkpointId}.json`),
    markdownCheckpointPath: path.join(root, 'checkpoints', `${checkpointId}.md`)
  };
}

function markdownState(state, checkpointId, jsonPath) {
  const tasks = Array.isArray(state.tasks) ? state.tasks : [];
  const lines = [
    '---',
    `checkpoint_id: ${checkpointId}`,
    `status: ${state.status || ''}`,
    `active_object: ${state.activeObject || state.goal || ''}`,
    `next_action: ${state.nextAction || ''}`,
    `updated_at: ${new Date().toISOString()}`,
    '---',
    '',
    `# local.teamwork checkpoint ${checkpointId}`,
    '',
    `- status: ${state.status || ''}`,
    `- goal: ${state.goal || ''}`,
    `- next_action: ${state.nextAction || ''}`,
    `- json_state: ${jsonPath}`,
    '',
    '## Tasks',
    ...tasks.map(task => `- ${task.id || ''} | ${task.role || ''} | ${task.status || ''} | ${task.title || ''} | ${task.error || ''}`),
    '',
    '<!-- local.teamwork.state-json',
    JSON.stringify({ ...state, checkpointId }),
    '-->'
  ];
  return lines.join('\n') + '\n';
}

function markdownIndex(root, checkpointPath, state) {
  return [
    '# 团队任务检查点索引',
    '',
    `- project: local.teamwork`,
    `  checkpoint: ${checkpointPath}`,
    `  active_object: ${state.activeObject || state.goal || ''}`,
    `  status: ${state.status || ''}`,
    `  next_action: ${state.nextAction || ''}`,
    `  updated_at: ${new Date().toISOString()}`,
    ''
  ].join('\n');
}

function extractMarkdownState(text) {
  const source = String(text || '');
  const embedded = source.match(/<!-- local\.teamwork\.state-json\s*\n([\s\S]*?)\n-->/);
  if (embedded) {
    try {
      const state = JSON.parse(embedded[1]);
      if (state && typeof state === 'object' && !Array.isArray(state)) return state;
    } catch {}
  }
  const state = { schemaVersion: 1 };
  const header = source.match(/^---\n([\s\S]*?)\n---/);
  for (const line of header?.[1]?.split('\n') || []) {
    const match = line.match(/^([^:]+):\s*(.*)$/);
    if (match) state[match[1].trim()] = match[2].trim();
  }
  const tasks = [];
  for (const line of source.split('\n')) {
    const pipe = line.match(/^[-*]\s+([^|]+)\|\s*([^|]+)\|\s*([^|]+)\|\s*([^|]+)\|\s*(.*)$/);
    if (pipe && !pipe[1].includes('project:')) {
      tasks.push({ id: pipe[1].trim(), role: pipe[2].trim(), status: pipe[3].trim(), title: pipe[4].trim(), instruction: pipe[4].trim(), acceptance: '状态已记录', error: pipe[5].trim(), dependsOn: [], writeScope: [], attempt: 0 });
      continue;
    }
    const legacy = line.match(/^[-*]\s+([^\s]+)\s+(.+?)\s+(pending|in_progress|completed|blocked|cancelled)(?:\s+(.*))?$/);
    if (legacy) {
      const title = legacy[2].trim();
      const owner = title.match(/local\.teamwork:([A-Za-z-]+)/i)?.[1]?.toLowerCase() || '';
      const role = owner === 'researcher' || /诊断|调查|日志|定位/.test(title) ? 'researcher'
        : owner === 'validator' || /验证|验收|回归|测试|包验收/.test(title) ? 'validator'
          : owner === 'implementer' || /修复|实现|修改/.test(title) ? 'implementer'
            : owner === 'reviewer' || /审查|复核/.test(title) ? 'reviewer' : 'integrator';
      const status = legacy[3];
      tasks.push({
        id: legacy[1].trim(), role, status, title: title.replace(/\s+local\.teamwork:[A-Za-z-]+/i, '').trim(),
        instruction: title, acceptance: '已有检查点状态已记录', error: legacy[4] || '', dependsOn: [],
        writeScope: role === 'implementer' ? ['.'] : [], attempt: status === 'completed' ? 1 : 0
      });
    }
  }
  if (tasks.length) state.tasks = tasks;
  const pending = tasks.some(task => ['pending', 'ready', 'in_progress'].includes(task.status));
  const blocked = tasks.some(task => task.status === 'blocked');
  state.status = state.status || (blocked ? 'blocked' : pending ? 'paused' : tasks.length ? 'completed' : '');
  state.goal = state.goal || state.active_object || '';
  state.nextAction = state.nextAction || state.next_executable_action || '';
  state.finalizationPending = false;
  if (state.status || tasks.length) return state;
  return null;
}

async function nativeSaveCheckpoint(root, key, checkpointId, payload, state) {
  const { indexPath, indexPrevPath, markdownIndexPath, checkpointPath, markdownCheckpointPath } = checkpointPaths(root, key, checkpointId);
  let index = {};
  const oldIndex = await nativeRead(indexPath);
  if (oldIndex) {
    try {
      const parsed = JSON.parse(oldIndex);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) index = parsed;
    } catch { index = {}; }
    await nativeWrite(indexPrevPath, JSON.stringify(index));
    const previousRecord = index[key];
    if (validCheckpointPath(root, previousRecord?.path)) {
      const previousState = await nativeRead(previousRecord.path);
      if (previousState) await nativeWrite(`${checkpointPath}.prev.json`, previousState);
    }
  }
  await nativeWrite(checkpointPath, payload);
  const readback = await nativeRead(checkpointPath);
  if (readback !== payload) throw new Error('checkpoint readback mismatch');
  await nativeWrite(markdownCheckpointPath, markdownState(state, checkpointId, checkpointPath));
  index[key] = { path: checkpointPath, markdownPath: markdownCheckpointPath, updatedAt: new Date().toISOString(), turnId: state.turnId || '' };
  await nativeWrite(indexPath, JSON.stringify(index));
  await nativeWrite(markdownIndexPath, markdownIndex(root, markdownCheckpointPath, state));
  return { persisted: true, path: checkpointPath, markdownPath: markdownCheckpointPath, storage: 'native-fs' };
}

async function hostSaveCheckpoint(hostCall, root, key, checkpointId, payload, state) {
  const checkpointPath = `${root}/checkpoints/${checkpointId}.json`;
  const indexPath = `${root}/index.json`;
  const indexPrevPath = `${root}/index.prev.json`;
  await hostCall('host.fs.mkdir', { path: root });
  await hostCall('host.fs.mkdir', { path: `${root}/checkpoints` });
  let index = {};
  const oldIndex = await hostCall('host.fs.read', { path: indexPath }).catch(() => null);
  if (oldIndex?.content) {
    try {
      const parsed = JSON.parse(oldIndex.content);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) index = parsed;
    } catch { index = {}; }
    await hostCall('host.fs.write', { path: indexPrevPath, content: JSON.stringify(index) });
    const previousRecord = index[key];
    if (validCheckpointPath(root, previousRecord?.path)) {
      const previousState = await hostCall('host.fs.read', { path: previousRecord.path }).catch(() => null);
      if (previousState?.content) await hostCall('host.fs.write', { path: `${checkpointPath}.prev.json`, content: previousState.content });
    }
  }
  await hostCall('host.fs.write', { path: checkpointPath, content: payload });
  const readback = await hostCall('host.fs.read', { path: checkpointPath });
  if (readback?.content !== payload) throw new Error('checkpoint readback mismatch');
  index[key] = { path: checkpointPath, updatedAt: new Date().toISOString(), turnId: state.turnId || '' };
  await hostCall('host.fs.write', { path: indexPath, content: JSON.stringify(index) });
  return { persisted: true, path: checkpointPath, storage: 'host-fs' };
}

async function saveCheckpointNow(hostCall, workspacePath, root, sessionId, state) {
  try {
    const key = safeId(sessionId);
    const revision = Number(state.checkpointRevision) > 0 ? Number(state.checkpointRevision) : 1;
    const nonce = `${Date.now()}-${++checkpointSequence}-${crypto.randomBytes(3).toString('hex')}`;
    const checkpointId = `${key}-${safeId(state.turnId || Date.now())}-r${revision}-${nonce}`;
    const payload = boundedState({ ...state, checkpointId, updatedAt: new Date().toISOString() });
    if (nativeWorkspaceEnabled(workspacePath)) {
      try { return await nativeSaveCheckpoint(root, key, checkpointId, payload, state); }
      catch (nativeError) {
        try { return await hostSaveCheckpoint(hostCall, root, key, checkpointId, payload, state); }
        catch (hostError) { throw new Error(`native checkpoint failed: ${nativeError.message}; host fallback failed: ${hostError.message}`); }
      }
    }
    return await hostSaveCheckpoint(hostCall, root, key, checkpointId, payload, state);
  } catch (error) {
    return { persisted: false, reason: String(error.message || error), storage: nativeWorkspaceEnabled(workspacePath) ? 'native-fs' : 'host-fs' };
  }
}

async function saveCheckpoint(hostCall, workspacePath, sessionId, state) {
  const root = await resolveStorageRoot(workspacePath);
  if (!root || typeof hostCall !== 'function' || !sessionId || !state) return { persisted: false, reason: 'missing workspace or state' };
  return enqueueCheckpoint(root, () => saveCheckpointNow(hostCall, workspacePath, root, sessionId, state));
}

async function nativeLoadCheckpoint(root, sessionId) {
  const indexText = await nativeRead(path.join(root, 'index.json'));
  if (indexText) {
    try {
      const index = JSON.parse(indexText);
      if (index && typeof index === 'object' && !Array.isArray(index)) {
        const record = index[safeId(sessionId)];
        if (validCheckpointPath(root, record?.path)) {
          const content = await nativeRead(record.path);
          if (content) {
            try { return JSON.parse(content); } catch {}
          }
        }
      }
    } catch {}
  }
  const markdownIndex = await nativeRead(path.join(root, 'index.md'));
  const match = markdownIndex?.match(/checkpoint:\s*(.+)/);
  const prefix = safeId(sessionId) + '-';
  if (match && path.dirname(match[1].trim()) === path.join(root, 'checkpoints') && path.basename(match[1].trim()).startsWith(prefix)) {
    const markdownPath = match[1].trim();
    try {
      const state = extractMarkdownState(await nativeRead(markdownPath));
      if (state) return state;
    } catch {}
  }
  const checkpointDirectory = path.join(root, 'checkpoints');
  try {
    const names = (await fs.readdir(checkpointDirectory)).filter(name => name.startsWith(prefix) && name.endsWith('.md')).sort().reverse();
    for (const name of names) {
      const state = extractMarkdownState(await nativeRead(path.join(checkpointDirectory, name)));
      if (state) return state;
    }
  } catch {}
  return null;
}

async function hostLoadCheckpoint(hostCall, root, sessionId) {
  const indexResult = await hostCall('host.fs.read', { path: `${root}/index.json` }).catch(() => null);
  if (!indexResult?.content) return null;
  let index;
  try { index = JSON.parse(indexResult.content); } catch { return null; }
  if (!index || typeof index !== 'object' || Array.isArray(index)) return null;
  const record = index[safeId(sessionId)];
  if (!validCheckpointPath(root, record?.path)) return null;
  const result = await hostCall('host.fs.read', { path: record.path }).catch(() => null);
  if (!result?.content) return null;
  try { return JSON.parse(result.content); } catch { return null; }
}

async function loadCheckpoint(hostCall, workspacePath, sessionId) {
  const root = await resolveStorageRoot(workspacePath);
  if (!root || typeof hostCall !== 'function' || !sessionId) return null;
  const pending = checkpointQueues.get(root);
  if (pending) await pending.catch(() => {});
  if (nativeWorkspaceEnabled(workspacePath)) {
    try { return await nativeLoadCheckpoint(root, sessionId); }
    catch { return hostLoadCheckpoint(hostCall, root, sessionId); }
  }
  return hostLoadCheckpoint(hostCall, root, sessionId);
}

module.exports = { safeId, workspaceRoot, saveCheckpoint, loadCheckpoint, boundedState, validCheckpointPath, nativeWorkspaceEnabled };
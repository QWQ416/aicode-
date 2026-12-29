'use strict';

const fs = require('node:fs').promises;
const os = require('node:os');
const path = require('node:path');

const CONFIG_PATH = 'data://model-pool.json';
const HEALTH_PATH = 'data://model-health.json';
const LEGACY_CONFIG_PATH = 'data://teamwork/model-pool.json';
const LEGACY_HEALTH_PATH = 'data://teamwork/model-health.json';
const DATA_DIR = process.env.AICODE_DATA_DIR || path.join(os.homedir(), '.aicode', 'plugins', 'data', 'local.teamwork');
const CONFIG_FILE = path.join(DATA_DIR, 'model-pool.json');
const HEALTH_FILE = path.join(DATA_DIR, 'model-health.json');
const LEGACY_CONFIG_FILE = path.join(DATA_DIR, 'teamwork', 'model-pool.json');
const LEGACY_HEALTH_FILE = path.join(DATA_DIR, 'teamwork', 'model-health.json');
const DEFAULT_CHAT_MAX_ROUNDS = 8;
const ROLES = ['coordinator', 'researcher', 'implementer', 'validator', 'reviewer', 'integrator', 'diagnostician', 'handoff', 'retrospective'];
const ROLE_REQUIREMENTS = Object.freeze({
  coordinator: { minContext: 32000, tools: true, vision: false, reasoning: true },
  researcher: { minContext: 16000, tools: true, vision: false, reasoning: false },
  implementer: { minContext: 16000, tools: true, vision: false, reasoning: true },
  validator: { minContext: 8000, tools: true, vision: false, reasoning: false },
  reviewer: { minContext: 24000, tools: true, vision: false, reasoning: true },
  integrator: { minContext: 32000, tools: false, vision: false, reasoning: true },
  diagnostician: { minContext: 16000, tools: true, vision: false, reasoning: true },
  handoff: { minContext: 8000, tools: false, vision: false, reasoning: false },
  retrospective: { minContext: 16000, tools: false, vision: false, reasoning: true }
});

const poolWriteQueues = new Map();

function finiteNumber(value, fallback = 0) {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

function normalizedString(value, max) {
  return typeof value === 'string' ? value.trim().slice(0, max) : '';
}

function normalizeAssignment(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  return {
    providerId: normalizedString(value.providerId, 200),
    model: normalizedString(value.model, 300),
    failedModels: Array.isArray(value.failedModels)
      ? [...new Set(value.failedModels.filter(item => typeof item === 'string').map(item => item.slice(0, 500)))].slice(0, 16)
      : []
  };
}

function normalizePool(raw) {
  const source = raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {};
  const entries = Array.isArray(source.modelPool) ? source.modelPool : [];
  const modelPool = entries.filter(entry => entry && typeof entry === 'object' && !Array.isArray(entry)).map(entry => {
    const providerId = normalizedString(entry.providerId, 200);
    const model = normalizedString(entry.model, 300);
    const roles = Array.isArray(entry.roles)
      ? [...new Set(entry.roles.filter(role => typeof role === 'string' && ROLES.includes(role)))]
      : [];
    return {
      id: `${providerId}:${model}`,
      providerId,
      model,
      enabled: entry.enabled !== false,
      priority: Math.max(0, Math.min(1000, Math.floor(finiteNumber(entry.priority, 0)))),
      roles,
      cooldownUntil: Math.max(0, finiteNumber(entry.cooldownUntil, 0)),
      failures: Math.max(0, Math.floor(finiteNumber(entry.failures, 0))),
      contextTokens: Math.max(0, finiteNumber(entry.contextTokens, 0)),
      supportsTools: entry.supportsTools === true,
      supportsVision: entry.supportsVision === true,
      supportsReasoning: entry.supportsReasoning === true,
      displayName: normalizedString(entry.displayName, 200)
    };
  }).filter(entry => entry.providerId && entry.model);
  const merged = modelPool.reduce((map, entry) => {
    const existing = map.get(entry.id);
    if (!existing) map.set(entry.id, entry);
    else {
      existing.roles = [...new Set([...existing.roles, ...entry.roles])];
      existing.priority = Math.max(existing.priority, entry.priority);
      existing.enabled = existing.enabled || entry.enabled;
      existing.failures = Math.max(existing.failures, entry.failures);
      existing.cooldownUntil = Math.max(existing.cooldownUntil, entry.cooldownUntil);
      existing.contextTokens = Math.max(existing.contextTokens, entry.contextTokens);
      existing.supportsTools = existing.supportsTools || entry.supportsTools;
      existing.supportsVision = existing.supportsVision || entry.supportsVision;
      existing.supportsReasoning = existing.supportsReasoning || entry.supportsReasoning;
      if (!existing.displayName) existing.displayName = entry.displayName;
    }
    return map;
  }, new Map());
  const assignments = {};
  if (source.assignments && typeof source.assignments === 'object' && !Array.isArray(source.assignments)) {
    for (const role of ROLES) {
      const assignment = normalizeAssignment(source.assignments[role]);
      if (assignment) assignments[role] = assignment;
    }
  }
  const maxSwitches = finiteNumber(source.maxModelSwitches, 2);
  const chatMaxRounds = finiteNumber(source.chatMaxRounds, DEFAULT_CHAT_MAX_ROUNDS);
  const normalizedChatMaxRounds = Math.floor(chatMaxRounds);
  return {
    modelPool: [...merged.values()].slice(0, 64),
    fallbackEnabled: source.fallbackEnabled !== false,
    maxModelSwitches: Math.max(0, Math.min(5, Math.floor(maxSwitches))),
    teamChatEnabled: source.teamChatEnabled !== false,
    preChatEnabled: source.preChatEnabled !== false,
    chatMaxRounds: normalizedChatMaxRounds === 0
      ? 0
      : Math.max(2, Math.min(10000, normalizedChatMaxRounds)),
    assignments,
    updatedAt: normalizedString(source.updatedAt, 64)
  };
}

async function readJsonFile(filePath) {
  try {
    const value = JSON.parse(await fs.readFile(filePath, 'utf8'));
    return value && typeof value === 'object' && !Array.isArray(value) ? value : null;
  } catch { return null; }
}

async function writeJsonFile(filePath, value) {
  const content = JSON.stringify(value);
  const tempPath = `${filePath}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  try {
    await fs.writeFile(tempPath, content, 'utf8');
    await fs.rename(tempPath, filePath);
  } catch (error) {
    await fs.unlink(tempPath).catch(() => {});
    throw error;
  }
}

async function loadPool(hostCall) {
  const [currentConfig, legacyConfig, currentHealth, legacyHealth] = await Promise.all([
    readJsonFile(CONFIG_FILE), readJsonFile(LEGACY_CONFIG_FILE),
    readJsonFile(HEALTH_FILE), readJsonFile(LEGACY_HEALTH_FILE)
  ]);
  const raw = currentConfig || legacyConfig;
  const health = currentHealth || legacyHealth;
  const pool = normalizePool(raw || {});
  for (const entry of pool.modelPool) {
    const status = health?.[entry.id];
    if (!status || typeof status !== 'object') continue;
    entry.failures = Math.max(entry.failures, Math.floor(finiteNumber(status.failures, 0)));
    entry.cooldownUntil = Math.max(entry.cooldownUntil, finiteNumber(status.cooldownUntil, 0));
  }
  return pool;
}

function enqueuePoolWrite(hostCall, operation) {
  const previous = poolWriteQueues.get(hostCall) || Promise.resolve();
  const next = previous.catch(() => {}).then(operation);
  poolWriteQueues.set(hostCall, next);
  next.finally(() => {
    if (poolWriteQueues.get(hostCall) === next) poolWriteQueues.delete(hostCall);
  }).catch(() => {});
  return next;
}

async function savePool(hostCall, pool) {
  const normalized = normalizePool({ ...pool, updatedAt: new Date().toISOString() });
  const config = normalizePool({ ...normalized, modelPool: normalized.modelPool.map(entry => ({ ...entry, failures: 0, cooldownUntil: 0 })) });
  return enqueuePoolWrite(hostCall, async () => {
    await writeJsonFile(CONFIG_FILE, config);
    return normalized;
  });
}

async function recordModelHealth(hostCall, assignment, success = false) {
  const id = `${assignment.providerId}:${assignment.model}`;
  return enqueuePoolWrite(hostCall, async () => {
    const health = await readJsonFile(HEALTH_FILE) || {};
    const current = health[id] && typeof health[id] === 'object' ? health[id] : {};
    const failures = Math.max(0, Math.floor(finiteNumber(current.failures, 0)) + (success ? -1 : 1));
    health[id] = { failures, cooldownUntil: success || !failures ? 0 : Date.now() + Math.min(120000, 5000 * failures), updatedAt: new Date().toISOString() };
    await writeJsonFile(HEALTH_FILE, health);
    return health[id];
  });
}

function roleScore(role, candidate, model, now = Date.now(), options = {}) {
  const req = ROLE_REQUIREMENTS[role] || ROLE_REQUIREMENTS.integrator;
  if (!model || typeof model !== 'object') return -Infinity;
  if (options.requiresVision && !model.supportsVision) return -Infinity;
  if (!candidate.enabled || candidate.cooldownUntil > now) return -Infinity;
  if (!options.pinModel && candidate.roles.length && !candidate.roles.includes(role)) return -Infinity;
  if (options.requiresTools !== false && req.tools && !model.supportsTools) return -Infinity;
  if (options.providerId && candidate.providerId !== options.providerId) return -Infinity;
  if (options.model && candidate.model !== options.model) return -Infinity;
  if ((req.vision || options.requiresVision) && !model.supportsVision) return -Infinity;
  if (Number.isFinite(model.contextTokens) && model.contextTokens < req.minContext) return -Infinity;
  let score = candidate.priority;
  if (candidate.roles.includes(role)) score += 40;
  if (req.reasoning && model.supportsReasoning) score += 25;
  if ((req.vision || options.requiresVision) && model.supportsVision) score += 20;
  if (Number.isFinite(model.contextTokens) && model.contextTokens >= req.minContext * 2) score += 15;
  score -= Math.min(40, candidate.failures * 10);
  return score;
}

function catalogKey(providerId, modelId) { return `${providerId}:${modelId}`; }

function candidatesForRole(role, pool, catalog, now = Date.now(), options = {}) {
  const models = new Map((Array.isArray(catalog) ? catalog : [])
    .filter(item => item && typeof item === 'object' && typeof item.providerId === 'string' && typeof item.id === 'string')
    .map(item => [catalogKey(item.providerId, item.id), item]));
  return pool.modelPool.map(entry => {
    const model = models.get(catalogKey(entry.providerId, entry.model));
    return model ? { entry, model, score: roleScore(role, entry, model, now, options) } : null;
  }).filter(item => item && Number.isFinite(item.score)).sort((a, b) => b.score - a.score);
}

function chooseModel(role, pool, catalog, previous, now = Date.now(), options = {}) {
  const failed = new Set(Array.isArray(previous?.failedModels) ? previous.failedModels.filter(item => typeof item === 'string') : []);
  const maxSwitches = pool.fallbackEnabled === false ? 0 : pool.maxModelSwitches;
  const excluded = new Set(Array.isArray(options.excludeModels) ? options.excludeModels.filter(item => typeof item === 'string') : []);
  const candidates = failed.size > maxSwitches ? [] : candidatesForRole(role, pool, catalog, now, options)
    .filter(item => !failed.has(`${item.entry.providerId}:${item.entry.model}`) && !excluded.has(`${item.entry.providerId}:${item.entry.model}`));
  const priorKey = previous && typeof previous === 'object' ? `${previous.providerId}:${previous.model}` : '';
  const prior = previous && !failed.has(priorKey) ? candidates.find(item => `${item.entry.providerId}:${item.entry.model}` === priorKey) : null;
  const selected = prior || candidates[0];
  if (!selected) {
    const pinned = Boolean(options.pinModel && (options.providerId || options.model));
    const target = [options.providerId, options.model].filter(Boolean).join(':');
    throw Object.assign(new Error(pinned
      ? `模型池中没有可用的指定模型：${target}`
      : `模型池中没有满足 ${role} 角色要求的模型`), { code: pinned ? 'MODEL_SELECTION_UNAVAILABLE' : 'MODEL_POOL_EMPTY' });
  }
  return {
    providerId: selected.entry.providerId,
    model: selected.entry.model,
    score: selected.score,
    role,
    candidates: candidates.slice(0, 5).map(item => ({ providerId: item.entry.providerId, model: item.entry.model, score: item.score })),
    reason: [`priority=${selected.entry.priority}`, selected.entry.roles.includes(role) ? 'roleMatched' : 'capabilityMatched'],
    failedModels: [...failed]
  };
}

function markFailure(pool, assignment) {
  pool = normalizePool(pool);
  const entry = pool.modelPool.find(item => item.providerId === assignment.providerId && item.model === assignment.model);
  if (entry) { entry.failures += 1; entry.cooldownUntil = Date.now() + Math.min(120000, 5000 * entry.failures); }
  return pool;
}

function markSuccess(pool, assignment) {
  pool = normalizePool(pool);
  const entry = pool.modelPool.find(item => item.providerId === assignment.providerId && item.model === assignment.model);
  if (entry) { entry.failures = Math.max(0, entry.failures - 1); entry.cooldownUntil = 0; }
  return pool;
}

module.exports = { CONFIG_PATH, HEALTH_PATH, LEGACY_CONFIG_PATH, LEGACY_HEALTH_PATH, DATA_DIR, CONFIG_FILE, HEALTH_FILE, LEGACY_CONFIG_FILE, LEGACY_HEALTH_FILE, DEFAULT_CHAT_MAX_ROUNDS, ROLES, ROLE_REQUIREMENTS, catalogKey, normalizePool, loadPool, savePool, recordModelHealth, candidatesForRole, chooseModel, markFailure, markSuccess };

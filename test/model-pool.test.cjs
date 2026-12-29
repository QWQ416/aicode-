'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'local-teamwork-model-pool-'));
process.env.AICODE_DATA_DIR = dataDir;
const { CONFIG_PATH, HEALTH_PATH, LEGACY_CONFIG_PATH, LEGACY_HEALTH_PATH, DATA_DIR, CONFIG_FILE, HEALTH_FILE, LEGACY_CONFIG_FILE, LEGACY_HEALTH_FILE, normalizePool, candidatesForRole, chooseModel, loadPool, savePool, recordModelHealth } = require('../src/model-pool.cjs');

const catalog = [
  { providerId: 'p1', id: 'strong', contextTokens: 128000, supportsTools: true, supportsVision: false, supportsReasoning: true },
  { providerId: 'p1', id: 'fast', contextTokens: 16000, supportsTools: true, supportsVision: false, supportsReasoning: false },
  { providerId: 'p2', id: 'vision', contextTokens: 64000, supportsTools: true, supportsVision: true, supportsReasoning: false }
];
const pool = normalizePool({modelPool: [
  {providerId:'p1',model:'strong',enabled:true,priority:80,roles:['coordinator','implementer','reviewer','integrator']},
  {providerId:'p1',model:'fast',enabled:true,priority:90,roles:['validator']},
  {providerId:'p2',model:'vision',enabled:true,priority:70,roles:['researcher']},
  {providerId:'p1',model:'fast',enabled:true,priority:20,roles:['implementer']}
]});
assert.equal(chooseModel('coordinator', pool, catalog).model, 'strong');
assert.equal(chooseModel('validator', pool, catalog).model, 'fast');
assert.equal(chooseModel('researcher', pool, catalog).model, 'vision');
assert.equal(candidatesForRole('implementer', pool, catalog).length, 2);
const pinnedPool = normalizePool({ modelPool: [
  {providerId: 'pool-provider', model: 'pool-model', enabled: true, priority: 80, roles: ['researcher'], contextTokens: 128000, supportsTools: false, supportsReasoning: true}
] });
const pinnedCatalog = [{providerId: 'pool-provider', id: 'pool-model', contextTokens: 128000, supportsTools: false, supportsVision: false, supportsReasoning: true}];
assert.throws(() => chooseModel('coordinator', pinnedPool, pinnedCatalog), {code: 'MODEL_POOL_EMPTY'});
const pinned = chooseModel('coordinator', pinnedPool, pinnedCatalog, null, Date.now(), {providerId: 'pool-provider', model: 'pool-model', pinModel: true, requiresTools: false});
assert.equal(pinned.providerId, 'pool-provider');
assert.equal(pinned.model, 'pool-model');
assert.throws(() => chooseModel('coordinator', pinnedPool, pinnedCatalog, null, Date.now(), {providerId: 'other-provider', model: 'pool-model', pinModel: true}), {code: 'MODEL_SELECTION_UNAVAILABLE'});
const previous = chooseModel('implementer', pool, catalog);
assert.equal(chooseModel('implementer', pool, catalog, {...previous, failedModels:['p1:strong']}).model, 'fast');
assert.equal(chooseModel('implementer', pool, catalog, previous, Date.now(), {excludeModels:['p1:strong']}).model, 'fast');
const dirty = normalizePool({
  modelPool: [null, 42, {providerId: ' p1 ', model: ' strong ', priority: 'bad', roles: ['implementer', 'unknown']},
    {providerId: 'p1', model: 'strong', enabled: false, roles: ['validator'], failures: '2'}],
  maxModelSwitches: 'bad', assignments: {implementer: {providerId: 'p1', model: 'strong', failedModels: [1, 'p1:old']}}
});
assert.equal(dirty.modelPool.length, 1);
assert.equal(dirty.modelPool[0].enabled, true);
assert.deepEqual(dirty.modelPool[0].roles.sort(), ['implementer', 'validator'].sort());
assert.equal(dirty.maxModelSwitches, 2);
assert.deepEqual(dirty.assignments.implementer.failedModels, ['p1:old']);
assert.equal(candidatesForRole('implementer', normalizePool({modelPool: [{providerId: 'p1', model: 'unknown'}]}), catalog).length, 0);
assert.equal(normalizePool({chatMaxRounds: 0}).chatMaxRounds, 0);
assert.equal(normalizePool({chatMaxRounds: 10000}).chatMaxRounds, 10000);
assert.equal(normalizePool({chatMaxRounds: 10001}).chatMaxRounds, 10000);

async function testPersistentHealth() {
  assert.equal(CONFIG_PATH, 'data://model-pool.json');
  assert.equal(HEALTH_PATH, 'data://model-health.json');
  assert.equal(LEGACY_CONFIG_PATH, 'data://teamwork/model-pool.json');
  assert.equal(LEGACY_HEALTH_PATH, 'data://teamwork/model-health.json');
  assert.equal(DATA_DIR, dataDir);
  assert.equal(CONFIG_FILE, path.join(dataDir, 'model-pool.json'));
  assert.equal(HEALTH_FILE, path.join(dataDir, 'model-health.json'));
  const methods = [];
  const hostCall = async method => {
    methods.push(method);
    throw Object.assign(new Error(`UNBOUND_HOST_METHOD: ${method}`), {code: 'UNBOUND_HOST_METHOD'});
  };
  const config = normalizePool({modelPool: [{providerId:'p1',model:'strong',enabled:true,priority:50,contextTokens:128000,supportsTools:true,supportsReasoning:true}]});
  await savePool(hostCall, config);
  await recordModelHealth(hostCall, {providerId:'p1',model:'strong'}, false);
  const restored = await loadPool(hostCall);
  assert.equal(restored.modelPool.length, 1);
  assert(restored.modelPool[0].cooldownUntil > Date.now());
  await savePool(hostCall, normalizePool({modelPool: [{providerId:'p1',model:'strong',enabled:false,priority:10,contextTokens:128000,supportsTools:true,supportsReasoning:true}]}));
  const reloaded = await loadPool(hostCall);
  assert.equal(reloaded.modelPool[0].enabled, false);
  assert(reloaded.modelPool[0].cooldownUntil > Date.now());
  assert.equal(reloaded.modelPool[0].contextTokens, 128000);
  assert.equal(reloaded.modelPool[0].supportsTools, true);
  assert(fs.existsSync(CONFIG_FILE));
  assert(fs.existsSync(HEALTH_FILE));
  assert.equal(methods.length, 0);
  fs.rmSync(CONFIG_FILE, {force: true});
  fs.rmSync(HEALTH_FILE, {force: true});
  fs.mkdirSync(path.dirname(LEGACY_CONFIG_FILE), {recursive: true});
  fs.writeFileSync(LEGACY_CONFIG_FILE, JSON.stringify(config));
  fs.writeFileSync(LEGACY_HEALTH_FILE, JSON.stringify({'p1:strong': {failures: 3, cooldownUntil: Date.now() + 10000}}));
  const migrated = await loadPool(hostCall);
  assert.equal(migrated.modelPool[0].failures, 3);
  assert(migrated.modelPool[0].cooldownUntil > Date.now());
}

testPersistentHealth().then(() => console.log('PASS persistent model health remains separate from user config')).catch(error => {console.error(error.stack || error);process.exitCode=1;});
const configHtml = require('node:fs').readFileSync(require('node:path').join(__dirname, '../src/config.html'), 'utf8');
assert(configHtml.includes('aicode.model.listProviders()'));
assert(configHtml.includes('aicode.model.listModels(provider.id)'));
assert(configHtml.includes('aicode.model.listProviders()'));
assert(configHtml.includes('aicode.model.listModels(provider.id)'));
assert(configHtml.includes('Promise.allSettled(['));
assert(!/const data = await aicode\.invoke\('ui\.getModelPool'/.test(configHtml));
console.log('PASS config page reads catalog through the direct model API bridge');
console.log('PASS role-aware model scoring, filtering, and dirty-config normalization');

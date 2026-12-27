'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:fs');
const path = require('node:path');
const Module = require('node:module');

const dataDir = fs.mkdtempSync(path.join(require('node:os').tmpdir(), 'local-teamwork-team-run-'));
process.env.AICODE_DATA_DIR = dataDir;
const pool = {
  modelPool: [{
    id: 'fixture:fixture-model', providerId: 'fixture', model: 'fixture-model', enabled: true,
    priority: 100, roles: [], cooldownUntil: 0, failures: 0, contextTokens: 128000,
    supportsTools: true, supportsVision: false, supportsReasoning: true, displayName: 'Fixture Model'
  }],
  fallbackEnabled: true, maxModelSwitches: 2, assignments: {}, updatedAt: new Date().toISOString()
};
fs.writeFileSync(path.join(dataDir, 'model-pool.json'), JSON.stringify(pool));

let handlers;
const streams = new Map();
let streamNumber = 0;
let toolCallUsed = false;
let hangOnce = false;
const files = new Map();
const hostCalls = [];
const toolSessionIds = [];
const originalLoad = Module._load;
Module._load = function(request, parent, isMain) {
  if (request === '@jieapi/plugin-sdk') return {
    definePlugin(definition) { handlers = definition.handlers; },
    emitWorkflowEvent() {},
    hostCall: async (method, args = {}) => {
      hostCalls.push(method);
      if (method === 'host.tools.list') return {tools: [
        {name: 'readFile', type: 'builtin', description: 'read', inputSchema: {type: 'object', properties: {}}},
        {name: 'list', type: 'builtin', description: 'list', inputSchema: {type: 'object', properties: {}}},
        {name: 'search', type: 'builtin', description: 'search', inputSchema: {type: 'object', properties: {}}}
      ]};
      if (method === 'host.model.create') return {handle: {id: `h-${Date.now()}-${Math.random()}`}};
      if (method === 'host.model.start') {
        if (hangOnce) { hangOnce = false; return new Promise(() => {}); }
        const prompt = String(args.systemPrompt || '');
        const role = (prompt.match(/团队工作流中的 ([a-z]+)/) || [])[1] || 'researcher';
        const id = `s-${++streamNumber}`;
        let content;
        if (role === 'coordinator') content = JSON.stringify({tasks: [{id: 'research', role: 'researcher', title: 'Research', instruction: 'Research fixture', dependsOn: [], writeScope: [], acceptance: 'Evidence recorded'}]});
        else if (role === 'integrator') content = 'In-process team completed.';
        else if (role === 'researcher' && !toolCallUsed) {
          toolCallUsed = true;
          streams.set(id, {content: '', toolCalls: [{id: `call-${id}`, name: 'readFile', arguments: {path: 'plugin.json'}}], done: false});
          return {streamId: id};
        } else content = JSON.stringify({outcome: 'pass', summary: `${role} completed`, evidence: ['fixture evidence'], changedFiles: [], nextAction: ''});
        streams.set(id, {content, done: false});
        return {streamId: id};
      }
      if (method === 'host.model.read') {
        const stream = streams.get(args.streamId);
        if (!stream) throw new Error('missing stream');
        if (stream.done) return {done: true, status: 'success', final: {content: stream.content, toolCalls: stream.toolCalls, usage: {input: 1, output: 1}}};
        stream.done = true;
        return {done: true, status: 'success', final: {content: stream.content, toolCalls: stream.toolCalls, usage: {input: 1, output: 1}}};
      }
      if (method === 'host.model.close' || method === 'host.model.cancel') return {ok: true};
      if (method === 'host.tools.execute') {
        toolSessionIds.push(args.sessionId);
        if (!String(args.sessionId || '').startsWith('plugin:qwq416.teamwork:')) {
          throw Object.assign(new Error('sessionId is outside the plugin namespace'), {code: 'HOST_NAMESPACE'});
        }
        return {status: 'success', data: {ok: true}};
      }
      if (method === 'host.fs.read') return files.has(args.path) ? {content:files.get(args.path)} : null;
      if (method === 'host.fs.write') files.set(args.path, args.content);
      if (method === 'host.fs.mkdir' || method === 'host.fs.write') return {ok: true};
      if (method === 'host.tools.pending') return {approval: null};
      throw Object.assign(new Error(`unexpected host call ${method}`), {code: 'TEST_UNEXPECTED_HOST_CALL'});
    }
  };
  return originalLoad.call(this, request, parent, isMain);
};
require('../src/main.cjs');

(async () => {
  assert.equal(typeof handlers['tools.teamRun'], 'function');
  const result = await handlers['tools.teamRun']({userRequest: 'Run the fixture team', workspacePath: __dirname, enableTeamChat: false, preChat: false});
  assert.equal(result.execution, 'in-process');
  assert.equal(result.subagents, 0);
  assert.equal(result.workflowId, 'qwq416.teamwork:team');
  assert.notEqual(result.status, 'blocked');
  assert.equal(result.status, 'completed');
  assert(hostCalls.includes('host.model.create'));
  assert.equal(hostCalls.includes('host.task'), false);
  assert.equal(toolSessionIds.length, 1);
  assert(toolSessionIds[0].startsWith('plugin:qwq416.teamwork:'));
  console.log('PASS team-run uses the manifest plugin namespace for host tool calls');
  hangOnce = true;
  const slice = await handlers['tools.teamRun']({userRequest:'D26', workspacePath:__dirname, sessionId:'relay26', executionBudgetMs:1000, preChat:false, enableTeamChat:false});
  assert.equal(slice.status, 'running', JSON.stringify(slice));
  assert.equal(slice.nextCall.userRequest, 'D26');
  assert.equal(slice.nextCall.executionBudgetMs, 1000);
  const finish = await handlers['tools.teamRun'](slice.nextCall);
  assert.equal(finish.status,'completed', JSON.stringify(finish));
  assert.ok(finish.workflowState.finalResult);
  assert.equal(finish.nextCall,undefined);
  const stale = await handlers['tools.teamRun'](slice.nextCall);
  assert.equal(stale.status,'blocked');
  console.log('PASS team-run relay to final result and stale replay blocked');
})().catch(error => { console.error(error.stack || error); process.exitCode = 1; });

const manifest = require('../plugin.json');
const prefix = 'plugin__' + manifest.id.replace('.', '_') + '__';
const tools = manifest.contributes.tools.map(tool => prefix + tool.id);
for (const skill of manifest.contributes.skills) {
  const text = fs.readFileSync(path.join(__dirname, '..', skill.file), 'utf8');
  const refs = text.match(/plugin__[\w-]+/g) || [];
  for (const ref of refs) assert.ok(tools.includes(ref), skill.id + ': ' + ref);
  if (['workflow', 'dispatch', 'orchestrate', 'discuss'].includes(skill.id)) {
    assert.ok(refs.includes(prefix + (skill.id === 'discuss' ? 'team-chat' : 'team-run')), skill.id);
  }
}

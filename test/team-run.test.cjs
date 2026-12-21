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
const hostCalls = [];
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
        const prompt = String(args.systemPrompt || '');
        const role = (prompt.match(/团队工作流中的 ([a-z]+)/) || [])[1] || 'researcher';
        const id = `s-${++streamNumber}`;
        let content;
        if (role === 'coordinator') content = JSON.stringify({tasks: [{id: 'research', role: 'researcher', title: 'Research', instruction: 'Research fixture', dependsOn: [], writeScope: [], acceptance: 'Evidence recorded'}]});
        else if (role === 'integrator') content = 'In-process team completed.';
        else content = JSON.stringify({outcome: 'pass', summary: `${role} completed`, evidence: ['fixture evidence'], changedFiles: [], nextAction: ''});
        streams.set(id, {content, done: false});
        return {streamId: id};
      }
      if (method === 'host.model.read') {
        const stream = streams.get(args.streamId);
        if (!stream) throw new Error('missing stream');
        if (stream.done) return {done: true, status: 'success', final: {content: stream.content, usage: {input: 1, output: 1}}};
        stream.done = true;
        return {done: true, status: 'success', final: {content: stream.content, usage: {input: 1, output: 1}}};
      }
      if (method === 'host.model.close' || method === 'host.model.cancel') return {ok: true};
      if (method === 'host.tools.execute') return {status: 'success', data: {ok: true}};
      if (method === 'host.fs.read') return null;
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
  const result = await handlers['tools.teamRun']({userRequest: 'Run the fixture team', workspacePath: __dirname});
  assert.equal(result.execution, 'in-process');
  assert.equal(result.subagents, 0);
  assert.equal(result.workflowId, 'local.teamwork:team');
  assert.notEqual(result.status, 'blocked');
  assert(hostCalls.includes('host.model.create'));
  assert.equal(hostCalls.includes('host.task'), false);
  console.log('PASS team-run executes workflow in-process with subagents=0');
})().catch(error => { console.error(error.stack || error); process.exitCode = 1; });

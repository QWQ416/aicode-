'use strict';
const assert = require('node:assert/strict');
const {spawn} = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const readline = require('node:readline');

async function main() {
  const root = path.resolve(process.argv[2] || path.join(__dirname, '..'));
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'teamwork-ndjson-'));
  const modelPool = [{providerId: 'fixture', model: 'strong', enabled: true, priority: 100,
    contextTokens: 128000, supportsTools: true, supportsReasoning: true, roles: []}];
  fs.writeFileSync(path.join(dataDir, 'model-pool.json'), JSON.stringify({modelPool, maxModelSwitches: 0}));
  const child = spawn(process.execPath, [path.join(root, 'dist/main.js')], {
    cwd: root,
    env: {...process.env, AICODE_DATA_DIR: dataDir, AICODE_WORKSPACE: dataDir,
      AICODE_IPC_SOCKET: path.join(dataDir, 'unused.sock'), AICODE_IPC_TOKEN: 'fixture-token'},
    stdio: ['pipe', 'pipe', 'pipe']
  });
  const exited = new Promise(resolve => child.once('exit', resolve));
  const lines = readline.createInterface({input: child.stdout});
  const requests = new Map();
  const handles = new Map();
  const streams = new Map();
  const hostRequests = [];
  const speakers = [];
  const modelSelections = [];
  let sequence = 0;
  let ipcReady = false;
  let stderr = '';
  let workerRead = false;
  child.stderr.on('data', chunk => { stderr += String(chunk); });
  child.on('error', error => { for (const item of requests.values()) item.reject(error); });
  child.on('exit', code => {
    for (const item of requests.values()) item.reject(new Error(`plugin exited ${code}: ${stderr}`));
  });

  function hostResult(method, params) {
    hostRequests.push(method);
    if (method === 'host.model.create') {
      modelSelections.push({ providerId: params.providerId, model: params.model });
      const system = String(params.systemPrompt || '');
      const role = (system.match(/团队工作流中的 ([a-z]+)/) || [])[1];
      const id = `h-${++sequence}`;
      handles.set(id, {role, discussion: system.includes('团队多角色讨论会')});
      return {handle: {id}};
    }
    if (method === 'host.model.start') {
      const handle = handles.get(params.handleId);
      assert(handle);
      const role = handle.role;
      let final;
      if (handle.discussion) {
        speakers.push(role);
        let message;
        if (role === 'coordinator' && speakers.length === 1) {
          message = {to: ['researcher', 'reviewer'], intent: 'PROPOSE', content: '同目录临时写入再原子替换，锁覆盖读改写。', needsReply: true};
        } else if (role === 'coordinator') {
          message = {to: ['ALL'], intent: 'FINALIZE', content: '决议：原子替换配合读改写互斥；平台语义待确认。', needsReply: false};
        } else {
          message = {to: ['coordinator'], intent: 'CRITIQUE', content: `${role}：补充进程退出与提交失败处理。`, needsReply: true};
        }
        final = {content: JSON.stringify(message)};
      } else if (role === 'coordinator') {
        final = {content: JSON.stringify({tasks: [{id: 'inspect', role: 'researcher', title: 'Inspect fixture', instruction: 'Read fixture.txt', dependsOn: [], writeScope: [], acceptance: 'Read evidence recorded'}]})};
      } else if (role === 'researcher' && !workerRead) {
        workerRead = true;
        assert(params.tools.some(tool => tool.name === 'readFile'));
        final = {content: '', toolCalls: [{id: 'read-fixture', name: 'readFile', arguments: {path: 'fixture.txt'}}]};
      } else if (role === 'integrator') {
        final = {content: 'INTEGRATED_FIXTURE'};
      } else {
        final = {content: JSON.stringify({outcome: 'pass', summary: `${role} checked`, evidence: ['fixture read result'], changedFiles: [], nextAction: ''})};
      }
      const streamId = `s-${++sequence}`;
      streams.set(streamId, {...final, usage: {input: 5, output: 5}});
      return {streamId};
    }
    if (method === 'host.model.read') return {done: true, status: 'success', cursor: 1, events: [], final: streams.get(params.streamId)};
    if (method === 'host.model.close') { handles.delete(params.handleId); return {ok: true}; }
    if (method === 'host.model.cancel') return {ok: true};
    if (method === 'host.tools.list') return {tools: [{name: 'readFile', type: 'builtin', description: 'Read fixture', inputSchema: {type: 'object', properties: {path: {type: 'string'}}, required: ['path']}}]};
    if (method === 'host.tools.execute') {
      assert.equal(params.name, 'readFile');
      return {status: 'success', data: {content: 'fixture content'}};
    }
    throw new Error(`unexpected host method: ${method}`);
  }

  lines.on('line', line => {
    try {
      const message = JSON.parse(line);
      if (message.method === 'ipc.ready') {
        ipcReady = true;
        for (const item of requests.values()) item.reject(new Error('IPC_TRANSPORT_SELECTED: binary bindings unavailable in this host fixture'));
      } else if (message.method?.startsWith('host.') && message.id !== undefined) {
        const result = hostResult(message.method, message.params || {});
        child.stdin.write(JSON.stringify({jsonrpc: '2.0', id: message.id, result}) + '\n');
      } else if (message.id !== undefined) {
        const item = requests.get(message.id);
        if (item) {
          if (message.error) item.reject(Object.assign(new Error(message.error.message), {code: message.error.code}));
          else item.resolve(message.result);
        }
      }
    } catch (error) {
      for (const item of requests.values()) item.reject(error);
    }
  });

  async function invoke(handler, args) {
    const id = `test-${++sequence}`;
    let timer;
    try {
      return await new Promise((resolve, reject) => {
        if (ipcReady) { reject(new Error('IPC_TRANSPORT_SELECTED')); return; }
        timer = setTimeout(() => reject(new Error(`NDJSON timeout: ${stderr}`)), 10000);
        requests.set(id, {resolve, reject});
        child.stdin.write(JSON.stringify({jsonrpc: '2.0', id, method: 'tool.invoke', params: {handler, args}}) + '\n');
      });
    } finally {
      clearTimeout(timer);
      requests.delete(id);
    }
  }

  try {
    const chat = await invoke('tools.teamChat', {topic: '如何给本地配置文件加原子写入锁', participants: ['coordinator', 'researcher', 'reviewer'], maxRounds: 4});
    assert.equal(chat.ok, true, JSON.stringify(chat));
    assert.equal(chat.workflowId, require('../plugin.json').id + ':team-chat');
    assert.equal(chat.maxRounds, 4);
    assert.equal(chat.rounds, 4);
    assert.equal(chat.status, 'FORCED_STOP');
    assert.equal(chat.messages.length, 4);
    assert.deepEqual(speakers, ['coordinator', 'researcher', 'reviewer', 'coordinator']);
    assert(chat.messages.every(message => message.round <= 4));
    assert.equal(chat.totalTokens, 40);
    assert.equal(chat.messages.reduce((sum, message) => sum + message.tokenUsage, 0), 40);
    assert.match(chat.finalResult, /原子替换/);
    assert.equal(hostRequests.includes('host.tools.list'), false);

    const originalPool = fs.readFileSync(path.join(dataDir, 'model-pool.json'), 'utf8');
    fs.writeFileSync(path.join(dataDir, 'model-pool.json'), JSON.stringify({modelPool: [
      {providerId: 'role-coordinator', model: 'coordinator-only', enabled: true, priority: 100, roles: ['coordinator'], contextTokens: 128000, supportsTools: true, supportsReasoning: true},
      {providerId: 'role-researcher', model: 'researcher-only', enabled: true, priority: 100, roles: ['researcher'], contextTokens: 128000, supportsTools: false, supportsReasoning: true}
    ], maxModelSwitches: 2}));
    speakers.length = 0;
    modelSelections.length = 0;
    const pinnedChat = await invoke('tools.teamChat', {
      topic: '显式固定模型池模型', participants: ['coordinator', 'researcher'], maxRounds: 4,
      providerId: 'role-researcher', model: 'researcher-only'
    });
    assert.equal(pinnedChat.ok, true, JSON.stringify(pinnedChat));
    assert(modelSelections.length >= 2);
    assert(modelSelections.every(item => item.providerId === 'role-researcher' && item.model === 'researcher-only'));
    assert(Object.values(pinnedChat.modelAssignments).every(item => item.providerId === 'role-researcher' && item.model === 'researcher-only'));
    fs.writeFileSync(path.join(dataDir, 'model-pool.json'), originalPool);

    const workflow = await invoke('tools.teamRun', {userRequest: '只读检查测试配置文件', workspacePath: dataDir, mode: 'plan', preChat: false, enableTeamChat: false});
    assert.equal(workflow.ok, true, JSON.stringify(workflow));
    assert.equal(workflow.status, 'completed');
    assert.match(workflow.content, /^INTEGRATED_FIXTURE/);
    assert.match(workflow.content, /可核验任务证据/);
    assert.match(workflow.content, /fixture read result/);
    assert(hostRequests.includes('host.tools.list'));
    assert(hostRequests.includes('host.tools.execute'));
    assert.equal(handles.size, 0);
    assert.equal(ipcReady, false);
    console.log('PASS NDJSON with injected IPC environment; self-contained model fixture');
    console.log('PASS coordinator -> researcher -> reviewer -> coordinator; calls=4, rounds=4, messages=4');
    console.log('PASS team-run host.tools.list and permission-routed readFile execution');
  } finally {
    requests.clear();
    lines.close();
    child.stdin.end();
    if (child.exitCode === null) child.kill('SIGTERM');
    await exited;
    fs.rmSync(dataDir, {recursive: true, force: true});
  }
}

main().catch(error => { console.error(error.stack || error); process.exitCode = 1; });

'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const {
  MAX_TASK_ATTEMPTS,
  WorkflowError,
  parseJsonObject,
  validateTaskGraph,
  ensureQualityGates,
  nextReadyBatch,
  scopesConflict,
  continuationRequested,
  stateHasPendingTasks,
  resolveWorkspacePath,
  assertWriteScope,
  createWorkflowHandlers,
  buildPlanPrompt
} = require('../src/core.cjs');

const agentDir = path.join(__dirname, '..', 'agents');
const fakeTools = [
  ...['readFile', 'list', 'search', 'writeFile', 'editFile', 'Bash', 'terminal', 'websearch', 'webfetch'].map(name => ({
    name, type: 'builtin', description: `${name} tool`, inputSchema: { type: 'object', properties: {} }
  })),
  { name: 'plugin__other__tool', type: 'plugin', description: 'filtered', inputSchema: { type: 'object' } }
];

function makeFakeHost(options = {}) {
  const events = [];
  const calls = [];
  const state = {
    plan: options.plan || { tasks: [{ id: 'inspect', role: 'researcher', title: 'Inspect', instruction: 'Inspect sources', dependsOn: [], writeScope: [], acceptance: 'Evidence recorded' }] },
    plans: Array.isArray(options.plans) ? [...options.plans] : null,
    streams: new Map(),
    handles: new Map(),
    files: new Map(),
    activeTurn: '',
    groupCoordinatorCalls: 0
  };
  let streamNumber = 0;
  let handleNumber = 0;
  let toolCallUsed = false;
  let holdFirstWorker = false;
  let workerReadStarted;
  const workerReadStartedPromise = new Promise(resolve => { workerReadStarted = resolve; });
  let finishWorkerRead;
  const workerReadGate = new Promise(resolve => { finishWorkerRead = resolve; });

  async function hostCall(method, params = {}) {
    calls.push({ method, params });
    if (method === 'host.tools.execute' && !String(params.sessionId || '').startsWith('plugin:qwq416.teamwork:')) {
      throw Object.assign(new Error('sessionId is outside the plugin namespace'), { code: 'HOST_NAMESPACE' });
    }
    if (options.hangHostMethod === method) {
      if (!state.hangSignaled) {
        state.hangSignaled = true;
        workerReadStarted();
      }
      await new Promise(() => {});
    }
    const plannerRole = String(params.systemPrompt || '').match(/团队工作流中的 ([a-z]+)/)?.[1];
    if (options.hangGroupChatMethod === method && String(params.systemPrompt || '').includes('团队多角色讨论会') &&
        (!options.hangGroupChatRole || plannerRole === options.hangGroupChatRole) && !state.groupChatHung) {
      state.groupChatHung = true;
      if (!state.hangSignaled) { state.hangSignaled = true; workerReadStarted(); }
      await new Promise(() => {});
    }
    if (options.hangModelMethod === method &&
        (method !== 'host.model.create' || !String(params.systemPrompt || '').includes('团队工作流中的 coordinator')) &&
        (method !== 'host.model.start' || !String(params.systemPrompt || '').includes('团队工作流中的 coordinator'))) {
      if (!state.hangSignaled) {
        state.hangSignaled = true;
        workerReadStarted();
      }
      await new Promise(() => {});
    }
    if (method === 'host.model.create' && options.failModels?.[params.model] > 0 &&
        (!options.failModelRole || String(params.systemPrompt).includes(`团队工作流中的 ${options.failModelRole}`))) {
      options.failModels[params.model] -= 1;
      throw Object.assign(new Error(`simulated model failure: ${params.model}`), { code: 'MODEL_UNAVAILABLE' });
    }
    if (method === 'host.model.listProviders') return { providers: [{ id: 'p1', name: 'Test', enabled: true, hasKey: true, isPlugin: false, isDefault: true, defaultModel: 'm1', selectedModel: 'm1' }] };
    if (method === 'host.model.listModels') return { providerId: params.providerId, models: [{ id: 'm1', displayName: 'Model', supportsTools: true, supportsVision: false }] };
    if (method === 'host.tools.list') return { tools: fakeTools };
    if (method === 'host.model.create') {
      const id = `h${++handleNumber}`;
      state.handles.set(id, { role: String(params.systemPrompt || '').match(/You are (\w+)|团队工作流中的 (\w+)/)?.[1] || String(params.systemPrompt || '').match(/团队工作流中的 (\w+)/)?.[1] || 'unknown', systemPrompt: params.systemPrompt });
      return { handle: { id } };
    }
    if (method === 'host.model.start') {
      const handle = state.handles.get(params.handleId);
      const id = `s${++streamNumber}`;
      const role = handle.role;
      if (role === 'integrator') state.integratorPrompt = params.messages?.[0]?.content || '';
      if (role === 'reviewer') state.reviewerPrompt = params.messages?.[0]?.content || '';
      let final;
      if (options.groupChatProtocol && String(params.systemPrompt || '').includes('团队多角色讨论会')) {
        if (role === 'coordinator') state.groupCoordinatorCalls += 1;
        const intent = role === 'coordinator' ? (state.groupCoordinatorCalls === 1 ? 'PROPOSE' : 'FINALIZE') : 'AGREE';
        final = {content:JSON.stringify({intent,to:['ALL'],content:`${role} reviewed the checkpoint`,needsReply:intent==='PROPOSE'}),usage:{input:1,output:1}};
      } else if (role === 'coordinator') {
        const plan = state.plans?.length ? state.plans.shift() : state.plan;
        if (options.coordinatorToolThenPlan && !params.messages?.some(message => message.role === 'tool')) {
          final = {content:'',toolCalls:[{id:`call-${id}`,name:'list',arguments:{path:'src'}}],usage:{input:10,output:5,cachedInput:0,cacheCreation:0}};
        } else {
          final = { content: JSON.stringify(plan), usage: { input: 10, output: 20, cachedInput: 0, cacheCreation: 0 } };
        }
      } else if (role === 'integrator') {
        final = { content: options.integratorContent || 'TEAM_RESULT', usage: { input: 5, output: 7, cachedInput: 0, cacheCreation: 0 } };
      } else if (role === (options.toolCallRole || 'implementer') && options.toolCall && !toolCallUsed) {
        toolCallUsed = true;
        final = { content: '', toolCalls: [{ id: `call-${id}`, name: options.toolCall.name, arguments: options.toolCall.arguments }], usage: { input: 1, output: 1, cachedInput: 0, cacheCreation: 0 } };
      } else {
        final = { content: JSON.stringify({ outcome: 'pass', summary: `${role.toUpperCase()}_DONE`, evidence: ['mock tool result'], changedFiles: [], nextAction: '' }), usage: { input: 1, output: 2, cachedInput: 0, cacheCreation: 0 } };
      }
      state.streams.set(id, { final, done: false, role, readCount: 0 });
      return { streamId: id };
    }
    if (method === 'host.model.read') {
      const stream = state.streams.get(params.streamId);
      if (!stream) throw Object.assign(new Error('missing stream'), { code: 'STREAM_NOT_FOUND' });
      stream.readCount += 1;
      if (options.hangWorkerRead && stream.role !== 'coordinator' && stream.role !== 'integrator') {
        if (!stream.hangSignaled) {
          stream.hangSignaled = true;
          workerReadStarted();
        }
        await new Promise(() => {});
      }
      if (options.cancelWhenWorkerReads && stream.role !== 'coordinator' && stream.role !== 'integrator' && !stream.cancelRequested) {
        stream.cancelRequested = 'waiting';
        holdFirstWorker = true;
        workerReadStarted();
        await workerReadGate;
        if (stream.cancelRequested === true) return { streamId: params.streamId, events: [], cursor: 0, done: true, status: 'cancelled', error: { code: 'CANCELLED', message: 'cancelled' } };
      }
      if (stream.done) return { streamId: params.streamId, events: [], cursor: 0, done: true, status: 'success', final: stream.final };
      stream.done = true;
      return { streamId: params.streamId, events: [{ type: 'text', text: 'streamed' }], cursor: 1, done: true, status: 'success', final: stream.final };
    }
    if (method === 'host.model.cancel') {
      const stream = state.streams.get(params.streamId);
      if (stream) stream.cancelRequested = true;
      return { ok: true };
    }
    if (method === 'host.model.close') return { ok: true };
    if (method === 'host.tools.execute') {
      if (options.hangPlannerTool && params.name === 'list' && !state.plannerToolHung) {
        state.plannerToolHung = true;
        if (!state.plannerToolSignaled) { state.plannerToolSignaled = true; workerReadStarted(); }
        await new Promise(resolve => { state.finishPlannerTool = resolve; });
      }
      if (options.largeReadResult && params.name === 'readFile') {
        return { status: 'success', data: { content: 'x'.repeat(200000), path: params.arguments.path || 'ok', total_lines: 9000, start_line: 1, end_line: 2000, read_lines: 2000, truncated: true } };
      }
      return { status: 'success', data: { path: params.arguments.path || 'ok' } };
    }
    if (method === 'host.fs.mkdir') return { ok: true };
    if (method === 'host.fs.read') {
      const content = state.files.get(params.path);
      return content === undefined ? null : { content };
    }
    if (method === 'host.fs.write') {
      state.files.set(params.path, params.content);
      return { ok: true };
    }
    throw Object.assign(new Error(`unexpected host method ${method}`), { code: 'METHOD_UNKNOWN' });
  }

  function emitWorkflowEvent(turnId, event) {
    events.push({ turnId, ...event });
  }

  function handlers(modelPool = null) {
    return createWorkflowHandlers({ hostCall, emitWorkflowEvent, agentDir, modelPool });
  }

  return { hostCall, emitWorkflowEvent, handlers, events, calls, state, workerReadStartedPromise, finishWorkerRead, finishPlannerTool: () => state.finishPlannerTool?.(), get holdFirstWorker() { return holdFirstWorker; } };
}

async function collect(generator) {
  const events = [];
  let done;
  while (true) {
    const item = await generator.next();
    if (item.done) { done = item.value; break; }
    events.push(item.value);
  }
  return { events, done };
}

function request(overrides = {}) {
  return {
    sessionId: 'session-1', turnId: 'turn-1', userRequest: 'Do a team task', mode: 'build',
    workspacePath: path.join(__dirname, 'fixture'), providerId: 'p1', model: 'm1', ...overrides
  };
}

async function testTaskGraphValidation() {
  const host = makeFakeHost();
  const args = request({userRequest: '继续', turnId: 'second24'});
  for (const workflowState of [undefined,
    {status:'paused', goal:'继续', pauseReason:'execution_budget', tasks:[]}]) {
    const result = await collect(host.handlers()['wf.startTurn']({...args, workflowState}));
    const end = result.events.at(-1);
    assert.equal(end.workflowState.status, 'blocked');
    assert.equal(end.workflowState.errorCode, 'NO_RESUMABLE_TASK');
    assert.match(end.content, /任务目标/);
  }
  assert.equal(host.calls.some(c => c.method.startsWith('host.model.') || c.method === 'host.fs.write'), false);
  const saved = await require('../src/checkpoints.cjs').saveCheckpoint(host.hostCall, args.workspacePath, args.sessionId, {
    schemaVersion: 1, sessionId: args.sessionId, turnId: 'first24', goal: 'D24', tasks: [], status: 'paused', pauseReason: 'execution_budget',
    teamChat: {enabled: false, preChatEnabled: false, maxRounds: 4}
  });
  assert.equal(saved.persisted, true);
  const restored = (await collect(host.handlers()['wf.startTurn']({...args, userRequest:'D24', relayTurnId:'first24'}))).events.at(-1).workflowState;
  assert.deepEqual([restored.goal, restored.teamChat.enabled, restored.teamChat.preChatEnabled, restored.teamChat.maxRounds], ['D24', false, false, 4]);
  assert.equal(parseJsonObject('```json\n{"tasks":[]}\n```').tasks.length, 0);
  assert.throws(() => validateTaskGraph([{ id: 'x', role: 'reviewer', title: 'x', instruction: 'x', acceptance: 'x', dependsOn: ['missing'] }]), /未知任务/);
  assert.throws(() => validateTaskGraph([
    { id: 'a', role: 'reviewer', title: 'A', instruction: 'x', acceptance: 'x', dependsOn: ['b'] },
    { id: 'b', role: 'reviewer', title: 'B', instruction: 'x', acceptance: 'x', dependsOn: ['a'] }
  ]), /循环依赖/);
  assert.throws(() => validateTaskGraph([{ id: 'impl', role: 'implementer', title: 'I', instruction: 'x', acceptance: 'x', dependsOn: [], writeScope: [] }]), /writeScope/);
}

async function testBatchingAndGates() {
  const input = [
    { id: 'research', role: 'researcher', title: 'R', instruction: 'x', acceptance: 'x', dependsOn: [], writeScope: [] },
    { id: 'impl-a', role: 'implementer', title: 'A', instruction: 'x', acceptance: 'x', dependsOn: ['research'], writeScope: ['src/a'] },
    { id: 'impl-b', role: 'implementer', title: 'B', instruction: 'x', acceptance: 'x', dependsOn: ['research'], writeScope: ['src/b'] }
  ];
  const tasks = ensureQualityGates(validateTaskGraph(input));
  assert.equal(tasks.length, 5);
  assert.deepEqual(tasks.find(task => task.role === 'reviewer').dependsOn.sort(), ['impl-a', 'impl-b', 'research', 'team-validation'].sort());
  assert.equal(nextReadyBatch(tasks).length, 1);
  tasks[0].status = 'completed';
  const batch = nextReadyBatch(tasks);
  assert.equal(batch.length, 2);
  assert.equal(batch.every(task => task.role === 'implementer'), true);
  assert.equal(scopesConflict('src/a', 'src/b'), false);
  assert.equal(scopesConflict('src/a', 'src/a/child'), true);
  const existingGates = ensureQualityGates(validateTaskGraph([
    { id: 'implement', role: 'implementer', title: 'Implement', instruction: 'Write code', dependsOn: [], writeScope: ['src/app.js'], acceptance: 'Change applied' },
    { id: 'validate', role: 'validator', title: 'Validate', instruction: 'Run tests', dependsOn: ['implement'], writeScope: [], acceptance: 'Tests pass' },
    { id: 'review', role: 'reviewer', title: 'Review', instruction: 'Inspect diff', dependsOn: ['validate'], writeScope: [], acceptance: 'Diff reviewed' }
  ]));
  assert.deepEqual(existingGates.map(task => task.id), ['implement', 'validate', 'review']);
  const mixedGates = ensureQualityGates(validateTaskGraph([
    { id: 'research', role: 'researcher', title: 'Research', instruction: 'Inspect', dependsOn: [], writeScope: [], acceptance: 'Evidence' },
    { id: 'implement', role: 'implementer', title: 'Implement', instruction: 'Write code', dependsOn: ['research'], writeScope: ['src/app.js'], acceptance: 'Change applied' },
    { id: 'review', role: 'reviewer', title: 'Review', instruction: 'Inspect diff', dependsOn: ['implement'], writeScope: [], acceptance: 'Diff reviewed' }
  ]));
  assert.equal(mixedGates.some(task => task.id === 'team-validation'), true);
  assert.equal(mixedGates.at(-1).role, 'reviewer');
  assert.doesNotThrow(() => validateTaskGraph(mixedGates));
  const reviewBeforeValidation = ensureQualityGates(validateTaskGraph([
    { id: 'implement', role: 'implementer', title: 'Implement', instruction: 'Write code', dependsOn: [], writeScope: ['src/app.js'], acceptance: 'Change applied' },
    { id: 'review', role: 'reviewer', title: 'Review', instruction: 'Inspect diff', dependsOn: ['implement'], writeScope: [], acceptance: 'Diff reviewed' },
    { id: 'validate', role: 'validator', title: 'Validate', instruction: 'Run tests', dependsOn: ['review'], writeScope: [], acceptance: 'Tests pass' }
  ]));
  assert.equal(reviewBeforeValidation.at(-1).role, 'reviewer');
  assert.doesNotThrow(() => validateTaskGraph(reviewBeforeValidation));
  const parallelReviewPlan = ensureQualityGates(validateTaskGraph([
    { id: 'research', role: 'researcher', title: 'Research', instruction: 'Read source', dependsOn: [], writeScope: [], acceptance: 'Evidence' },
    { id: 'review', role: 'reviewer', title: 'Review', instruction: 'Review evidence', dependsOn: [], writeScope: [], acceptance: 'Evidence checked' }
  ]));
  const parallelReview = parallelReviewPlan.find(task => task.id === 'review');
  assert(parallelReview.dependsOn.includes('research'));
  assert.equal(nextReadyBatch(parallelReviewPlan).some(task => task.id === 'review'), false);

  const validatorBeforeImplementation = ensureQualityGates(validateTaskGraph([
    { id: 'validate-first', role: 'validator', title: 'Inspect prerequisite', instruction: 'Check fixture input', dependsOn: [], writeScope: [], acceptance: 'Input checked' },
    { id: 'implement-after-validation', role: 'implementer', title: 'Implement', instruction: 'Write code', dependsOn: ['validate-first'], writeScope: ['src/app.js'], acceptance: 'Change applied' },
    { id: 'review-last', role: 'reviewer', title: 'Review', instruction: 'Inspect diff', dependsOn: ['implement-after-validation'], writeScope: [], acceptance: 'Diff reviewed' }
  ]));
  assert.doesNotThrow(() => validateTaskGraph(validatorBeforeImplementation));
  assert.equal(validatorBeforeImplementation.some(task => task.id === 'team-validation'), true);
}

async function testContinuationAndScopes() {
  assert.equal(continuationRequested('继续'), true);
  assert.equal(continuationRequested('继续优化插件'), true);
  assert.equal(continuationRequested('continue building'), true);
  assert.equal(continuationRequested('there is a continue button'), false);
  assert.equal(stateHasPendingTasks({ schemaVersion: 1, status: 'blocked', tasks: [{ status: 'blocked', attempt: 1, dependsOn: [] }] }), false);
  assert.equal(stateHasPendingTasks({ schemaVersion: 1, status: 'completed', tasks: [{ status: 'completed', dependsOn: [] }] }), false);
  assert.equal(stateHasPendingTasks({ schemaVersion: 1, status: 'blocked', tasks: [
    { id: 'blocked', status: 'blocked', attempt: 4, dependsOn: [] },
    { id: 'dependent', status: 'blocked', attempt: 4, dependsOn: ['blocked'] }
  ] }), false);
  assert.equal(stateHasPendingTasks({ schemaVersion: 1, status: 'paused', finalizationPending: true, tasks: [{ status: 'completed', dependsOn: [] }] }), true);
  const ws = path.join(__dirname, 'fixture');
  assert.equal(resolveWorkspacePath(ws, 'src/a.js').target, path.join(ws, 'src/a.js'));
  assert.throws(() => resolveWorkspacePath(ws, '../outside'), /超出当前工作区/);
  assert.doesNotThrow(() => assertWriteScope({ role: 'implementer', writeScope: ['src/a'] }, { workspacePath: ws }, 'writeFile', { path: 'src/a/file.js' }));
  assert.throws(() => assertWriteScope({ role: 'implementer', writeScope: ['src/a'] }, { workspacePath: ws }, 'writeFile', { path: 'src/b/file.js' }), /不在任务 writeScope/);
}

async function testCompleteWorkflow() {
  const cyclicPlan = { tasks: [
    { id: 'first', role: 'researcher', title: 'Research', instruction: 'Inspect source', dependsOn: ['second'], writeScope: [], acceptance: 'Evidence recorded' },
    { id: 'second', role: 'reviewer', title: 'Review', instruction: 'Inspect result', dependsOn: ['first'], writeScope: [], acceptance: 'Review recorded' }
  ] };
  const repairedPlan = { tasks: [{ id: 'research', role: 'researcher', title: 'Research', instruction: 'Inspect source', dependsOn: [], writeScope: [], acceptance: 'Evidence recorded' }] };
  const repairFake = makeFakeHost({ plans: [cyclicPlan, repairedPlan] });
  const repaired = await collect(repairFake.handlers()['wf.startTurn'](request({ preChat: false, enableTeamChat: false })));
  assert.equal(repaired.events.at(-1).workflowState.status, 'completed');
  const coordinatorPrompts = repairFake.calls.filter(call => call.method === 'host.model.start' && /团队工作流中的 coordinator/.test(call.params.systemPrompt || ''))
    .map(call => String(call.params.messages?.[0]?.content || ''));
  assert.equal(coordinatorPrompts.length, 2);
  assert.match(coordinatorPrompts[1], /任务依赖回路为：任务图包含循环依赖：first -> second -> first/);
  const fake = makeFakeHost({ groupChatProtocol:true, plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Read sources', instruction: 'Read sources', dependsOn: [], writeScope: [], acceptance: 'Evidence exists' }] } });
  const handlers = fake.handlers();
  const result = await collect(handlers['wf.startTurn'](request()));
  assert.equal(result.events.at(-1).type, 'completed');
  assert.equal(result.events.at(-1).workflowState.status, 'completed',JSON.stringify(result.events.at(-1).workflowState));
  assert.equal(result.events.some(event => event.type === 'tool.finished' && event.toolName === 'qwq416.teamwork:researcher'), true);
  assert.equal(result.events.at(-1).workflowState.tasks.find(task => task.id === 'research').result.includes('RESEARCHER_DONE'), true);
  assert.equal(result.events.at(-1).workflowState.tasks.find(task => task.id === 'research').evidence[0], 'mock tool result');
  assert.match(fake.state.integratorPrompt, /任务结果与证据/);
  assert.match(fake.state.integratorPrompt, /工作区根路径/);
  assert.match(fake.state.integratorPrompt, /mock tool result/);
  const reviewerStart = fake.calls.find(call => call.method === 'host.model.start' && /团队工作流中的 reviewer/.test(call.params.systemPrompt || ''));
  assert.match(reviewerStart.params.messages[0].content, /群聊协作规范与输出格式/);
  assert.match(reviewerStart.params.messages[0].content, /当前会议状态/);
  assert.equal(result.events.some(event => event.type === 'tool.started' && event.toolName === 'qwq416.teamwork:researcher'), true);

  const conflictFake = makeFakeHost({
    integratorContent: '读取证据不存在，id 与 version 都没有证据支持。',
    plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Read fields', instruction: 'Read fields', dependsOn: [], writeScope: [], acceptance: 'Read evidence' }] }
  });
  const conflictResult = await collect(conflictFake.handlers()['wf.startTurn'](request({ preChat: false, enableTeamChat: false })));
  const conflictState = conflictResult.events.at(-1).workflowState;
  assert.equal(conflictState.status, 'blocked');
  assert.equal(conflictState.terminalReason, 'integration_evidence_conflict');
  assert.match(conflictResult.events.at(-1).content, /可核验任务证据/);
  assert.match(conflictResult.events.at(-1).content, /mock tool result/);
  assert.match(conflictResult.events.at(-1).content, /evidence\[1\]: mock tool result\n/);
  assert.match(conflictResult.events.at(-1).content, /整合冲突待复核/);

  const verifiedFake = makeFakeHost({
    integratorContent: '两份 evidence 一致且完整，证据已覆盖路径和版本，验收通过。',
    plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Read fields', instruction: 'Read fields', dependsOn: [], writeScope: [], acceptance: 'Read evidence' }] }
  });
  const verifiedResult = await collect(verifiedFake.handlers()['wf.startTurn'](request({ turnId: 'turn-verified-integrator', preChat: false, enableTeamChat: false })));
  assert.equal(verifiedResult.events.at(-1).workflowState.status, 'completed');
  assert.equal(verifiedResult.events.at(-1).workflowState.terminalReason, undefined);

  assert.equal(fake.calls.some(call => call.method === 'host.model.create' && call.params.systemPrompt), true);
  const workerTools = fake.calls.find(call => call.method === 'host.model.start' && call.params.tools?.length)?.params.tools || [];
  assert(workerTools.every(tool => tool.type === 'app' && !tool.name.startsWith('plugin__')));

  const evidenceFake = makeFakeHost({
    plan: { tasks: [{ id: 'read-manifest', role: 'researcher', title: 'Read manifest', instruction: 'Read plugin.json', dependsOn: [], writeScope: [], acceptance: 'File path and fields observed' }] },
    toolCallRole: 'researcher',
    toolCall: { name: 'readFile', arguments: { path: 'plugin.json' } }
  });
  const evidenceResult = await collect(evidenceFake.handlers()['wf.startTurn'](request({ turnId: 'turn-evidence', preChat: false, enableTeamChat: false })));
  const readTask = evidenceResult.events.at(-1).workflowState.tasks.find(task => task.id === 'read-manifest');
  assert.equal(readTask.status, 'completed');
  assert(readTask.evidence.some(item => item.includes('"tool":"readFile"') && item.includes('plugin.json')));
  assert(evidenceFake.state.reviewerPrompt.includes('readFile'));
  assert(evidenceFake.state.reviewerPrompt.includes('plugin.json'));

  const largeFake = makeFakeHost({
    largeReadResult: true,
    plan: { tasks: [{ id: 'read-large', role: 'researcher', title: 'Read large file', instruction: 'Read plugin.json', dependsOn: [], writeScope: [], acceptance: 'Observation compacted' }] },
    toolCallRole: 'researcher',
    toolCall: { name: 'readFile', arguments: { path: 'plugin.json' } }
  });
  const largeResult = await collect(largeFake.handlers()['wf.startTurn'](request({ turnId: 'turn-large-evidence', preChat: false, enableTeamChat: false })));
  const largeTask = largeResult.events.at(-1).workflowState.tasks.find(task => task.id === 'read-large');
  assert.equal(largeTask.status, 'completed');
  const observation = largeTask.evidence.find(item => item.includes('"tool":"readFile"'));
  assert(observation);
  assert(observation.includes('contentPreview'));
  assert(observation.includes('contentPreviewTruncated'));
  assert(observation.includes('contentBytes'));
  assert(!observation.includes('x'.repeat(5000)));
  const readModelStart = largeFake.calls.find(call => call.method === 'host.model.start' && call.params.messages?.some(message => message.role === 'tool'));
  assert(readModelStart);
  const largeToolMessage = readModelStart.params.messages.find(message => message.role === 'tool');
  assert(largeToolMessage.content.includes('contentPreview'));
  assert(largeToolMessage.content.includes('contentBytes'));
  assert(!largeToolMessage.content.includes('x'.repeat(5000)));
}

async function testImplementerToolScopeAndQualityGates() {
  const fake = makeFakeHost({
    plan: { tasks: [{ id: 'edit', role: 'implementer', title: 'Edit source', instruction: 'Edit src/a.js', dependsOn: [], writeScope: ['src/a.js'], acceptance: 'Unit test passes' }] },
    toolCallRole: 'implementer',
    toolCall: { name: 'writeFile', arguments: { path: 'src/a.js', content: 'updated' } }
  });
  const result = await collect(fake.handlers()['wf.startTurn'](request({ preChat: false, enableTeamChat: false })));
  assert.equal(result.events.at(-1).type, 'completed');
  const executed = fake.calls.find(call => call.method === 'host.tools.execute');
  assert(executed, JSON.stringify({ events: result.events.slice(-8), calls: fake.calls.filter(call => call.method.startsWith('host.tools.')) }));
  assert.equal(executed.params.name, 'writeFile');
  assert.equal(executed.params.sessionId, 'plugin:qwq416.teamwork:session-1:turn-1:edit');
  const taskStates = result.events.at(-1).workflowState.tasks;
  assert(taskStates.some(task => task.role === 'validator'));
  assert(taskStates.some(task => task.role === 'reviewer'));

  const badFake = makeFakeHost({
    plan: { tasks: [{ id: 'edit', role: 'implementer', title: 'Edit source', instruction: 'Edit source', dependsOn: [], writeScope: ['src/a.js'], acceptance: 'Done' }] },
    toolCallRole: 'implementer',
    toolCall: { name: 'writeFile', arguments: { path: 'src/b.js', content: 'outside' } }
  });
  const badResult = await collect(badFake.handlers()['wf.startTurn'](request({ turnId: 'turn-bad', preChat: false, enableTeamChat: false })));
  assert.equal(badFake.calls.some(call => call.method === 'host.tools.execute'), false);
  assert.equal(badResult.events.at(-1).workflowState.tasks.find(task => task.id === 'edit').status, 'blocked');
}

async function testModelPoolAssignmentAndFailover() {
  const poolModule = require('../src/model-pool.cjs');
  const pool = poolModule.normalizePool({ modelPool: [
    { providerId: 'p1', model: 'm1', enabled: true, priority: 50, roles: [] },
    { providerId: 'p1', model: 'm2', enabled: true, priority: 40, roles: [] }
  ], fallbackEnabled: true, maxModelSwitches: 1 });
  const modelPool = {
    ...poolModule,
    recordModelHealth: async () => {},
    loadPool: async () => pool,
    modelCatalog: async () => ({ catalog: [
      { providerId: 'p1', id: 'm1', contextTokens: 128000, supportsTools: true, supportsVision: false, supportsReasoning: true },
      { providerId: 'p1', id: 'm2', contextTokens: 64000, supportsTools: true, supportsVision: false, supportsReasoning: true}
    ] })
  };
  const fake = makeFakeHost({ failModels: { m1: 1 }, failModelRole: 'researcher', plan: { tasks: [
    { id: 'research', role: 'researcher', title: 'Read sources', instruction: 'Read sources', dependsOn: [], writeScope: [], acceptance: 'Evidence exists' }
  ] } });
  const result = await collect(fake.handlers(modelPool)['wf.startTurn'](request({ providerId: undefined, model: undefined,preChat:false,enableTeamChat:false })));
  assert.equal(result.events.at(-1).workflowState.status, 'completed');
  const created = fake.calls.filter(call => call.method === 'host.model.create' && String(call.params.systemPrompt).includes('团队工作流中的 researcher')).map(call => call.params.model);
  assert(created.includes('m2'));
  assert(created.filter(model => model === 'm1').length >= 1);
  const assignments = result.events.at(-1).workflowState.modelAssignments;
  assert.equal(assignments.researcher.model, 'm2');
  assert.deepEqual(created.filter(model => ['m1','m2'].includes(model)).slice(0,2),['m1','m2']);
  assert.equal(assignments.researcher.failedModels.includes('p1:m1'), true);

  const retryPool = poolModule.normalizePool({ modelPool: [
    {providerId:'p1',model:'m1',enabled:true,priority:90,roles:[]},
    {providerId:'p1',model:'m2',enabled:true,priority:80,roles:[]},
    {providerId:'p1',model:'m3',enabled:true,priority:70,roles:[]},
    {providerId:'p1',model:'m4',enabled:true,priority:60,roles:[]}
  ],fallbackEnabled:true,maxModelSwitches:2});
  const retryCatalog=retryPool.modelPool.map(entry=>({providerId:'p1',id:entry.model,contextTokens:128000,supportsTools:true,supportsVision:false,supportsReasoning:true}));
  const retryModels={...modelPool,loadPool:async()=>retryPool,modelCatalog:async()=>({catalog:retryCatalog})};
  const retryFake=makeFakeHost({failModels:{m1:1,m2:1,m3:1},failModelRole:'researcher',plan:{tasks:[
    {id:'retry-research',role:'researcher',title:'Retry after pool fallthrough',instruction:'Retry research using a fresh selection window',dependsOn:[],writeScope:[],acceptance:'Research passes'}
  ]}});
  const retried=await collect(retryFake.handlers(retryModels)['wf.startTurn'](request({turnId:'fresh-model-window',providerId:undefined,model:undefined,preChat:false,enableTeamChat:false})));
  const retryState=retried.events.at(-1).workflowState;
  assert.equal(retryState.status,'completed',JSON.stringify(retryState));
  const retryCreated=retryFake.calls.filter(call=>call.method==='host.model.create' && String(call.params.systemPrompt).includes('团队工作流中的 researcher')).map(call=>call.params.model);
  assert.deepEqual(retryCreated.filter(name=>['m1','m2','m3','m4'].includes(name)),['m1','m2','m3','m4']);
  assert.equal(retryState.modelAssignments.researcher.model,'m4');

  const pinnedPool = poolModule.normalizePool({ modelPool: [
    { providerId: 'p1', model: 'm1', enabled: true, priority: 50, roles: [] },
    { providerId: 'p1', model: 'm2', enabled: true, priority: 40, roles: ['coordinator', 'researcher', 'validator', 'reviewer', 'integrator'] }
  ], fallbackEnabled: true, maxModelSwitches: 1 });
  const pinnedModelPool = {
    ...modelPool,
    loadPool: async () => pinnedPool,
    modelCatalog: async () => ({ catalog: [
      { providerId: 'p1', id: 'm1', contextTokens: 128000, supportsTools: true, supportsVision: false, supportsReasoning: true },
      { providerId: 'p1', id: 'm2', contextTokens: 256000, supportsTools: true, supportsVision: false, supportsReasoning: true }
    ] })
  };
  const pinnedFake = makeFakeHost({ plan: { tasks: [{ id: 'implement', role: 'implementer', title: 'Implement', instruction: 'Implement fixture', dependsOn: [], writeScope: ['src/fixture.js'], acceptance: 'Implementation checked' }] } });
  const pinnedResult = await collect(pinnedFake.handlers(pinnedModelPool)['wf.startTurn'](request({ providerId: 'p1', model: 'm2', preChat: false, enableTeamChat: false })));
  assert.equal(pinnedResult.events.at(-1).workflowState.status, 'completed');
  assert.equal(pinnedResult.events.at(-1).workflowState.providerId, 'p1');
  assert.equal(pinnedResult.events.at(-1).workflowState.model, 'm2');
  const pinnedAssignments = pinnedResult.events.at(-1).workflowState.modelAssignments;
  assert.equal(pinnedAssignments.coordinator.model, 'm2');
  assert.equal(pinnedAssignments.implementer.model, 'm2');
  assert.equal(pinnedAssignments.reviewer.model, 'm2');
  assert(pinnedFake.calls.filter(call => call.method === 'host.model.create').every(call => call.params.model === 'm2'));

  const exhaustedPool = poolModule.normalizePool({ modelPool: [
    { providerId: 'p1', model: 'm1', enabled: true, priority: 50, roles: [] },
    { providerId: 'p1', model: 'm2', enabled: true, priority: 40, roles: [] }
  ], fallbackEnabled: true, maxModelSwitches: 2 });
  const exhaustedModelPool = {
    loadPool: async () => exhaustedPool,
    modelCatalog: async () => ({ catalog: [
      { providerId: 'p1', id: 'm1', contextTokens: 128000, supportsTools: true, supportsVision: false, supportsReasoning: true },
      { providerId: 'p1', id: 'm2', contextTokens: 64000, supportsTools: true, supportsVision: false, supportsReasoning: true}
    ] }),
    chooseModel: poolModule.chooseModel,
    markFailure: poolModule.markFailure,
    markSuccess: poolModule.markSuccess
  };
  const exhaustedFake = makeFakeHost({ failModels: { m1: 1, m2: 1 }, failModelRole: 'coordinator' });
  const recoveredChat = await exhaustedFake.handlers(exhaustedModelPool)['team.chat']({ topic: '模型冷却后恢复', participants: ['coordinator', 'researcher'], maxRounds: 2 });
  assert.equal(recoveredChat.ok, true, JSON.stringify(recoveredChat));
  assert.notEqual(recoveredChat.status, 'blocked');
  assert(recoveredChat.events.some(event => String(event.chunk).includes('冷却期')));
  assert(recoveredChat.modelAssignments.coordinator.model === 'm1' || recoveredChat.modelAssignments.coordinator.model === 'm2');

  const cooldownPool = poolModule.normalizePool({modelPool:[
    {providerId:'p1',model:'planner',enabled:true,priority:95,contextTokens:128000,supportsTools:true,roles:['coordinator']},
    {providerId:'p1',model:'cool',enabled:true,priority:90,contextTokens:128000,supportsTools:true,roles:['researcher'],cooldownUntil:Date.now()+3000},
    {providerId:'p1',model:'warm',enabled:true,priority:80,contextTokens:128000,supportsTools:true,roles:['researcher'],cooldownUntil:Date.now()+3000}
  ],fallbackEnabled:true,maxModelSwitches:2});
  const cooldownModule={...modelPool,loadPool:async()=>cooldownPool,modelCatalog:async()=>({catalog:cooldownPool.modelPool.map(item=>({providerId:'p1',id:item.model,contextTokens:128000,supportsTools:true,supportsVision:false,supportsReasoning:true}))})};
  const cooldownFake=makeFakeHost({plan:{tasks:[{id:'cooldown',role:'researcher',title:'Wait for cooled model',instruction:'Use the eligible candidate',dependsOn:[],writeScope:[],acceptance:'Candidate selected'}]}});
  const cooldownRun=await collect(cooldownFake.handlers(cooldownModule)['wf.startTurn'](request({turnId:'cooldown-budget',executionBudgetMs:1000,preChat:false,enableTeamChat:false,providerId:undefined,model:undefined})));
  const cooldownState=cooldownRun.events.at(-1).workflowState;
  assert.equal(cooldownState.status,'paused',JSON.stringify(cooldownState));
  assert.equal(cooldownState.pauseReason,'execution_budget');
  assert.equal(cooldownState.tasks[0].status,'ready');
}

async function testSessionConcurrencyGuard() {
  const fake = makeFakeHost({ cancelWhenWorkerReads: true, plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Long read', instruction: 'Read slowly', dependsOn: [], writeScope: [], acceptance: 'Read complete' }] } });
  const handlers = fake.handlers();
  const generator = handlers['wf.startTurn'](request({ turnId: 'turn-one' }));
  const collecting = collect(generator);
  await fake.workerReadStartedPromise;
  await assert.rejects(() => collect(handlers['wf.startTurn'](request({ turnId: 'turn-two' }))), error => error.code === 'WORKFLOW_BUSY');
  await handlers['wf.cancelTurn']({ sessionId: 'session-1', turnId: 'turn-one' });
  fake.finishWorkerRead();
  await collecting;
}

async function testContinuationAndCancellation() {
  const first = makeFakeHost({ plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Read sources', instruction: 'Read sources', dependsOn: [], writeScope: [], acceptance: 'Evidence exists' }] } });
  const initial = await collect(first.handlers()['wf.startTurn'](request({preChat:false,enableTeamChat:false})));
  const state = initial.events.at(-1).workflowState;
  const before = first.calls.length;
  const resumed = await collect(first.handlers()['wf.startTurn'](request({ userRequest: '继续', workflowState: state, turnId: 'turn-2' })));
  assert.equal(resumed.events.at(-1).type, 'completed');
  assert.equal(state.status, 'completed');
  assert.equal(resumed.events.at(-1).workflowState.status, 'blocked');
  assert.match(resumed.events.at(-1).content, /任务目标/);
  assert.equal(first.calls.length, before);

  const fake = makeFakeHost({ cancelWhenWorkerReads: true, plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Long read', instruction: 'Read slowly', dependsOn: [], writeScope: [], acceptance: 'Read complete' }] } });
  const cancelHandlers = fake.handlers();
  const generator = cancelHandlers['wf.startTurn'](request({ turnId: 'turn-cancel' }));
  const received = [];
  let complete = false;
  const collecting = (async () => { while (true) { const step = await generator.next(); if (step.done) { complete = true; return step.value; } received.push(step.value); } })();
  await fake.workerReadStartedPromise;
  const cancel = await cancelHandlers['wf.cancelTurn']({ sessionId: 'session-1', turnId: 'turn-cancel' });
  fake.finishWorkerRead();
  assert.equal(cancel.accepted, true);
  await collecting;
  assert.equal(complete, true);
  assert(received.some(event => event.type === 'completed' && event.workflowState.status === 'paused'));

  const budgetFake = makeFakeHost({ cancelWhenWorkerReads: true, plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Budget read', instruction: 'Read slowly', dependsOn: [], writeScope: [], acceptance: 'Read complete' }] } });
  const budgetHandlers = budgetFake.handlers();
  const budgetRun = collect(budgetHandlers['wf.startTurn'](request({ turnId: 'turn-budget', executionBudgetMs: 1000, preChat: false, enableTeamChat: false })));
  await budgetFake.workerReadStartedPromise;
  await new Promise(resolve => setTimeout(resolve, 1050));
  budgetFake.finishWorkerRead();
  const budgetResult = await budgetRun;
  const budgetState = budgetResult.events.at(-1).workflowState;
  assert.equal(budgetState.status, 'paused');
  assert.equal(budgetState.pauseReason, 'execution_budget');
  assert.equal(budgetState.checkpoint.persisted, true);
  assert.equal(budgetState.tasks.find(task => task.id === 'research').status, 'ready');
  assert.equal(budgetState.tasks.find(task => task.id === 'research').relayExcludedModel, 'p1:m1');
  const relayReloaded = await require('../src/checkpoints.cjs').loadCheckpoint(budgetFake.hostCall, path.join(__dirname, 'fixture'), 'session-1');
  assert.equal(relayReloaded.tasks.find(task => task.id === 'research').relayExcludedModel, 'p1:m1');
  const excludedPool = require('../src/model-pool.cjs').normalizePool({modelPool:[
    {providerId:'p1',model:'m1',enabled:true,priority:90,roles:[]},{providerId:'p1',model:'m2',enabled:true,priority:80,roles:[]}
  ],fallbackEnabled:true,maxModelSwitches:2});
  const excludedCatalog = excludedPool.modelPool.map(entry=>({providerId:entry.providerId,id:entry.model,contextTokens:128000,supportsTools:true,supportsVision:false,supportsReasoning:true}));
  assert.equal(require('../src/model-pool.cjs').chooseModel('researcher', excludedPool, excludedCatalog, null, Date.now(), {excludeModels:[relayReloaded.tasks[0].relayExcludedModel]}).model, 'm2');
  assert(budgetResult.events.at(-1).content.includes('已保存当前进度'), JSON.stringify(budgetResult.events.slice(-4)));

  const plannerToolFake=makeFakeHost({hangPlannerTool:true,coordinatorToolThenPlan:true,plan:{tasks:[{id:'research-plan-resume',role:'researcher',title:'Research after planner inspection',instruction:'Read metadata',dependsOn:[],writeScope:[],acceptance:'A plan task is created'}]}});
  const plannerSliceRun=collect(plannerToolFake.handlers()['wf.startTurn'](request({turnId:'plan-tool-slice',executionBudgetMs:1000,preChat:false,enableTeamChat:false,providerId:undefined,model:undefined})));
  await plannerToolFake.workerReadStartedPromise;
  await new Promise(resolve=>setTimeout(resolve,1100));
  plannerToolFake.finishPlannerTool();
  const plannerSliceResult=await plannerSliceRun;
  const planState=plannerSliceResult.events.at(-1).workflowState;
  assert.equal(planState.status,'paused',JSON.stringify(planState));
  assert.equal(planState.tasks.length,0);
  const continuedPlan=await collect(plannerToolFake.handlers()['wf.startTurn'](request({turnId:'plan-tool-resumed',userRequest:planState.goal,relayTurnId:planState.turnId,executionBudgetMs:105000,preChat:false,enableTeamChat:false,providerId:undefined,model:undefined})));
  assert.notEqual(continuedPlan.events.at(-1).workflowState.errorCode,'PLAN_INVALID',JSON.stringify(continuedPlan.events.at(-1).workflowState));
  assert.equal(continuedPlan.events.at(-1).workflowState.tasks.some(task=>task.id==='research-plan-resume'),true,JSON.stringify(continuedPlan.events.at(-1).workflowState));

  const preChatFake=makeFakeHost({groupChatProtocol:true,hangGroupChatMethod:'host.model.start',hangGroupChatRole:'researcher',plan:{tasks:[{id:'prechat-resume-research',role:'researcher',title:'Research after discussion',instruction:'Proceed after restored discussion',dependsOn:[],writeScope:[],acceptance:'Task completed'}]}});
  const preChatSlice=collect(preChatFake.handlers()['wf.startTurn'](request({turnId:'prechat-slice',executionBudgetMs:1000,preChat:true,enableTeamChat:true,providerId:undefined,model:undefined})));
  await preChatFake.workerReadStartedPromise;
  await new Promise(resolve=>setTimeout(resolve,1050));
  const preChatFirst=await preChatSlice;
  const preChatState=preChatFirst.events.at(-1).workflowState;
  assert.equal(preChatState.status,'paused',JSON.stringify(preChatState));
  assert.equal(preChatState.preChatCompleted,false);
  assert.equal(preChatState.teamChat.discussionState.status,'PAUSED');
  assert.equal(preChatState.teamChat.discussionState.round,1);
  assert.equal(preChatState.teamChat.discussionState.messages[0].from,'coordinator');
  const preChatContinued=await collect(preChatFake.handlers()['wf.startTurn'](request({turnId:'prechat-resumed',userRequest:preChatState.goal,relayTurnId:preChatState.turnId,executionBudgetMs:105000,preChat:true,enableTeamChat:true,providerId:undefined,model:undefined})));
  const preChatFinal=preChatContinued.events.at(-1).workflowState;
  assert.equal(preChatFinal.status,'paused',JSON.stringify(preChatFinal));
  assert.equal(preChatFinal.preChatCompleted,false,JSON.stringify(preChatFinal));
  assert.equal(preChatFinal.teamChat.discussion.status,'FORCED_STOP',JSON.stringify(preChatFinal.teamChat.discussion));
  assert.equal(preChatFinal.teamChat.discussionState.round,8);
  assert.equal(preChatFinal.tasks.some(task=>task.id==='prechat-resume-research'),true);

  const hungReadFake = makeFakeHost({ hangWorkerRead: true, plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Hung read', instruction: 'Read slowly', dependsOn: [], writeScope: [], acceptance: 'Read complete' }] } });
  const hungReadHandlers = hungReadFake.handlers();
  const hungReadRun = collect(hungReadHandlers['wf.startTurn'](request({ turnId: 'turn-hung-read', executionBudgetMs: 1000, preChat: false, enableTeamChat: false })));
  await hungReadFake.workerReadStartedPromise;
  const hungReadResult = await Promise.race([
    hungReadRun,
    new Promise((_, reject) => setTimeout(() => reject(new Error('workflow did not stop after execution budget')), 3000))
  ]);
  const hungReadState = hungReadResult.events.at(-1).workflowState;
  assert.equal(hungReadState.status, 'paused');
  assert.equal(hungReadState.pauseReason, 'execution_budget');
  assert.equal(hungReadState.checkpoint.persisted, true);
  assert(hungReadFake.calls.some(call => call.method === 'host.model.cancel'));

  for (const method of ['host.model.create', 'host.model.start', 'host.model.read', 'host.model.listProviders', 'host.tools.list']) {
    const hungRpcFake = makeFakeHost({
      ...(method === 'host.model.listProviders' || method === 'host.tools.list' ? { hangHostMethod: method } : { hangModelMethod: method }),
      plan: { tasks: [{ id: 'research', role: 'researcher', title: 'Hung RPC', instruction: 'Read slowly', dependsOn: [], writeScope: [], acceptance: 'Read complete' }] }
    });
    const hungRpcHandlers = hungRpcFake.handlers();
    const hungRpcRun = collect(hungRpcHandlers['wf.startTurn'](request({ turnId: `turn-${method}`, executionBudgetMs: 1000, preChat: false, enableTeamChat: false })));
    await hungRpcFake.workerReadStartedPromise;
    const hungRpcResult = await Promise.race([
      hungRpcRun,
      new Promise((_, reject) => setTimeout(() => reject(new Error(`${method} did not stop after execution budget`)), 3000))
    ]);
    const hungRpcState = hungRpcResult.events.at(-1).workflowState;
    assert.equal(hungRpcState.status, 'paused');
    assert.equal(hungRpcState.pauseReason, 'execution_budget');
    assert.equal(hungRpcState.checkpoint.persisted, true);
    assert.equal(hungRpcState.planError, undefined);
    assert.equal(hungRpcState.errorCode, undefined);
    assert.equal(hungRpcState.error, undefined);
    if (method === 'host.model.start') assert(hungRpcFake.calls.some(call => call.method === 'host.model.close'));
  }
  console.log('PASS budget expiry interrupts pending startup/model RPCs and persists checkpoint where initialized');
}

async function main() {
  await testTaskGraphValidation();
  await testBatchingAndGates();
  await testContinuationAndScopes();
  await testCompleteWorkflow();
  await testImplementerToolScopeAndQualityGates();
  await testModelPoolAssignmentAndFailover();
  await testSessionConcurrencyGuard();
  await testContinuationAndCancellation();
  console.log('PASS task graph validation');
  console.log('PASS dependency batching and mandatory quality gates');
  console.log('PASS continuation detection and write scopes');
  console.log('PASS streamed workflow and role-scoped tools');
  console.log('PASS implementer write-scope enforcement');
  console.log('PASS role model assignment, model-pool failover, and final-error preservation');
  console.log('PASS same-session concurrency guard');
  console.log('PASS continuation and cancellation');
}

main().catch(error => { console.error(error.stack || error); process.exitCode = 1; });

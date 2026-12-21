'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const {
  DEFAULT_MAX_ROUNDS,
  TeamChatBus,
  CircuitBreaker,
  GroupChatOrchestrator,
  parseAgentChatMessage
} = require('../src/group-chat.cjs');
const {
  createWorkflowHandlers,
  resolveTeamChatConfig,
  TEAM_CHAT_TOOL_NAMES
} = require('../src/core.cjs');
const { normalizePool } = require('../src/model-pool.cjs');

const agentDir = path.join(__dirname, '..', 'agents');

async function testMessageParserAndBus() {
  const parsed = parseAgentChatMessage('```json\n{"to":["implementer"],"intent":"CRITIQUE","content":"缺少并发锁","needsReply":true}\n```', 'reviewer');
  assert.equal(parsed.from, 'reviewer');
  assert.deepEqual(parsed.to, ['implementer']);
  assert.equal(parsed.intent, 'CRITIQUE');
  assert.equal(parsed.needsReply, true);
  assert.equal(parsed.protocolFallback, false);

  const agreed = parseAgentChatMessage('{"to":["ALL"],"intent":"AGREE","content":"认可 v2","needsReply":true}', 'validator');
  assert.equal(agreed.intent, 'AGREE');
  assert.equal(agreed.needsReply, false);

  const bus = new TeamChatBus();
  bus.post({ from: 'coordinator', to: ['ALL'], intent: 'PROPOSE', content: '对齐缓存接口', round: 1, proposalVersion: 1 });
  bus.post({ from: 'implementer', to: ['reviewer'], intent: 'QUESTION', content: '是否需要文件锁？', taskId: 'impl-1' });
  assert.equal(bus.getMessagesForRole('reviewer').length, 2);
  assert.equal(bus.getMessagesForRole('validator').length, 1);
  assert.match(bus.formatTranscript(), /coordinator -> ALL \| PROPOSE/);
}

async function testGroupChatConsensusAndCircuitBreakers() {
  let step = 0;
  const script = [
    { to: ['implementer'], intent: 'PROPOSE', content: 'v1 方案：分片缓存', needsReply: true },
    { to: ['reviewer'], intent: 'REVISE', content: 'v2 方案：分片缓存 + 原子落盘', needsReply: true },
    { to: ['ALL'], intent: 'AGREE', content: 'v2 风险已消除', needsReply: false },
    { to: ['ALL'], intent: 'FINALIZE', content: '决议：采用 v2 分片缓存 + 原子落盘方案', needsReply: false }
  ];
  const orchestrator = new GroupChatOrchestrator({
    participants: ['coordinator', 'implementer', 'reviewer'],
    limits: { maxRounds: 8 },
    invokeAgent: async () => ({ text: JSON.stringify(script[step++]), tokens: 100 })
  });
  const result = await orchestrator.run('设计本地缓存方案');
  assert.equal(result.status, 'CONSENSUS');
  assert.equal(result.round, 4);
  assert.equal(result.proposalVersion, 2);
  assert.match(result.finalResult, /原子落盘/);

  // Ping-pong deadlock detection
  const breaker = new CircuitBreaker({ maxRounds: 12, maxPingPong: 2, maxStaleRounds: 10 });
  const state = { coordinator: 'coordinator', proposalVersion: 1, round: 0, totalTokens: 0, messages: [] };
  const speakers = ['implementer', 'reviewer', 'implementer', 'reviewer'];
  let verdict = { tripped: false };
  for (let i = 0; i < speakers.length; i += 1) {
    state.round += 1;
    const msg = { from: speakers[i], proposalVersion: 1, intent: 'CRITIQUE', content: `争论点 ${i}` };
    state.messages.push(msg);
    verdict = breaker.evaluate(state, msg);
  }
  assert.equal(verdict.tripped, true);
  assert.equal(verdict.action, 'INJECT_COORDINATOR');
  assert.match(verdict.reason, /乒乓死锁/);

  // Max rounds hard circuit breaker
  let loopCount = 0;
  const hardStopper = new GroupChatOrchestrator({
    participants: ['coordinator', 'researcher'],
    limits: { maxRounds: 3 },
    invokeAgent: async ({ agentId, finalizing }) => {
      loopCount += 1;
      if (finalizing) {
        return { text: JSON.stringify({ to: ['ALL'], intent: 'FINALIZE', content: '硬熔断总结', needsReply: false }), tokens: 50 };
      }
      return { text: JSON.stringify({ to: [agentId === 'coordinator' ? 'researcher' : 'coordinator'], intent: 'QUESTION', content: `追问 ${loopCount}`, needsReply: true }), tokens: 50 };
    }
  });
  const stopped = await hardStopper.run('无休止提问测试');
  assert.equal(stopped.status, 'FORCED_STOP');
  assert.equal(stopped.round, 3);
  assert.equal(stopped.messages.length, 3);
  assert.equal(loopCount, 3);
  assert.equal(stopped.finalResult, '硬熔断总结');
}

async function testFairnessAndStrictBudgets() {
  const calls = [];
  const makeChat = (limits = {}) => new GroupChatOrchestrator({
    participants: ['coordinator', 'researcher', 'reviewer'],
    limits: {maxRounds: 4, ...limits},
    invokeAgent: async ({agentId, finalizing, round}) => {
      calls.push({agentId, round, finalizing});
      const message = finalizing
        ? {to: ['ALL'], intent: 'FINALIZE', content: '保留未决审查条件', needsReply: false}
        : {to: agentId === 'coordinator' ? ['researcher', 'reviewer'] : ['coordinator'],
          intent: agentId === 'coordinator' ? 'PROPOSE' : 'CRITIQUE', content: `第${round}轮意见`, needsReply: true};
      return {text: JSON.stringify(message), tokens: 100};
    }
  });
  const chat = makeChat();
  const result = await chat.run('公平调度');
  assert.deepEqual(calls.map(call => call.agentId), ['coordinator', 'researcher', 'reviewer', 'coordinator']);
  assert.equal(result.status, 'FORCED_STOP');
  assert.equal(result.round, 4);
  assert.equal(result.messages.length, 4);
  assert.equal(result.totalTokens, 400);
  assert(result.messages.every(message => message.round <= 4));
  assert.equal(result.messages.at(-1).tokenUsage, 100);
  calls.length = 0;
  const resumed = await makeChat().run('公平调度', {restoredState: result});
  assert.equal(calls.length, 0);
  assert.equal(resumed.round, 4);
  assert.equal(resumed.status, 'FORCED_STOP');
  const partial = {...result, round: 2, totalTokens: 200, messages: result.messages.slice(0, 2), speakerQueue: ['coordinator', 'reviewer'], finalResult: ''};
  const resumedPartial = await makeChat().run('公平调度', {restoredState: partial});
  assert.deepEqual(calls.map(call => call.agentId), ['reviewer', 'coordinator']);
  assert.equal(resumedPartial.round, 4);
  calls.length = 0;
  const paused = await makeChat().run('暂停', {shouldAbort: () => true});
  assert.equal(paused.status, 'PAUSED');
  assert.equal(calls.length, 0);
  const minRounds = await makeChat({maxRounds: 2}).run('最小预算');
  assert.equal(minRounds.round, 2);
  assert.equal(minRounds.messages.length, 2);
  assert.equal(calls.length, 2);
  calls.length = 0;
  const exhausted = await makeChat({maxTotalTokens: 1000}).run('恢复Token耗尽', {restoredState: {...partial, totalTokens: 1000}});
  assert.equal(exhausted.status, 'FORCED_STOP');
  assert.equal(calls.length, 0);
  const tokenChat = new GroupChatOrchestrator({
    participants: ['coordinator', 'researcher'], limits: {maxRounds: 4, maxTotalTokens: 1000},
    invokeAgent: async () => {
      calls.push('token');
      return {text: JSON.stringify({intent: 'PROPOSE', to: ['ALL'], content: '预算耗尽', needsReply: true}), tokens: 1000};
    }
  });
  const tokenStopped = await tokenChat.run('预算');
  assert.equal(calls.length, 1);
  assert.equal(tokenStopped.round, 1);
  assert.equal(tokenStopped.status, 'FORCED_STOP');
  let prematureCalls = 0;
  const premature = new GroupChatOrchestrator({
    participants: ['coordinator', 'researcher'], limits: {maxRounds: 4},
    invokeAgent: async ({agentId, finalizing}) => {
      prematureCalls += 1;
      return {text: JSON.stringify({intent: agentId === 'coordinator' || finalizing ? 'FINALIZE' : 'CRITIQUE', to: ['ALL'], content: '尚未形成方案共识', needsReply: false}), tokens: 1};
    }
  });
  const prematureResult = await premature.run('未签字结案');
  assert.equal(prematureCalls, 4);
  assert.equal(prematureResult.status, 'FORCED_STOP');
  console.log('PASS fairness, strict round/token budgets, resume, cancellation, and consensus guard');
}

async function testDefaultConfigAndManualToggle() {
  const pool = normalizePool({});
  assert.equal(pool.preChatEnabled, true);
  assert.equal(pool.teamChatEnabled, true);
  assert.equal(pool.chatMaxRounds, DEFAULT_MAX_ROUNDS);

  const disabledPool = normalizePool({ preChatEnabled: false, teamChatEnabled: false, chatMaxRounds: 12 });
  assert.equal(disabledPool.preChatEnabled, false);
  assert.equal(disabledPool.teamChatEnabled, false);
  assert.equal(disabledPool.chatMaxRounds, 12);

  assert.equal(resolveTeamChatConfig({}, pool).preChatEnabled, true);
  assert.equal(resolveTeamChatConfig({ preChat: false }, pool).preChatEnabled, false);
  assert.equal(resolveTeamChatConfig({ preChat: true, chatMaxRounds: 6 }, disabledPool).preChatEnabled, true);
  assert.equal(resolveTeamChatConfig({ preChat: true, chatMaxRounds: 6 }, disabledPool).chatMaxRounds, 6);
}

async function testInProcessPeerAskAndPreChatToggle() {
  const hostToolExecutions = [];
  let handleId = 0;
  let streamId = 0;
  const handles = new Map();
  const streams = new Map();
  let implAsked = false;
  let discussionTurns = 0;
  let failingModel = '';
  const modelSelections = [];

  async function hostCall(method, params = {}) {
    if (method === 'host.model.listProviders') return { providers: [{ id: 'p1', name: 'P1', enabled: true, hasKey: true, isPlugin: false, isDefault: true, defaultModel: 'm1', selectedModel: 'm1' }] };
    if (method === 'host.model.listModels') return { providerId: 'p1', models: [{ id: 'm1', displayName: 'M1', supportsTools: true, supportsVision: false }] };
    if (method === 'host.tools.list') return { tools: [
      { name: 'readFile', type: 'builtin', description: 'read', inputSchema: { type: 'object', properties: {} } },
      { name: 'writeFile', type: 'builtin', description: 'write', inputSchema: { type: 'object', properties: {} } }
    ] };
    if (method === 'host.model.create') {
      if (failingModel && params.model === failingModel) {
        failingModel = '';
        throw Object.assign(new Error(`simulated model failure: ${params.model}`), {code: 'MODEL_UNAVAILABLE'});
      }
      modelSelections.push({ providerId: params.providerId, model: params.model });
      const id = `h-${++handleId}`;
      const sys = String(params.systemPrompt || '');
      const role = (sys.match(/团队工作流中的 ([a-z]+)/) || [])[1] || 'unknown';
      const isGroupChat = sys.includes('团队多角色讨论会');
      const isPeerQa = sys.includes('发起实时咨询');
      handles.set(id, { role, isGroupChat, isPeerQa });
      return { handle: { id } };
    }
    if (method === 'host.model.start') {
      const h = handles.get(params.handleId);
      const id = `s-${++streamId}`;
      let final;
      if (h.isGroupChat) {
        discussionTurns += 1;
        if (discussionTurns === 1) {
          final = { content: JSON.stringify({ to: ['implementer'], intent: 'PROPOSE', content: 'v1：请先确认文件接口', needsReply: true }), usage: { input: 10, output: 10 } };
        } else if (h.role !== 'coordinator') {
          final = { content: JSON.stringify({ to: ['ALL'], intent: 'AGREE', content: '接口清晰，已确认', needsReply: false }), usage: { input: 10, output: 10 } };
        } else {
          final = { content: JSON.stringify({ to: ['ALL'], intent: 'FINALIZE', content: '讨论会决议：接口冻结，开始执行', needsReply: false }), usage: { input: 10, output: 10 } };
        }
      } else if (h.isPeerQa) {
        final = { content: '经核实，导出函数名必须为 createCacheStore。', usage: { input: 5, output: 8 } };
      } else if (h.role === 'coordinator') {
        final = { content: JSON.stringify({ tasks: [
          { id: 'impl-1', role: 'implementer', title: 'Implement cache', instruction: 'Write cache module', dependsOn: [], writeScope: ['src/cache.js'], acceptance: 'Done' }
        ] }), usage: { input: 10, output: 15 } };
      } else if (h.role === 'implementer' && !implAsked) {
        implAsked = true;
        assert(params.tools.some(t => t.name === 'team_ask_agent'));
        assert(params.tools.every(t => !t.name.startsWith('plugin__')));
        final = {
          content: '',
          toolCalls: [{ id: 'ask-1', name: 'team_ask_agent', arguments: { targetRole: 'researcher', question: '缓存模块导出的函数名是什么？' } }],
          usage: { input: 5, output: 5 }
        };
      } else if (h.role === 'integrator') {
        final = { content: 'INTEGRATED_WITH_CHAT', usage: { input: 5, output: 5 } };
      } else {
        final = { content: JSON.stringify({ outcome: 'pass', summary: `${h.role} done`, evidence: ['verified'], changedFiles: [], nextAction: '' }), usage: { input: 5, output: 5 } };
      }
      streams.set(id, { final });
      return { streamId: id };
    }
    if (method === 'host.model.read') {
      const s = streams.get(params.streamId);
      return { done: true, status: 'success', cursor: 1, events: [], final: s.final };
    }
    if (method === 'host.model.close' || method === 'host.model.cancel') return { ok: true };
    if (method === 'host.tools.execute') {
      hostToolExecutions.push(params.name);
      return { status: 'success', data: { ok: true } };
    }
    if (method === 'host.fs.read') return null;
    if (method === 'host.fs.mkdir' || method === 'host.fs.write') return { ok: true };
    throw new Error(`unexpected hostCall: ${method}`);
  }

  const handlers = createWorkflowHandlers({ hostCall, emitWorkflowEvent: () => {}, agentDir });

  // 1. Default run: preChat enabled + implementer calls team_ask_agent in-process
  const events1 = [];
  for await (const ev of handlers['wf.startTurn']({
    sessionId: 'chat-session-1', turnId: 't1', userRequest: '实现缓存模块', workspacePath: path.join(__dirname, 'fixture')
  })) {
    events1.push(ev);
  }
  const final1 = events1.at(-1);
  assert.equal(final1.workflowState.status, 'completed');
  assert.equal(final1.workflowState.preChatCompleted, true);
  assert.equal(final1.workflowState.teamChat.discussion.status, 'CONSENSUS');
  assert(final1.workflowState.teamChat.messages.some(m => m.from === 'implementer' && m.to.includes('researcher') && m.intent === 'QUESTION'));
  assert(final1.workflowState.teamChat.messages.some(m => m.from === 'researcher' && m.to.includes('implementer') && m.intent === 'ANSWER' && m.content.includes('createCacheStore')));
  assert.equal(hostToolExecutions.some(name => TEAM_CHAT_TOOL_NAMES.has(name)), false);

  // 2. Manual opt-out: preChat: false skips kickoff discussion
  const beforeTurns = discussionTurns;
  const events2 = [];
  for await (const ev of handlers['wf.startTurn']({
    sessionId: 'chat-session-2', turnId: 't2', userRequest: '跳过讨论会直接执行', preChat: false, workspacePath: path.join(__dirname, 'fixture')
  })) {
    events2.push(ev);
  }
  assert.equal(discussionTurns, beforeTurns);
  assert.equal(events2.at(-1).workflowState.preChatCompleted, false);

  // 3. Standalone team.chat
  discussionTurns = 0;
  const chatRes = await handlers['team.chat']({
    topic: '评审缓存架构',
    participants: ['coordinator', 'implementer'],
    maxRounds: 6
  });
  assert.equal(chatRes.ok, true);
  assert.equal(chatRes.status, 'CONSENSUS');
  assert.equal(chatRes.execution, 'in-process');
  assert.equal(chatRes.subagents, 0);

  const poolModule = require('../src/model-pool.cjs');
  const requestedPool = poolModule.normalizePool({ modelPool: [
    {providerId: 'pool-provider', model: 'pool-model', enabled: true, priority: 80, roles: ['researcher'], contextTokens: 128000, supportsTools: false, supportsReasoning: true},
    {providerId: 'fallback-provider', model: 'fallback-model', enabled: true, priority: 70, roles: ['coordinator', 'researcher'], contextTokens: 128000, supportsTools: true, supportsReasoning: true}
  ], fallbackEnabled: true, maxModelSwitches: 2 });
  const pinnedHandlers = createWorkflowHandlers({
    hostCall,
    emitWorkflowEvent: () => {},
    agentDir,
    modelPool: {
      ...poolModule,
      loadPool: async () => requestedPool,
      modelCatalog: async () => ({catalog: [
        {providerId: 'pool-provider', id: 'pool-model', contextTokens: 128000, supportsTools: false, supportsVision: false, supportsReasoning: true},
        {providerId: 'fallback-provider', id: 'fallback-model', contextTokens: 128000, supportsTools: true, supportsVision: false, supportsReasoning: true}
      ]}),
      recordModelHealth: async () => {}
    }
  });
  modelSelections.length = 0;
  discussionTurns = 0;
  const pinnedChat = await pinnedHandlers['team.chat']({
    topic: '验证显式模型池选择', participants: ['coordinator', 'researcher', 'reviewer'], maxRounds: 8,
    providerId: 'pool-provider', model: 'pool-model'
  });
  assert.equal(pinnedChat.ok, true);
  assert(modelSelections.length >= 2);
  assert(modelSelections.every(item => item.providerId === 'pool-provider' && item.model === 'pool-model'));
  assert(Object.values(pinnedChat.modelAssignments).every(item => item.providerId === 'pool-provider' && item.model === 'pool-model'));

  modelSelections.length = 0;
  failingModel = 'pool-model';
  await assert.rejects(pinnedHandlers['team.chat']({
    topic: '固定模型故障时不切换', participants: ['coordinator', 'researcher'], maxRounds: 4,
    providerId: 'pool-provider', model: 'pool-model'
  }), error => error.code === 'MODEL_UNAVAILABLE');
  assert.equal(modelSelections.length, 0);

  await assert.rejects(pinnedHandlers['team.chat']({
    topic: '显式选择不在模型池', participants: ['coordinator', 'researcher'], maxRounds: 4,
    providerId: 'missing-provider', model: 'missing-model'
  }), error => error.code === 'MODEL_SELECTION_UNAVAILABLE');

  const emptyPoolHandlers = createWorkflowHandlers({
    hostCall,
    emitWorkflowEvent: () => {},
    agentDir,
    modelPool: {
      ...poolModule,
      loadPool: async () => poolModule.normalizePool({}),
      modelCatalog: async () => ({catalog: []})
    }
  });
  await assert.rejects(emptyPoolHandlers['team.chat']({
    topic: '模型池为空时拒绝隐式回退', participants: ['coordinator', 'researcher'], maxRounds: 4,
    providerId: 'pool-provider', model: 'pool-model'
  }), error => error.code === 'MODEL_SELECTION_UNAVAILABLE');
}

async function main() {
  await testMessageParserAndBus();
  await testGroupChatConsensusAndCircuitBreakers();
  await testFairnessAndStrictBudgets();
  await testDefaultConfigAndManualToggle();
  await testInProcessPeerAskAndPreChatToggle();
  console.log('PASS group chat protocol, circuit breakers, peer Q&A, and preChat toggle');
}

main().catch(error => { console.error(error.stack || error); process.exitCode = 1; });

'use strict';

const crypto = require('node:crypto');
const { definePlugin, emitWorkflowEvent, hostCall } = require('@jieapi/plugin-sdk');
const { createWorkflowHandlers } = require('./core.cjs');
const { loadPool, savePool, normalizePool, ROLES, chooseModel } = require('./model-pool.cjs');

function poolCatalog(pool) {
  return pool.modelPool.map(entry => ({
    providerId: entry.providerId,
    id: entry.model,
    contextTokens: entry.contextTokens,
    supportsTools: entry.supportsTools,
    supportsVision: entry.supportsVision,
    supportsReasoning: entry.supportsReasoning,
    displayName: entry.displayName
  }));
}

function modelAssignments(pool) {
  const catalog = poolCatalog(pool);
  const assignments = {};
  for (const role of ROLES) {
    try { assignments[role] = chooseModel(role, pool, catalog, pool.assignments[role]); }
    catch (error) { assignments[role] = { error: error.message, code: error.code || 'MODEL_POOL_EMPTY' }; }
  }
  return assignments;
}

async function readModelStatus() {
  const pool = await loadPool(hostCall);
  return { pool, assignments: modelAssignments(pool) };
}

async function savedModelCatalog() {
  const pool = await loadPool(hostCall);
  return { catalog: poolCatalog(pool) };
}

const workflowHandlers = createWorkflowHandlers({
  hostCall,
  emitWorkflowEvent,
  modelPool: { loadPool, savePool, normalizePool, chooseModel, modelCatalog: savedModelCatalog }
});

function compactWorkflowState(state) {
  if (!state || typeof state !== 'object') return null;
  return {
    status: state.status || '',
    goal: state.goal || '',
    nextAction: state.nextAction || '',
    terminalReason: state.terminalReason || '',
    planError: state.planError || null,
    checkpoint: state.checkpoint || null,
    modelAssignments: state.modelAssignments || {},
    teamChat: state.teamChat ? {
      enabled: state.teamChat.enabled !== false,
      preChatEnabled: state.teamChat.preChatEnabled !== false,
      maxRounds: state.teamChat.maxRounds ?? 8,
      discussion: state.teamChat.discussion || null,
      messageCount: Array.isArray(state.teamChat.messages) ? state.teamChat.messages.length : 0
    } : null,
    tasks: Array.isArray(state.tasks) ? state.tasks.map(task => ({
      id: task.id, role: task.role, title: task.title, status: task.status,
      model: task.modelAssignment?.model || '', error: task.error || ''
    })) : []
  };
}

async function runTeamWorkflowTool(args = {}) {
  const workspacePath = typeof args.workspacePath === 'string' && args.workspacePath.trim()
    ? args.workspacePath.trim()
    : (process.env.AICODE_WORKSPACE || process.cwd());
  const sessionId = typeof args.sessionId === 'string' && args.sessionId.trim()
    ? args.sessionId.trim().slice(0, 256)
    : `plugin:qwq416.teamwork:${crypto.createHash('sha256').update(workspacePath).digest('hex').slice(0, 24)}`;
  const turnId = typeof args.turnId === 'string' && args.turnId.trim()
    ? args.turnId.trim().slice(0, 256)
    : `team-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
  const userRequest = typeof args.userRequest === 'string' ? args.userRequest.trim().slice(0, 6000) : '';
  if (!userRequest) throw new Error('team-run 需要 userRequest');
  const request = {
    sessionId,
    turnId,
    userRequest,
    mode: typeof args.mode === 'string' ? args.mode : 'build',
    workspacePath,
    ...(typeof args.providerId === 'string' && args.providerId ? { providerId: args.providerId } : {}),
    ...(typeof args.model === 'string' && args.model ? { model: args.model } : {}),
    ...(typeof args.reasoningEffort === 'string' && args.reasoningEffort ? { reasoningEffort: args.reasoningEffort } : {}),
    ...(typeof args.enableTeamChat === 'boolean' ? { enableTeamChat: args.enableTeamChat } : {}),
    ...(typeof args.preChat === 'boolean' ? { preChat: args.preChat } : {}),
    ...(Number.isFinite(Number(args.chatMaxRounds)) ? { chatMaxRounds: Number(args.chatMaxRounds) } : {}),
    executionBudgetMs: typeof args.executionBudgetMs === 'number' && Number.isFinite(args.executionBudgetMs)
      ? args.executionBudgetMs : 105000,
    ...(Array.isArray(args.recentMessages) ? { recentMessages: args.recentMessages.slice(-8) } : {}),
    ...(args.relayTurnId ? {relayTurnId: args.relayTurnId} : {}),
    ...(args.relayProgress ? {relayProgress: args.relayProgress} : {}),
    ...(Number.isInteger(args.relayStalls) ? {relayStalls: args.relayStalls} : {}),
    ...(args.relayChat === true ? {relayChat: true} : {}),
    ...(args.relayProgress ? {relayProgress: args.relayProgress} : {}),
    ...(Number.isInteger(args.relayStalls) ? {relayStalls: args.relayStalls} : {}),
    ...(args.relayChat === true ? {relayChat: true} : {}),
    ...(args.relayProgress ? {relayProgress: args.relayProgress} : {}),
    ...(Number.isInteger(args.relayStalls) ? {relayStalls: args.relayStalls} : {}),
    ...(args.relayChat === true ? {relayChat: true} : {})
  };
  const events = [];
  let latestAssistant = '';
  let finalEvent = null;
  let failedEvent = null;
  try {
    for await (const event of workflowHandlers['wf.startTurn'](request)) {
      if (event?.type === 'assistant.message' && typeof event.content === 'string') latestAssistant = event.content;
      if (event?.type === 'completed') finalEvent = event;
      if (event?.type === 'failed') failedEvent = event;
      if (event && typeof event === 'object') {
        events.push({
          type: event.type,
          toolName: event.toolName || '',
          callId: event.callId || '',
          status: event.status || '',
          chunk: typeof event.chunk === 'string' ? event.chunk.slice(0, 600) : ''
        });
      }
    }
  } catch (error) {
    return {
      ok: false,
      workflowId: 'qwq416.teamwork:team',
      execution: 'in-process',
      subagents: 0,
      error: String(error?.message || error),
      code: error?.code || 'WORKFLOW_FAILED',
      events: events.slice(-50)
    };
  }
  const state = finalEvent?.workflowState || failedEvent?.workflowState || null;
  const status = state?.status || (failedEvent ? 'failed' : 'completed');
  if (status === 'paused' && state.pauseReason === 'execution_budget') {
    const progress = [state.tasks.length, state.tasks.filter(t => t.status === 'completed').length,
      state.teamChat?.discussionState?.round || state.teamChat?.discussion?.rounds || 0, !!state.preChatCompleted, !!state.finalizationPending].join(':');
    const stalls = args.relayProgress === progress ? (Number(args.relayStalls) || 0) + 1 : 0;
    const base = { workflowId: 'qwq416.teamwork:team', execution: 'in-process', subagents: 0, summary: compactWorkflowState(state) };
    if (!state.checkpoint?.persisted || stalls >= 2) {
      const error = stalls >= 2 ? '连续两段没有进展，已停止重复调度。' : '检查点写入失败，已停止分段调度。';
      return {...base, ok: false, status: 'blocked', error, content: error, code: stalls >= 2 ? 'RELAY_STALLED' : 'CHECKPOINT_FAILED'};
    }
    const {turnId: previousTurn, ...next} = request;
    return {...base, ok: true, status: 'running', content: '任务尚未完成，主智能体请立即以 nextCall 参数调用 team-run。',
      nextCall: {...next, executionBudgetMs: Number.isFinite(Number(next.executionBudgetMs))
        ? Math.min(110000, Math.max(1000, Math.floor(Number(next.executionBudgetMs)))) : 105000,
        relayTurnId: previousTurn, relayProgress: progress, relayStalls: stalls,
        relayChat: args.relayChat || false}};
  }
  const blocked = status === 'blocked' || status === 'failed';
  const error = state?.error || failedEvent?.message || '';
  return {
    ok: !blocked,
    workflowId: 'qwq416.teamwork:team',
    execution: 'in-process',
    subagents: 0,
    status,
    ...(blocked ? { error, code: failedEvent?.code || state?.errorCode || state?.terminalReason || 'WORKFLOW_BLOCKED', recoverable: status !== 'failed' } : {}),
    content: finalEvent?.content || failedEvent?.partialContent || latestAssistant || '',
    workflowState: state,
    summary: compactWorkflowState(state),
    events: events.slice(-50)
  };
}

async function runTeamChatTool(args = {}) {
  const workspacePath = typeof args.workspacePath === 'string' && args.workspacePath.trim()
    ? args.workspacePath.trim()
    : (process.env.AICODE_WORKSPACE || process.cwd());
  const sessionId = typeof args.sessionId === 'string' && args.sessionId.trim()
    ? args.sessionId.trim().slice(0, 256)
    : `plugin:qwq416.teamwork:chat:${crypto.createHash('sha256').update(workspacePath).digest('hex').slice(0, 24)}`;
  const turnId = typeof args.turnId === 'string' && args.turnId.trim()
    ? args.turnId.trim().slice(0, 256)
    : `chat-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
  const topic = typeof args.topic === 'string' ? args.topic.trim().slice(0, 4000) : '';
  if (!topic) throw new Error('team-chat 需要 topic');
  try {
    return await workflowHandlers['team.chat']({
      ...args,
      topic,
      workspacePath,
      sessionId,
      turnId,
      executionBudgetMs: typeof args.executionBudgetMs === 'number' ? Math.min(110000, Math.max(1000, args.executionBudgetMs)) : 105000
    });
  } catch (error) {
    return {
      ok: false,
      workflowId: 'qwq416.teamwork:team-chat',
      execution: 'in-process',
      subagents: 0,
      error: String(error?.message || error),
      code: error?.code || 'TEAM_CHAT_FAILED'
    };
  }
}

// This host exposes model/tool RPC over NDJSON but has no binary bindings for them.
delete process.env.AICODE_IPC_SOCKET;
delete process.env.AICODE_IPC_TOKEN;

definePlugin({
  handlers: {
    ...workflowHandlers,
    'tools.modelStatus': async () => readModelStatus(),
    'tools.teamRun': async args => runTeamWorkflowTool(args),
    'tools.teamChat': async args => runTeamChatTool(args),
    'ui.getModelPool': async () => readModelStatus(),
    'ui.saveModelPool': async args => {
      const previous = await loadPool(hostCall);
      const requested = normalizePool(args);
      const requestedIds = new Set(requested.modelPool.map(entry => entry.id));
      const failedProviders = new Set(Array.isArray(args.catalogReadFailedProviders)
        ? args.catalogReadFailedProviders.filter(item => typeof item === 'string')
        : []);
      const preserved = previous.modelPool.filter(entry => failedProviders.has(entry.providerId) && !requestedIds.has(entry.id));
      const pool = await savePool(hostCall, {
        ...requested,
        modelPool: [...requested.modelPool, ...preserved],
        assignments: previous.assignments
      });
      return { pool, assignments: modelAssignments(pool) };
    }
  }
});

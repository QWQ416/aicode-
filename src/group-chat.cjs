'use strict';

const crypto = require('crypto');

const DEFAULT_MAX_ROUNDS = 8;
const MIN_MAX_ROUNDS = 2;
const MAX_MAX_ROUNDS = 10000;
const DEFAULT_MAX_TOTAL_TOKENS = 48000;
const DEFAULT_MAX_PING_PONG = 3;
const DEFAULT_MAX_STALE_ROUNDS = 4;
const DEFAULT_MAX_AGENT_TURNS = 5;
const MAX_CHAT_MESSAGES = 60;
const MAX_MESSAGE_CONTENT = 12000;

const VALID_INTENTS = new Set([
  'PROPOSE',
  'REVISE',
  'QUESTION',
  'ANSWER',
  'CRITIQUE',
  'AGREE',
  'BROADCAST',
  'FINALIZE'
]);

function safeText(value, max = MAX_MESSAGE_CONTENT) {
  return typeof value === 'string' ? value.trim().slice(0, max) : '';
}

function clampMaxRounds(value, fallback = DEFAULT_MAX_ROUNDS) {
  const num = Number(value);
  if (!Number.isFinite(num)) return fallback;
  const rounds = Math.floor(num);
  if (rounds === 0) return 0;
  return Math.max(MIN_MAX_ROUNDS, Math.min(MAX_MAX_ROUNDS, rounds));
}

function normalizeRecipients(to, fallback = ['ALL']) {
  const list = Array.isArray(to) ? to : (typeof to === 'string' && to.trim() ? [to] : []);
  const cleaned = [...new Set(list.map(item => safeText(item, 48)).filter(Boolean))].slice(0, 12);
  return cleaned.length ? cleaned : [...fallback];
}

/**
 * 解析子代理群聊回复的 JSON 协议（支持代码块包裹及容错降级）
 */
function parseAgentChatMessage(rawText, fallbackFrom = 'unknown') {
  const original = safeText(rawText, 12000);
  let candidate = original;
  const fenced = candidate.match(/```(?:json)?\s*([\s\S]*?)```/i);
  if (fenced) candidate = fenced[1].trim();
  const start = candidate.indexOf('{');
  const end = candidate.lastIndexOf('}');
  if (start >= 0 && end > start) {
    try {
      const parsed = JSON.parse(candidate.slice(start, end + 1));
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        const rawIntent = safeText(parsed.intent, 24).toUpperCase();
        const hasValidIntent = VALID_INTENTS.has(rawIntent);
        const content = safeText(parsed.content || parsed.message || parsed.summary || '', MAX_MESSAGE_CONTENT);
        if (hasValidIntent && content) {
          return {
            from: safeText(fallbackFrom, 48) || 'unknown',
            to: normalizeRecipients(parsed.to),
            intent: rawIntent,
            content,
            needsReply: rawIntent === 'AGREE' || rawIntent === 'FINALIZE' ? false : Boolean(parsed.needsReply),
            protocolFallback: false
          };
        }
      }
    } catch {
      // fall through to fallback
    }
  }

  return {
    from: safeText(fallbackFrom, 48) || 'unknown',
    to: ['coordinator'],
    intent: 'ANSWER',
    content: safeText(original, MAX_MESSAGE_CONTENT),
    needsReply: false,
    protocolFallback: true
  };
}

/**
 * 进程内团队共享消息总线（同时服务于任务前讨论会与任务执行中的子代理互聊）
 */
class TeamChatBus {
  constructor(initialMessages = [], options = {}) {
    this.maxMessages = Math.max(10, Math.min(200, Number(options.maxMessages) || MAX_CHAT_MESSAGES));
    this.messages = [];
    this.sequence = 0;
    if (Array.isArray(initialMessages)) {
      for (const raw of initialMessages.slice(-this.maxMessages)) {
        if (!raw || typeof raw !== 'object') continue;
        const normalized = this._normalizeStoredMessage(raw);
        if (normalized) this.messages.push(normalized);
      }
    }
  }

  _normalizeStoredMessage(raw) {
    const content = safeText(raw.content, MAX_MESSAGE_CONTENT);
    if (!content) return null;
    this.sequence += 1;
    const rawIntent = safeText(raw.intent, 24).toUpperCase();
    return {
      id: safeText(raw.id, 32) || `msg_${String(this.sequence).padStart(3, '0')}`,
      round: Math.max(0, Math.floor(Number(raw.round) || 0)),
      proposalVersion: Math.max(0, Math.floor(Number(raw.proposalVersion) || 0)),
      from: safeText(raw.from, 48) || 'unknown',
      to: normalizeRecipients(raw.to),
      intent: VALID_INTENTS.has(rawIntent) ? rawIntent : 'BROADCAST',
      content,
      needsReply: Boolean(raw.needsReply),
      taskId: safeText(raw.taskId, 48),
      tokenUsage: Math.max(0, Math.floor(Number(raw.tokenUsage) || 0)),
      timestamp: Number(raw.timestamp) || Date.now()
    };
  }

  post(entry = {}) {
    const content = safeText(entry.content, MAX_MESSAGE_CONTENT);
    if (!content) return null;
    this.sequence += 1;
    const rawIntent = safeText(entry.intent, 24).toUpperCase();
    const message = {
      id: safeText(entry.id, 32) || `msg_${String(this.sequence).padStart(3, '0')}`,
      round: Math.max(0, Math.floor(Number(entry.round) || 0)),
      proposalVersion: Math.max(0, Math.floor(Number(entry.proposalVersion) || 0)),
      from: safeText(entry.from, 48) || 'unknown',
      to: normalizeRecipients(entry.to),
      intent: VALID_INTENTS.has(rawIntent) ? rawIntent : 'BROADCAST',
      content,
      needsReply: Boolean(entry.needsReply),
      taskId: safeText(entry.taskId, 48),
      tokenUsage: Math.max(0, Math.floor(Number(entry.tokenUsage) || 0)),
      timestamp: Number(entry.timestamp) || Date.now()
    };
    this.messages.push(message);
    if (this.messages.length > this.maxMessages) {
      this.messages.splice(0, this.messages.length - this.maxMessages);
    }
    return message;
  }

  getMessages({ recipient = '', sinceId = '', limit = 20 } = {}) {
    const capped = Math.max(1, Math.min(this.maxMessages, Number(limit) || 20));
    let list = this.messages;
    if (sinceId) {
      const idx = list.findIndex(item => item.id === sinceId);
      if (idx >= 0) list = list.slice(idx + 1);
    }
    if (recipient) {
      list = list.filter(item =>
        item.from === recipient ||
        item.to.includes('ALL') ||
        item.to.includes(recipient)
      );
    }
    return list.slice(-capped);
  }

  getMessagesForRole(role, limit = 12) {
    return this.getMessages({ recipient: role, limit });
  }

  formatTranscript(messages = this.messages) {
    if (!Array.isArray(messages) || !messages.length) {
      return '（尚无团队对话记录）';
    }
    return messages.map(m => {
      const roundTag = m.round > 0 ? `Round ${m.round} | v${m.proposalVersion}` : (m.taskId ? `Task ${m.taskId}` : 'TeamChat');
      return `[${m.id} | ${roundTag} | ${m.from} -> ${normalizeRecipients(m.to).join(',')} | ${m.intent}]: ${m.content}`;
    }).join('\n');
  }

  toJSON() {
    return this.messages.slice(-this.maxMessages).map(m => ({ ...m, to: [...m.to] }));
  }
}

/**
 * 防死循环多层熔断器
 */
class CircuitBreaker {
  constructor(options = {}) {
    this.maxRounds = clampMaxRounds(options.maxRounds, DEFAULT_MAX_ROUNDS);
    this.maxTotalTokens = Number.isFinite(Number(options.maxTotalTokens)) && Number(options.maxTotalTokens) > 0
      ? Math.max(1000, Math.floor(Number(options.maxTotalTokens))) : Infinity;
    this.maxPingPong = Math.max(2, Math.floor(Number(options.maxPingPong) || DEFAULT_MAX_PING_PONG));
    this.maxStaleRounds = Math.max(2, Math.floor(Number(options.maxStaleRounds) || DEFAULT_MAX_STALE_ROUNDS));
    const maxAgentTurns = options.maxAgentTurns === undefined && Number(options.maxRounds) === 0
      ? 0
      : Number(options.maxAgentTurns);
    this.maxAgentTurns = maxAgentTurns === 0
      ? Infinity
      : Math.max(2, Math.floor(maxAgentTurns || DEFAULT_MAX_AGENT_TURNS));
    this.unlimitedRounds = this.maxRounds === 0;

    this.staleCounter = 0;
    this.lastVersion = 0;
    this.fallbackStreak = 0;
    this.seenHashes = new Set();
    this.seenHashQueue = [];
    this.agentTurnCounts = new Map();
  }

  _hashContent(from, content) {
    const normalized = `${from}:${String(content || '').replace(/\s+/g, '').toLowerCase()}`;
    return crypto.createHash('sha1').update(normalized).digest('hex');
  }

  evaluate(state, latestMsg, meta = {}) {
    this.agentTurnCounts.set(
      latestMsg.from,
      (this.agentTurnCounts.get(latestMsg.from) || 0) + 1
    );

    if (meta.protocolFallback) {
      this.fallbackStreak += 1;
    } else {
      this.fallbackStreak = 0;
    }

    if (state.proposalVersion > this.lastVersion) {
      this.lastVersion = state.proposalVersion;
      this.staleCounter = 0;
    } else if (latestMsg.intent !== 'AGREE') {
      this.staleCounter += 1;
    }

    if (this.fallbackStreak >= 2 && state.proposalVersion === 0) {
      return {
        tripped: true,
        action: 'EARLY_STOP',
        reason: '连续多轮未返回标准群聊协议，已提前收敛讨论会'
      };
    }

    if (this.maxRounds > 0 && state.round >= this.maxRounds) {
      return {
        tripped: true,
        action: 'FORCE_FINALIZE',
        reason: `达到群聊最大轮次上限 (${this.maxRounds})`
      };
    }

    if (state.totalTokens >= this.maxTotalTokens) {
      return {
        tripped: true,
        action: 'FORCE_FINALIZE',
        reason: `达到 Token 预算上限 (${this.maxTotalTokens})`
      };
    }

    const msgHash = this._hashContent(latestMsg.from, latestMsg.content);
    if (this.seenHashes.has(msgHash)) {
      return {
        tripped: true,
        action: 'INJECT_COORDINATOR',
        reason: `检测到 ${latestMsg.from} 重复发言`
      };
    }
    this.seenHashes.add(msgHash);
    this.seenHashQueue.push(msgHash);
    if (this.seenHashQueue.length > MAX_CHAT_MESSAGES) {
      this.seenHashes.delete(this.seenHashQueue.shift());
    }

    if (
      !this.unlimitedRounds &&
      this.maxAgentTurns !== Infinity &&
      latestMsg.from !== state.coordinator &&
      this.agentTurnCounts.get(latestMsg.from) > this.maxAgentTurns
    ) {
      return {
        tripped: true,
        action: 'INJECT_COORDINATOR',
        reason: `${latestMsg.from} 发言次数超过单角色上限 (${this.maxAgentTurns})`
      };
    }

    const windowSize = this.maxPingPong * 2;
    if (state.messages.length >= windowSize) {
      const recent = state.messages.slice(-windowSize);
      const speakers = new Set(recent.map(m => m.from));
      const sameVersion = recent.every(m => m.proposalVersion === state.proposalVersion);
      if (speakers.size === 2 && sameVersion && !speakers.has(state.coordinator)) {
        return {
          tripped: true,
          action: 'INJECT_COORDINATOR',
          reason: `检测到 ${[...speakers].join(' <-> ')} 在 v${state.proposalVersion} 陷入乒乓死锁`
        };
      }
    }

    if (this.staleCounter >= this.maxStaleRounds) {
      return {
        tripped: true,
        action: 'INJECT_COORDINATOR',
        reason: `连续 ${this.staleCounter} 轮无方案推进`
      };
    }

    return { tripped: false };
  }
}

/**
 * 子代理群聊核心编排器
 */
class GroupChatOrchestrator {
  constructor({
    participants,
    coordinator = 'coordinator',
    bus = null,
    invokeAgent,
    onMessage = null,
    onCheckpoint = null,
    limits = {}
  }) {
    if (typeof invokeAgent !== 'function') {
      throw new TypeError('invokeAgent must be a function');
    }
    const unique = [...new Set((Array.isArray(participants) ? participants : []).map(item => safeText(item, 48)).filter(Boolean))];
    if (!unique.includes(coordinator)) unique.unshift(coordinator);
    this.participants = unique;
    this.coordinator = coordinator;
    this.bus = bus || new TeamChatBus();
    this.invokeAgent = invokeAgent;
    this.onMessage = onMessage;
    this.onCheckpoint = onCheckpoint;
    this.limits = { ...limits, maxRounds: clampMaxRounds(limits.maxRounds, DEFAULT_MAX_ROUNDS) };
    const breakerLimits = { ...this.limits };
    if (this.limits.maxRounds === 0 && limits.maxAgentTurns === undefined) breakerLimits.maxAgentTurns = 0;
    this.breaker = new CircuitBreaker(breakerLimits);
  }

  createInitialState(topic, restoredState = null) {
    if (restoredState && typeof restoredState === 'object') {
      return {
        topic: safeText(restoredState.topic || topic, 4000),
        coordinator: this.coordinator,
        participants: [...this.participants],
        round: Math.max(0, Math.floor(Number(restoredState.round) || 0)),
        proposalVersion: Math.max(0, Math.floor(Number(restoredState.proposalVersion) || 0)),
        lastProposer: safeText(restoredState.lastProposer, 48) || null,
        totalTokens: Math.max(0, Math.floor(Number(restoredState.totalTokens) || 0)),
        status: 'RUNNING',
        stopReason: '',
        messages: Array.isArray(restoredState.messages)
          ? new TeamChatBus(restoredState.messages).toJSON().slice(-MAX_CHAT_MESSAGES)
          : [],
        speakerQueue: Array.isArray(restoredState.speakerQueue) && restoredState.speakerQueue.length
          ? [...restoredState.speakerQueue]
          : [this.coordinator],
        agreedAgents: new Set(Array.isArray(restoredState.agreedAgents) ? restoredState.agreedAgents : []),
        finalResult: safeText(restoredState.finalResult, 5000),
        pendingNotice: safeText(restoredState.pendingNotice, 2000)
      };
    }
    return {
      topic: safeText(topic, 4000),
      coordinator: this.coordinator,
      participants: [...this.participants],
      round: 0,
      proposalVersion: 0,
      lastProposer: null,
      totalTokens: 0,
      status: 'RUNNING',
      stopReason: '',
      messages: [],
      speakerQueue: [this.coordinator],
      agreedAgents: new Set(),
      finalResult: '',
      pendingNotice: ''
    };
  }

  buildAgentPrompt(state, currentAgentId, systemNotice = '') {
    const transcript = state.messages.length
      ? this.bus.formatTranscript(state.messages.slice(-24))
      : '（尚无发言，请作为首位发言者开启讨论并点名相关角色）';
    const agreedList = [...state.agreedAgents].join(', ') || '无';
    const intents = currentAgentId === this.coordinator
      ? 'PROPOSE | REVISE | QUESTION | ANSWER | CRITIQUE | AGREE | BROADCAST | FINALIZE'
      : 'PROPOSE | REVISE | QUESTION | ANSWER | CRITIQUE | AGREE | BROADCAST';

    return [
      `# 团队讨论会议题\n${state.topic}`,
      `# 参会角色\n${this.participants.join(', ')}（你当前身份：**${currentAgentId}**，主持人/仲裁者：${this.coordinator}）`,
      `# 当前会议状态\n轮次: ${state.round}/${this.limits.maxRounds > 0 ? this.limits.maxRounds : '不限'} | 当前方案版本: v${state.proposalVersion} | 已签字同意当前版本: ${agreedList}`,
      systemNotice ? `# 调度系统提示\n${systemNotice}` : '',
      `# 历史对话记录\n${transcript}`,
      `# 群聊协作规范与输出格式
1. 必须严格输出合法 JSON 对象（不要输出额外闲聊或客套话）。
2. 需要某位同事回答或评审时，在 "to" 中精确填写其角色 ID；广播给全员时填 ["ALL"]。
3. 认可当前方案版本时使用 "intent": "AGREE" 并将 "needsReply" 设为 false；发现风险或缺陷时使用 "CRITIQUE" 并给出具体修改条件。
4. 仅当全员已就核心接口、分工与风险达成一致时，由 ${this.coordinator} 使用 "intent": "FINALIZE" 汇总结论并结束讨论。

严格 JSON 输出模板：
{
  "to": ["目标角色ID或ALL"],
  "intent": "${intents}",
  "content": "你的具体方案、发现、提问、质疑或共识总结",
  "needsReply": true
}`
    ].filter(Boolean).join('\n\n');
  }

  _enqueueFront(queue, targets) {
    for (let i = targets.length - 1; i >= 0; i -= 1) {
      const target = targets[i];
      if (!this.participants.includes(target)) continue;
      const existing = queue.indexOf(target);
      if (existing !== -1) queue.splice(existing, 1);
      queue.unshift(target);
    }
  }

  _routeNextSpeakers(state, msg) {
    if (msg.intent === 'PROPOSE' || msg.intent === 'REVISE') {
      state.proposalVersion = msg.proposalVersion;
      state.lastProposer = msg.from;
      state.agreedAgents = new Set([msg.from]);
    } else if (msg.intent === 'AGREE' && state.proposalVersion > 0) {
      state.agreedAgents.add(msg.from);
    } else if (msg.intent === 'CRITIQUE') {
      state.agreedAgents.delete(msg.from);
    }

    const validTargets = msg.to.filter(
      id => id === 'ALL' || (this.participants.includes(id) && id !== msg.from)
    );
    const shouldWake = (msg.intent === 'AGREE' || msg.intent === 'FINALIZE') ? false : msg.needsReply;

    if (shouldWake) {
      if (validTargets.includes('ALL')) {
        const others = this.participants.filter(
          id => id !== msg.from && id !== this.coordinator && !state.agreedAgents.has(id)
        );
        this._enqueueFront(state.speakerQueue, others);
      } else if (validTargets.length > 0) {
        this._enqueueFront(state.speakerQueue, validTargets);
      } else if (msg.intent === 'CRITIQUE' && state.lastProposer && state.lastProposer !== msg.from) {
        this._enqueueFront(state.speakerQueue, [state.lastProposer]);
      }
    }

    if (state.speakerQueue.length === 0) {
      const voters = this.participants.filter(id => id !== this.coordinator);
      const pendingVoters = voters.filter(id => !state.agreedAgents.has(id));
      if (state.proposalVersion > 0 && pendingVoters.length === 0) {
        state.speakerQueue.push(this.coordinator);
      } else if (pendingVoters.length > 0) {
        state.speakerQueue.push(pendingVoters[0]);
      } else {
        state.speakerQueue.push(this.coordinator);
      }
    }
  }

  _serializeState(state) {
    let finalResult = state.finalResult;
    if (state.status === 'PAUSED') {
      finalResult = `群聊分段暂停；已保留第 ${state.round} 轮状态。\n${state.messages.slice(-4).map(m => `[${m.from}] ${m.content}`).join('\n')}`.slice(0, 5000);
    }
    if (state.status === 'FORCED_STOP') {
      const missing = state.participants.filter(id => !state.messages.some(m => m.from === id));
      if (missing.length) finalResult = `讨论未完成，尚未发言：${missing.join('、')}。\n${finalResult || ''}`;
    }
    return {
      topic: state.topic,
      coordinator: state.coordinator,
      participants: [...state.participants],
      round: state.round,
      proposalVersion: state.proposalVersion,
      lastProposer: state.lastProposer,
      totalTokens: state.totalTokens,
      status: state.status,
      stopReason: state.stopReason,
      messages: state.messages.slice(-MAX_CHAT_MESSAGES),
      speakerQueue: [...state.speakerQueue],
      agreedAgents: [...state.agreedAgents],
      finalResult,
      pendingNotice: safeText(state.pendingNotice, 2000)
    };
  }

  async _emitCheckpoint(state) {
    if (typeof this.onCheckpoint === 'function') {
      await this.onCheckpoint(this._serializeState(state));
    }
  }

  async run(topic, { restoredState = null, shouldAbort = null } = {}) {
    const state = this.createInitialState(topic, restoredState);
    let pendingNotice = state.pendingNotice || '';

    while (state.status === 'RUNNING') {
      if (typeof shouldAbort === 'function' && shouldAbort()) {
        state.status = 'PAUSED';
        state.stopReason = '群聊已被暂停或取消';
        await this._emitCheckpoint(state);
        break;
      }

      const remaining = this.breaker.maxTotalTokens - state.totalTokens;
      const estimate = this.limits.estimateBudget === false || this.limits.maxTotalTokens == null || !Number.isFinite(this.breaker.maxTotalTokens)
        ? 0 : Number(state.messages[state.messages.length - 1]?.tokenUsage) || 0;
      if ((this.limits.maxRounds > 0 && state.round >= this.limits.maxRounds) || remaining <= 0 || estimate > remaining) {
        state.status = 'FORCED_STOP';
        state.stopReason = this.limits.maxRounds > 0 && state.round >= this.limits.maxRounds
          ? `达到群聊最大轮次上限 (${this.limits.maxRounds})`
          : remaining <= 0 ? `达到 Token 预算上限 (${this.breaker.maxTotalTokens})`
          : `剩余 ${remaining} Token，按上一轮估算下一轮需要 ${estimate} Token，提前停止`; 
        state.finalResult = state.finalResult || state.messages.slice(-4).map(m => `[${m.from}] ${m.content}`).join('\n').slice(0, 3000);
        await this._emitCheckpoint(state);
        break;
      }

      const spoken = new Set(state.messages.map(message => message.from));
      const unheard = this.participants.filter(id => !spoken.has(id));
      let nextAgentId = state.speakerQueue[0] || this.coordinator;
      if (state.round > 0 && unheard.length) {
        nextAgentId = state.speakerQueue.find(id => unheard.includes(id)) || unheard[0];
      }
      const finalizing = this.limits.maxRounds > 0 && state.round === this.limits.maxRounds - 1 &&
        nextAgentId === this.coordinator && unheard.length === 0;
      const queuedIndex = state.speakerQueue.indexOf(nextAgentId);
      if (queuedIndex >= 0) state.speakerQueue.splice(queuedIndex, 1);
      state.round += 1;

      const notice = finalizing
        ? `这是轮次预算内的最后一次发言。请以 FINALIZE 汇总已形成的结论、未决分歧和未发言角色；不把未签字或未审查部分说成全员共识。`
        : pendingNotice;
      const prompt = this.buildAgentPrompt(state, nextAgentId, notice);
      state.pendingNotice = notice;
      pendingNotice = '';

      state.speakerQueue.unshift(nextAgentId);
      await this._emitCheckpoint(state);
      let response;
      try {
        response = await this.invokeAgent({
          agentId: nextAgentId,
          prompt,
          round: state.round,
          state: this._serializeState(state),
          finalizing
        });
      } catch (error) {
        if (typeof shouldAbort === 'function' && shouldAbort()) {
          const pending = state.speakerQueue.indexOf(nextAgentId);
          if (pending >= 0) state.speakerQueue.splice(pending, 1);
          state.round = Math.max(0, state.round - 1);
          state.speakerQueue.unshift(nextAgentId);
          state.status = 'PAUSED';
          state.stopReason = '执行分片结束；当前发言角色和已完成讨论已保存';
          state.finalResult = this._serializeState(state).finalResult;
          await this._emitCheckpoint(state);
          break;
        }
        throw error;
      }
      const reserved = state.speakerQueue.indexOf(nextAgentId);
      if (reserved >= 0) state.speakerQueue.splice(reserved, 1);

      state.pendingNotice = '';
      const parsed = parseAgentChatMessage(response?.text || '', nextAgentId);
      const tokens = Math.max(0, Math.floor(Number(response?.tokens) || 0));
      state.totalTokens += tokens;

      const nextProposalVersion = (parsed.intent === 'PROPOSE' || parsed.intent === 'REVISE')
        ? state.proposalVersion + 1
        : state.proposalVersion;

      const posted = this.bus.post({
        round: state.round,
        proposalVersion: nextProposalVersion,
        from: nextAgentId,
        to: parsed.to,
        intent: parsed.intent,
        content: parsed.content,
        needsReply: parsed.needsReply,
        tokenUsage: tokens
      }) || {
        id: `msg_${String(state.round).padStart(3, '0')}`,
        round: state.round,
        proposalVersion: nextProposalVersion,
        from: nextAgentId,
        to: parsed.to,
        intent: parsed.intent,
        content: parsed.content || '（空发言）',
        needsReply: false,
        tokenUsage: tokens,
        timestamp: Date.now()
      };

      state.messages.push(posted);
      if (state.messages.length > MAX_CHAT_MESSAGES) {
        state.messages.splice(0, state.messages.length - MAX_CHAT_MESSAGES);
      }

      if (typeof this.onMessage === 'function') {
        await this.onMessage(posted, this._serializeState(state));
      }

      const allAgreed = state.proposalVersion > 0 && this.participants
        .filter(id => id !== this.coordinator).every(id => state.agreedAgents.has(id));
      if (nextAgentId === this.coordinator && posted.intent === 'FINALIZE' && allAgreed) {
        state.status = 'CONSENSUS';
        state.stopReason = '协调者已确认团队共识并输出会议决议';
        state.finalResult = posted.content;
        await this._emitCheckpoint(state);
        break;
      }
      if (state.totalTokens >= this.breaker.maxTotalTokens) {
        state.status = 'FORCED_STOP';
        state.stopReason = `达到 Token 预算上限 (${state.totalTokens}/${this.breaker.maxTotalTokens})`;
        state.finalResult = finalizing ? posted.content : state.messages.slice(-4).map(m => `[${m.from}] ${m.content}`).join('\n').slice(0, 3000);
        await this._emitCheckpoint(state);
        break;
      }
      if (finalizing) {
        state.status = 'FORCED_STOP';
        state.stopReason = `达到群聊最大轮次上限 (${this.limits.maxRounds})`;
        state.finalResult = posted.content;
        await this._emitCheckpoint(state);
        break;
      }
      if (nextAgentId === this.coordinator && posted.intent === 'FINALIZE') {
        pendingNotice = '尚有角色未明确同意当前版本，请继续收集意见；当前发言不代表全员共识。';
      }

      this._routeNextSpeakers(state, posted);

      const verdict = this.breaker.evaluate(state, posted, { protocolFallback: parsed.protocolFallback });
      if (verdict.tripped) {
        if (verdict.action === 'EARLY_STOP') {
          state.status = 'FORCED_STOP';
          state.stopReason = verdict.reason;
          state.finalResult = state.messages.map(m => `[${m.from}] ${m.content}`).join('\n').slice(0, 3000);
          await this._emitCheckpoint(state);
          break;
        }
        if (verdict.action === 'INJECT_COORDINATOR') {
          this._enqueueFront(state.speakerQueue, [this.coordinator]);
          pendingNotice = `【触发局部熔断：${verdict.reason}】请立即介入仲裁：拍板决策或给出明确指令打破僵局；若信息已充分请使用 FINALIZE 结束讨论。`;
        } else if (verdict.action === 'FORCE_FINALIZE') {
          state.status = 'FORCED_STOP';
          state.stopReason = verdict.reason;
          state.finalResult = state.messages.slice(-4).map(m => `[${m.from}] ${m.content}`).join('\n').slice(0, 3000);
          await this._emitCheckpoint(state);
          break;
        }
      }

      await this._emitCheckpoint(state);
    }

    return this._serializeState(state);
  }
}

module.exports = {
  DEFAULT_MAX_ROUNDS,
  MIN_MAX_ROUNDS,
  MAX_MAX_ROUNDS,
  DEFAULT_MAX_TOTAL_TOKENS,
  DEFAULT_MAX_PING_PONG,
  DEFAULT_MAX_STALE_ROUNDS,
  DEFAULT_MAX_AGENT_TURNS,
  MAX_CHAT_MESSAGES,
  MAX_MESSAGE_CONTENT,
  VALID_INTENTS,
  clampMaxRounds,
  normalizeRecipients,
  parseAgentChatMessage,
  TeamChatBus,
  CircuitBreaker,
  GroupChatOrchestrator
};

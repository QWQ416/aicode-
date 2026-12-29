---
name: discuss
description: 当用户需要多个专业智能体围绕架构设计、需求澄清、风险排查或方案评审开展多轮群聊讨论会并收敛为可执行决议时使用；调用 qwq416.teamwork 的 team-chat 工具。
---

# 多智能体团队群聊讨论会

## 入口工具

调用插件工具 `plugin__qwq416_teamwork__team-chat`（在插件进程内编排多角色多轮群聊，不创建宿主子代理，`execution: "in-process"`，`subagents: 0`）。

## 参数说明

```json
{
  "topic": "需要团队共同讨论并达成共识的议题",
  "participants": ["coordinator", "researcher", "implementer", "reviewer"],
  "maxRounds": 8,
  "workspacePath": "当前工作区绝对路径"
}
```

- `topic`（必填）：讨论议题、约束条件和期望决策。
- `participants`（可选）：参会角色列表，默认 `["coordinator", "researcher", "implementer", "reviewer"]`，自动确保包含 `coordinator` 作为主持人/仲裁者。
- `maxRounds`（可选）：`0` 表示不设轮数上限；正整数设置最大轮次（默认范围 2–10000），不传时使用插件配置页中的「群聊默认最大轮次」（默认 8 轮）。Token 预算与防死循环熔断仍独立生效。
- `chatState`（可选）：自动接力时使用上次返回状态继续，不要求用户发续跑口令。
- `relayChat`（可选）：分段接力标记，由本工具返回的 `nextCall` 原样携带。
- 默认不设 Token 总预算；只有用户明确传入 `maxTotalTokens` 才启用预算限制。

## 内置协作协议与防死循环熔断

- 发言统一采用结构化意图协议：`PROPOSE`、`REVISE`、`QUESTION`、`ANSWER`、`CRITIQUE`、`AGREE`、`BROADCAST`、`FINALIZE`。
- 调度器按定向点名 > 异议回流 > 共识补齐 > 总控兜底四级优先级动态路由下一发言人。
- 设定正整数 maxRounds 时启用轮次熔断；maxRounds=0 时关闭轮数上限。Token 预算熔断、重复内容过滤、单角色发言上限、乒乓死锁检测与停滞检测仍生效。

---
name: discuss
description: 当用户需要多个专业智能体围绕架构设计、需求澄清、风险排查或方案评审开展多轮群聊讨论会并收敛为可执行决议时使用；调用 local.teamwork 的 team-chat 工具。
---

# 多智能体团队群聊讨论会

## 入口工具

调用插件工具 `plugin__local_teamwork__team_chat`（在插件进程内编排多角色多轮群聊，不创建宿主子代理，`execution: "in-process"`，`subagents: 0`）。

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
- `maxRounds`（可选）：群聊最大轮次（2–24），不传时默认使用插件配置页中的「群聊默认最大轮次」（默认 8 轮）。
- `chatState`（可选）：若上次讨论被暂停，传入返回的 `chatState` 即可断点续聊。

## 内置协作协议与防死循环熔断

- 发言统一采用结构化意图协议：`PROPOSE`、`REVISE`、`QUESTION`、`ANSWER`、`CRITIQUE`、`AGREE`、`BROADCAST`、`FINALIZE`。
- 调度器按定向点名 > 异议回流 > 共识补齐 > 总控兜底四级优先级动态路由下一发言人。
- 内置硬轮次熔断、Token 预算熔断、重复内容过滤、单角色发言上限、乒乓死锁检测与停滞检测，保证讨论必然收敛。

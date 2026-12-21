---
name: workflow
description: 当用户要求真正运行智能体团队、并行执行角色任务、查看团队进度或从上轮状态继续时使用；调用 local.teamwork 的 team-run 工具，在插件进程内运行角色循环。
---

# 可执行团队工作流

## 唯一入口

调用插件工具 `plugin__local_teamwork__team_run`（清洗后的名称可能显示为 `plugin__local_teamwork__team_run`），不要调用宿主 `task`，不要创建宿主子代理。该工具内部直接执行 `local.teamwork:team` 工作流的 `wf.startTurn`，角色模型由模型池分配。

调用参数至少包含：

```json
{"userRequest":"用户原始目标","workspacePath":"当前工作区绝对路径"}
```

继续上轮时把返回的 `workflowState` 原样传回 `workflowState`，并将 `userRequest` 设为“继续”。

## 轮次行为

- 首轮由协调角色生成 JSON 任务图。
- 实现任务自动补验证门和独立审查门。
- 任务按依赖与写入范围在插件进程内调度。
- 角色调用宿主模型句柄和宿主工具权限，但不启动宿主 `task` 子代理。
- 返回值中的 `execution` 应为 `in-process`，`subagents` 应为 `0`。

## 交付判断

- `status=completed`：全部任务已验收，整合角色已输出最终结果。
- `status=paused`：中断后带可续跑状态。
- `status=blocked`：有任务未通过验收，保留错误和下一动作。

## 子代理群聊与讨论会控制

- 任务前讨论会**默认开启**（默认最大 8 轮），在任务图生成后自动召集相关角色对齐接口、风险与验收标准，并可随时通过配置页取消勾选「默认开启任务前团队讨论会」或在调用参数中传入 `"preChat": false` 手动关闭。
- 任务执行期间默认启用子代理进程内互聊工具（`team_ask_agent`、`team_send_message`、`team_read_messages`），可通过配置页或参数 `"enableTeamChat": false` 关闭。
- 可通过配置页或参数 `"chatMaxRounds": 8`（范围 2–24）调整群聊最大轮次。

---
name: orchestrate
description: 当用户要求多个智能体协作、复杂任务拆分或跨轮继续时使用；通过 local.teamwork 的 team-run 工具在插件进程内编排角色任务。
---

# 智能体团队协作

## 执行约束

主会话调用 `plugin__local_teamwork__team_run` 完成整轮团队编排。插件内部负责 coordinator、researcher、implementer、validator、reviewer、integrator、diagnostician、handoff、retrospective 角色的模型分配、任务图、批次、检查点和整合。

不要使用宿主 `task` 工具，不要注册或派发 `local.teamwork:<id>` 子代理。角色是插件进程内的工作单元，执行结果通过 `team-run` 返回。

## 任务状态

`pending → ready → in_progress → review → completed`。缺依赖、证据或环境时进入 `blocked`，恢复时通过 `workflowState` 继续同一轮。

## 调度规则

- 先冻结用户目标、输入路径、写入范围和验收条件。
- 有实现任务时由插件自动补验证与审查门。
- 只有依赖完成且写入范围互斥的任务进入同一批次。
- 实现写入受任务 `writeScope` 约束。
- 验证、诊断、审查、整合在插件进程中独立执行。
- 故障切换由模型池处理，返回结果包含主模型、候选列表和失败模型。

## 续跑

将上一轮 `team-run` 返回的 `workflowState` 原样传回，`userRequest` 使用“继续”。已完成任务跳过，未完成任务从检查点恢复。

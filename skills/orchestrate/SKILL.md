---
name: orchestrate
description: 当用户要求多个智能体协作、复杂任务拆分或自动分段协调时使用；通过 qwq416.teamwork 的 team-run 工具在插件进程内编排角色任务。
---

# 智能体团队协作

## 执行约束

主会话调用 `plugin__qwq416_teamwork__team-run` 完成整轮团队编排。插件内部负责 coordinator、researcher、implementer、validator、reviewer、integrator、diagnostician、handoff、retrospective 角色的模型分配、任务图、批次、检查点和整合。

不要使用宿主 `task` 工具，不要注册或派发 `qwq416.teamwork:<id>` 子代理。角色是插件进程内的工作单元，执行结果通过 `team-run` 返回。

## 任务状态

`pending → ready → in_progress → review → completed`。缺依赖、证据或环境时进入 `blocked`，停止调度并报告阻塞原因。

## 调度规则

- 先冻结用户目标、输入路径、写入范围和验收条件。
- 有实现任务时由插件自动补验证与审查门。
- 只有依赖完成且写入范围互斥的任务进入同一批次。
- 实现写入受任务 `writeScope` 约束。
- 验证、诊断、审查、整合在插件进程中独立执行。
- 故障切换由模型池处理，返回结果包含主模型、候选列表和失败模型。

## 自动分段协调

原生工作流默认不设总时限。`tools.teamRun` 分片超时时返回 `nextCall`（参数对象）。仅当本次返回有效的 `nextCall` 且用户未停止、工作流未阻塞也未到终态时，主智能体在同一对话中直接用该对象作为完整参数调用 `plugin__qwq416_teamwork__team-run`，不等待用户消息。逐次检查最新结果；用户取消、阻塞、到达终态或无 `nextCall` 时立即停止。

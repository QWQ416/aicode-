---
name: retrospective
description: 当一轮多智能体任务完成、失败重试或交付后需要改进下一轮协作时使用；用实际证据复盘效率、缺陷和交接质量，并生成有度量、可回滚的改进项。
---

# 协作复盘与受控迭代

## 复盘输入

只使用本轮任务板、交接包、工具/测试结果、审查发现和实际耗时记录。缺少数据时标为 `unknown`，不补造指标。

## 指标记录

```text
TASKS_TOTAL:
TASKS_ACCEPTED_FIRST_PASS:
TASKS_REWORKED:
BLOCKED_TASKS:
HANDOFFS_RETURNED:
VALIDATION_FAILURES:
UNRESOLVED_FINDINGS:
PARALLEL_TASKS:
CRITICAL_PATH_STEPS:
```

可计算：首轮验收率 = 首轮通过任务数 / 总任务数；返工率 = 返工任务数 / 总任务数；交接退回率 = 退回交接数 / 交接总数；阻塞率 = 阻塞任务数 / 总任务数。分母为零时写 `n/a`。不以代理调用次数或文本长度替代质量。

## 复盘流程

1. 重建事实时间线：任务拆分、派发、交接、测试、阻塞、修复、交付。
2. 从返工、交接退回、阶段门失败和审查缺陷中识别最多三个主要瓶颈。
3. 对每个瓶颈写证据、根因、影响和可观察的改善目标；区分偶发与重复问题。
4. 将改进项转为变更卡：`问题 → 改动 → 预计效果 → 验证方法 → 回滚点`。
5. 每轮只优先验证一个主要流程变化，保留旧版基线并用同一类任务/输入对照；无法对照时说明限制。
6. 只有验证证据支持改善且无新增回归，才把候选改动合并为新版本；否则回滚或重拟假设。

## 输出

```text
OBSERVED:
METRICS:
BOTTLENECKS:
CHANGE_CANDIDATE:
SUCCESS_THRESHOLD:
REGRESSION_CHECK:
ROLLBACK_POINT:
DECISION: keep|revise|rollback|insufficient-data
```

不得把建议写成已经验证的效果。复盘只产生下一轮候选，不覆盖原始记录或稳定基线。
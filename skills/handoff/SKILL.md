---
name: handoff
description: 当一个智能体需要把研究、实现、测试或审查结果交给另一个智能体时使用；将零散回报整理为可验证、可复现、带边界的标准交接包。
---

# 标准交接协议

交接不是摘要，而是下游可直接消费的事实包。先区分观察事实、推断、决策和待解决项，再给出下游动作。

```text
HANDOFF_ID:
FROM:
TO:
TASK_ID:
STATUS: ready|needs-review|blocked|accepted
OBJECTIVE:
CONFIRMED_FACTS:
CHANGED_FILES:
OUTPUTS:
COMMANDS_AND_INPUTS:
OBSERVED_RESULTS:
ACCEPTANCE_CHECK:
KNOWN_GAPS:
RISKS_TO_INTEGRATION:
NEXT_ACTION:
```

规则：

- 每个路径、符号、接口或结论尽量附行号、哈希、命令或来源。
- 不把“应该”“推测”“计划”写进 `CONFIRMED_FACTS`。
- `CHANGED_FILES` 为空时明确写 `none`；未运行验证时明确写 `not run`。
- 下游若发现交接字段缺失，状态为 `needs-review`，退回上游补充，不自行猜测。
- 交接包只覆盖当前 `TASK_ID`，避免把无关上下文和隐含修改带入下游。
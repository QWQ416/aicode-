---
name: resume
description: 当用户说继续、恢复、接着做，或多智能体任务被中断后需要续跑时使用；从持久化检查点恢复第一个未完成动作，并复用已确认结果。
---

# 中断续跑与检查点协议

## 默认持久化

将检查点写入当前工作区根目录的 `.aicode/teamwork/checkpoints/<CHECKPOINT_ID>.md`，并在 `.aicode/teamwork/index.md` 维护项目、最新检查点路径和下一目标。`CHECKPOINT_ID` 每次提交生成新值；禁止覆盖旧检查点。先写入并重读新检查点，再更新索引；索引更新前保留 `index.prev.md`。文件工具能读写工作区文件时使用文件工具；遇到只读工作区时在交接文本内输出完整检查点块，并将状态标记为 `not persisted`。

索引格式：

```text
PROJECT | ACTIVE_OBJECT | CHECKPOINT_PATH | NEXT_GOAL | UPDATED_AT
```

## 检查点结构

```text
CHECKPOINT_ID:
PROJECT:
GOAL:
ACTIVE_OBJECT:
LAST_CONFIRMED_RESULT:
NEXT_EXECUTABLE_ACTION:
INPUT_PATHS:
ACCEPTANCE_EVENT:
TASK_GRAPH_VERSION:
TASK_STATES:
COMPLETED_EVIDENCE:
OPEN_BLOCKERS:
ARTIFACT_PATHS:
HASHES:
UPDATED_AT:
```

## 恢复顺序

1. 先读 `.aicode/teamwork/index.md`，再读其指向的最新检查点、下一目标和任务状态；在读取项目正文前绑定 `ACTIVE_OBJECT`、`LAST_CONFIRMED_RESULT`、`NEXT_EXECUTABLE_ACTION`、`INPUT_PATHS`、`ACCEPTANCE_EVENT`。
2. 这些绑定值在本轮恢复过程中保持固定。已加载文件正文只补充参数，不重选目标或把已完成动作改成当前动作。
3. 从 `NEXT_EXECUTABLE_ACTION` 开始执行一次真实动作，再读对应输入。若是实现任务，先完成候选修改，再运行测试或审查。
4. 复用已有产物、脚本、哈希、标签、报告和完成结果；不重复执行已确认完成步骤。
5. 每完成一个验收事件，写入新检查点：记录新结果、未完成任务、下一可执行动作和相关证据路径。
6. 遇到意外状态时，保留原检查点和证据；把偏差记录为阻塞，定位原因后继续同一对象的未完成步骤。
7. 只有 `ACCEPTANCE_EVENT` 已观察到且产物重新打开核对后，才标记本轮完成。

## 续跑状态模板

```text
CURRENT:
ACTIVE_OBJECT:
LAST_CONFIRMED_RESULT:
NEXT_EXECUTABLE_ACTION:
INPUT_PATHS:
ACCEPTANCE_EVENT:
EXECUTION_RESULT:
NEW_CHECKPOINT:
```

未找到检查点时，从当前工作区索引、项目任务记录和可观察产物重建最小检查点，并创建 `.aicode/teamwork/checkpoints/<新 CHECKPOINT_ID>.md`；对未知叶节点用明确槽位，不伪造已完成状态。索引指向的文件缺失或解析失败时，先查 `index.prev.md` 与上一个检查点，再把损坏情况记录为阻塞。
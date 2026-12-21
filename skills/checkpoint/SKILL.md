---
name: checkpoint
description: 当多轮协作任务需要保存、更新或恢复工作状态时使用；在当前工作区维护版本化检查点和索引，保留上一版索引供恢复。
---

# 检查点持久化格式

## 默认位置

在当前工作区根目录创建 `.aicode/teamwork/`，使用 `index.md` 保存项目到最新检查点的映射；每个检查点写入 `checkpoints/<CHECKPOINT_ID>.md`。路径由主智能体的文件工具按工作区解析，不依赖插件安装目录。若工作区为只读，则在对话交接中输出完整检查点块并明确标注 `not persisted`。

```text
.aicode/teamwork/
├── index.md
├── index.prev.md
└── checkpoints/
    └── <CHECKPOINT_ID>.md
```

## 检查点正文

```yaml
checkpoint_id: <stable-id>
project: <project-name>
goal: <one-line-goal>
active_object: <path-or-object-id>
last_confirmed_result: <result-and-evidence>
next_executable_action: <one-concrete-action>
input_paths: [<path>]
acceptance_event: <observable-condition>
task_graph_version: <version-or-hash>
updated_at: <ISO-8601>
```

```text
TASK_STATES:
- task_id: T-001
  owner: <role>
  status: pending|ready|in_progress|blocked|review|completed|cancelled
  attempt: 0
  evidence: <path-or-command>
  blocker: <none-or-reason>
  next: <one-action>
ARTIFACT_PATHS:
HASHES:
COMPLETED_EVIDENCE:
OPEN_BLOCKERS:
```

## 写入与恢复要求

1. 更新前读取当前 `index.md` 和目标检查点；保留所有其他项目条目。
2. 将新检查点写入新的版本化文件并重读核验，确认 ID、对象、结果、下一动作与验收事件。
3. 若 `index.md` 已存在，先把其原文完整写入 `index.prev.md` 并重读核验；再更新 `index.md` 指向新检查点，最后重读索引确认路径与更新时间。
4. 恢复时优先读取 `index.md` 指向的最新检查点；如果索引缺失或解析失败，读取 `index.prev.md` 指向上一检查点，并把损坏记入阻塞记录。
5. 检查点记录不得删除旧完成证据；状态更新追加新证据和时间，不重写历史结论。
6. 写入失败或工作区只读时，保留完整检查点文本用于对话交接，状态标记 `not persisted`，不声称已保存。
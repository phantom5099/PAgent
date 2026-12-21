# 工作区检查点（`checkpoint`）

## 模块职责

检查点保存一个回合**开始前**的工作区文件。测试进程、编辑器和其他智能体都能改动同一批文件，仅凭本轮的工具调用无法还原起点。为此，`checkpoint` 使用系统 Git，按会话在 `<project_root>/checkpoints/<session_id>.git` 建立独立裸仓库，称为 Shadow Git。它与用户项目共用工作区，另有自己的索引、提交和标签，不改项目的暂存区和提交历史。

`pagent` 负责把快照接到会话生命周期。`checkpoint` 借助 `session` 定位项目和会话，只操作工作区与裸仓库。停止回合、协调转录写锁、追加回滚事件都由会话层负责。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开检查点存储、回合基线、差异预览和恢复结果。 |
| `src/store.rs` | 管理每个会话的独立 Git 仓库，比较回合前后的文件状态，保存、预览、恢复和清理检查点。 |
| `src/error.rs` | 分别报告检查点不存在、文件读写失败和 Git 命令执行失败。 |
| `src/tests.rs` | 验证快照生成与恢复、目录重叠处理、差异内容保留和首次建仓取消后的清理。 |
| `Cargo.toml` | 引用会话定位类型和异步运行库，快照实现不依赖具体工具。 |

## 类型定义诠释

| 类型 | 读写含义 |
| --- | --- |
| `CheckpointStore` | 以 `SessionStore` 的数据目录为根定位仓库。克隆句柄不会创建新的 Git 索引。 |
| `TurnBaseline` | 已暂存的回合基线，持有路径和回合号。调用 `finish` 消耗它。 |
| `CheckpointEntry` | 标签对应的回合号、提交哈希及提交时间（Unix 秒）。时间记录的是收尾提交时刻。 |
| `CheckpointDiff` | 统计与正文按标签比较，未跟踪文件按当前索引判断，`truncated` 只描述正文。 |
| `RestoreSummary` | 已恢复的回合号及提交哈希。只确认文件操作完成。 |
| `CheckpointError` | `NotFound` 表示目标不可用，`Io` 覆盖文件和进程等 I/O 失败，`GitFailed` 保留失败的 Git 操作与退出码。 |

## 对外提供入口

`store` 是 `CheckpointStore`，`locator` 指向目标会话，`turn_id` 由会话分配。下表给出调用形式，列表和预览均可单独使用。

| 调用 | 结果与副作用 |
| --- | --- |
| `CheckpointStore::new(sessions)` | 接管 `SessionStore`，返回绑定同一数据目录的 `CheckpointStore`。 |
| `store.begin_turn(&locator, turn_id).await?` | 每轮开场尝试暂存，返回 `Option<TurnBaseline>`。目录重叠导致无法记录时为 `None`。 |
| `baseline.finish().await?` | 比较文件后返回是否保存了检查点。起止无变化时返回 `false`。 |
| `store.list_checkpoints(&locator).await?` | 返回按回合号升序排列的 `Vec<CheckpointEntry>`，尚未建仓时为空。 |
| `store.diff_checkpoint(&locator, turn_id).await?` | 返回 `CheckpointDiff`，不会为预览重新暂存当前文件。 |
| `store.restore_checkpoint(&locator, turn_id).await?` | 写入工作区、重置 Shadow Git 索引并清理未跟踪文件，成功返回 `RestoreSummary`。 |
| `store.remove_session_repo(&locator).await?` | 删除该会话的整个裸仓库，已不存在时也成功。仅在确认删除该会话后调用。 |

嵌入方需要恢复文件并回滚目标会话时使用 SDK 的 `runtime.checkpoints(&locator).restore(turn_id).await`。**恢复可能覆盖或删除任何人在同一工作区留下的改动。** 预览不会锁住文件，其他会话的对话历史也不会随之回滚。

### 每轮开场暂存基线，收尾按文件差异决定是否保存

下面的调用示例使用两个不同的 `tempfile::TempDir`。`data` 存放会话数据，`locator` 指向 `workspace`。生产环境由 `pagent` 的生命周期回调分别执行开场和收尾。

```rust
let store = CheckpointStore::new(SessionStore::new(data.path()));
let baseline = store.begin_turn(&locator, turn_id).await?;
tokio::fs::write(workspace.path().join("notes.txt"), "draft").await?;
let recorded = match baseline {
    Some(baseline) => baseline.finish().await?,
    None => false,
};
```

即使中途改过文件，只要收尾前已还原、没有其他变更，`recorded` 仍为 `false`。开场失败时拿不到基线，无法误用上次暂存结果收尾。

## 核心能力设计

### 为什么有些回合没有检查点

`begin_turn` 用 `git add -A` 暂存起点。收尾时只比较工作区与索引，检查已跟踪文件的变化和未被忽略的新增文件。存在差异时直接提交**起点索引**并打 `turn-<turn_id>` 标签。若收尾再暂存一次，就会把待撤销的修改也写进快照。

仓库先在同级临时目录完成初始化和忽略规则配置，再重命名发布。取消初始化时，阻塞任务会在检查到取消后清理临时目录。快照创建失败时，宿主记录告警，回合可以继续。

### 如何读懂预览

假设第 8 回合新建 `notes.txt`，第 9 回合开场又将它暂存。此时查看第 8 回合的预览会看到以下差别。

- `stat` 和 `diff` 比较 `turn-8` 与当前工作区，会把这个文件列为新增。
- `untracked_files` 来自 `git ls-files --others --exclude-standard`，基准是**当前 Shadow Git 索引**。此时文件已被跟踪，即使第 9 回合没有生成标签，它也不会再出现在该列表里。
- 只对 `diff` 的原始输出保留至多 256 KiB。超限时停止读取正文，附上截断提示并设置 `truncated`。统计和文件列表另行获取。

### 恢复时哪些内容会变化

1. 先核对目录关系和目标标签。工作区在数据目录内或与之重合时，预览和恢复返回 `NotFound`。数据目录在工作区内时，暂存、比较、枚举和清理都显式排除该目录，避免项目反向忽略规则把转录纳入快照。
2. `read-tree --reset -u` 和 `checkout-index --all --force` 把目标树写回工作区，空树也能恢复。`git clean -fd` 随后删除未被忽略的未跟踪文件和目录。用户项目的 `.git` 由独立仓库排除，后续回合的检查点标签保留。
3. 多条 Git 命令之间没有事务，失败或直接取消底层恢复可能留下部分修改。SDK 在文件恢复开始前检查取消，此后由 Actor 继续操作。文件恢复成功才追加 `Rollback`，若追加失败，文件已改变，会话窗口仍未切换。

**保留文件标签也无法撤销对话回滚。** 假设第 1 至 5 回合都已结束，先回滚第 3 回合，有效历史只剩 1、2。此时若再恢复仍在列表中的 `turn-5`，文件会回到第 5 回合开始前。会话追加的 `Rollback(5)` 只能隐藏记录，不能让第 3、4 回合重新出现。

## 数据所有权

- `CheckpointStore::new` 接管 `SessionStore`，后续操作短暂借用 `&SessionLocator`。返回的列表、差异正文和恢复结果归调用方，可以在释放句柄后继续使用。
- `TurnBaseline` 持有工作区、仓库、回合号和排除路径，实际文件内容保存在索引。`finish(self)` 只允许结算一次。基线本身不锁索引，同一会话的两轮暂存和恢复须由上层串行安排。
- 异步 Git 子进程随等待任务丢弃而请求终止。初始化与删除目录由阻塞任务接管路径，调用方结束等待不等于磁盘操作已经结束。

## 决策记录

1. **独立管理快照**。由 `pagent` 协调生命周期，让 `agent` 和 `turn-loop` 不必了解仓库布局与 Git 命令。
2. **按变动保存回合起点**。无变化的回合省去提交与标签。空树也可作为基线，首轮新增文件能被清理。历史标签保留供后续比较。
3. **分开文件恢复与转录提交**。两处存储可能分别失败，SDK 需要区分恢复前、恢复中和恢复后提交失败，避免把部分修改误报为整体成功。

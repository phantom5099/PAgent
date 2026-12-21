# 会话转录、历史与媒体存储（`session`）

## 模块职责

同一份会话有三种读法。写入方需要完整记录来分配下一回合号，模型需要按实际收到消息的顺序重建有效历史，界面需要按回合展示用户、助手和工具的内容。本模块保存原始 JSONL，并统一决定回滚后哪些记录仍可见。

`agent` 协调写入，`turn-loop` 在空闲压缩提交时短暂取锁。`pagent` 和 `tools-todo` 用 `SessionReader` 查询历史，`context` 读取媒体并将有效记录转为模型消息。`checkpoint` 复用项目目录定位。模型协议、HTTP 格式以及何时启动回合均由上层决定。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开会话定位、转录存取、媒体资产和历史查询所需的接口。 |
| `src/ids.rs` | 解析并校验会话、回合、资产、智能体路径和工作区标识。 |
| `src/paths.rs` | 区分根会话与子会话的位置，计算转录、媒体文件和写锁的磁盘路径。 |
| `src/record.rs` | 定义 JSONL 持久化格式、回合归属和覆盖范围，区分用户消息与附加上下文。 |
| `src/store.rs` | 创建、加载、分叉和删除会话，沿父级查询权限，在取得写锁后分配下一回合编号。 |
| `src/reader.rs` | 读取转录文件与文件指纹，向只读调用方提供会话列表、有效历史与媒体查询。 |
| `src/writer.rs` | 取得会话排他写锁，向转录文件逐条或成批追加记录，并从持锁的文件句柄读取指纹。 |
| `src/assets.rs` | 识别媒体类型，按内容散列去重保存原始字节，并按资产标识读取。 |
| `src/view.rs` | 根据回滚记录确定有效历史，按回合整理供界面展示的消息与工具调用。 |
| `src/error.rs` | 区分输入无效、会话或资产缺失、写锁冲突、读写和转录编解码错误。 |
| `src/tests.rs` | 验证标识校验、写锁互斥、回合编号、历史回滚、资产去重和会话清理。 |
| `Cargo.toml` | 声明 JSON 转录、标识生成与内容散列依赖，存储层不依赖模型或智能体实现。 |

## 类型定义诠释

| 类型 | 含义与选择 |
| --- | --- |
| `WorkspacePath`、`SessionId`、`SessionLocator` | 工作区、根会话 ID 和目标 ID 一起定位转录。`AgentPath` 表达树内层次，例如 `reviewer/checker`，不能直接用作文件路径。 |
| `TurnId`、`SessionMetaRecord` | 回合号从 1 开始。末条元数据保存当前标题、模型、权限和交互资格。`is_first_local_turn` 可区分分叉继承的历史与新会话首次执行。 |
| `PermissionMode`、`SessionInteraction` | 前者由 `ReadOnly`、默认的 `Workspace` 到 `FullAccess` 逐级放宽，后者独立区分 `Interactive` 与 `Unattended`。 |
| `TranscriptRecord` | JSONL 的一条记录。除了用户、助手和工具内容，还包括元数据、附加上下文、收件、压缩、摘要及回滚事件。 |
| `LoadedSession`、`FileFingerprint` | 完整转录、最新元数据和文件指纹。指纹由字节长度和修改时间组成，可提示外部变动，不能替代锁。 |
| `OpenedTurnWriter` | 持锁的 `SessionWriter`、读取的会话和本次应使用的回合号。新建子会话时首轮任务已写入，仍沿用第 1 轮。 |
| `UiTurnView`、`UiTurnItemView` | 按回合排序的展示结果。工具输出保留原文，摘要另作条目，附加上下文不会显示成用户发言。 |
| `IncomingMedia`、`StoredMediaPart`、`AssetData` | 分别表示待存的原始字节、转录中的媒体引用和按 `AssetId` 取回的内容。 |
| `DeletionOutcome` | `deleted` 给出本次实际删除的成员，`result` 表示整体操作结果，两者都要处理。 |

## 对外提供入口

### 只查询已保存的会话

`SessionReader::list` 按每个顶层会话最后一条元数据的 `updated_at_ms` 降序排列。改名、换模型或更改生效权限会更新这个时间，单独追加对话不会。假设先创建 A，稍后创建 B，再回到 A 聊一轮，列表首项仍是 B。

下面的函数读取首项的界面历史。工作区没有会话时返回 `None`，如果 B 还没有消息，则返回 `Some` 包裹的空列表。SDK 调用方可从 `pagent::sessions` 导入这些类型，传入 `runtime.sessions()`。

```rust
use session::{SessionError, SessionLocator, SessionReader, UiTurnView, WorkspacePath};

fn first_session_history(
    reader: &SessionReader,
    cwd: &WorkspacePath,
) -> Result<Option<Vec<UiTurnView>>, SessionError> {
    let Some(meta) = reader.list(cwd)?.into_iter().next() else {
        return Ok(None);
    };
    let locator = SessionLocator::root(meta.cwd, meta.session_id);
    reader.read_ui_turns(&locator).map(Some)
}
```

`read_ui_turns` 展示有效回合中保存的全部工具调用，包括中断时尚无结果的调用。工具输出保留原文，摘要另列，便于回看当时的操作。下一次推理需要的调用配对与压缩由 [`context`](../context/README.md#中断后恢复模型历史) 处理。

`reader.read_asset(&cwd, &asset_id)?` 在同一工作区读取媒体，`asset.to_base64()` 可供模型请求编码。这些同步查询独立打开文件，异步调用方应把文件操作移到阻塞线程。

### 定位、创建与写入

以下为独立调用形式。`store` 由 `SessionStore::new(data_dir)` 构造。只需查询时借出 `store.reader()` 即可。

| 目的 | 调用 |
| --- | --- |
| 从原始路径和 ID 解析，或用已解析的标识定位 | `SessionLocator::parse(path, root_id, target_id)?`、`SessionLocator::for_session(cwd, root, target)` |
| 显式创建根或子定位器 | `SessionLocator::root(cwd, id)`、`SessionLocator::subagent(cwd, root, child)?` |
| 借用工作区、根会话 ID 和当前会话 ID | `locator.cwd()`、`locator.root_session_id()`、`locator.session_id()` |
| 判断是否为子会话、取得所属根会话定位器 | `locator.is_subagent()`、`locator.root_locator()` |
| 从 `AgentPath` 查找父路径或构造直接子路径 | `path.parent_path()`（根返回 `None`）、`path.child(&name)?` |
| 判断严格祖先关系、按完整路径段匹配前缀 | `path.is_ancestor_of(&other)`、`path.matches_prefix(prefix)` |
| 查数据目录和项目根目录 | `store.data_dir()`、`store.project_root_dir(&cwd)` |
| 创建顶层会话或带首轮任务的子会话 | `store.create_session(input, interaction)?`、`store.create_subagent_first_turn(child_input, delegator_path, prompt)?` |
| 读取最新元数据、完整转录或文件指纹 | `store.read_session_meta(&locator)?`、`store.load_session(&locator)?`、`store.file_fingerprint(&locator)?` |
| 从直接父会话到根会话依次读取已保存的权限 | `store.ancestor_permission_modes(&parent, &path)?`，`path` 是目标自身的树内路径 |
| 从完整记录恢复有效历史 | `resolve_effective_records(loaded.records)` |
| 开始回合或取得短时写柄 | `store.open_turn_writer(&locator)?`、`store.open_writer(&locator)?` |
| 持锁追加、批量追加或回合结束后补写 | `writer.append(&record)?`、`writer.append_batch(&records)?`、`writer.append_after_turn(&record)?` |
| 关写柄前读取文件指纹 | `writer.fingerprint()?` |
| 去重保存媒体 | `store.materialize_media(&cwd, &media)?` |
| 保留有效历史至指定回合（含）并创建新顶层会话 | `store.fork_session(&locator, Some(turn_id), mode)?` |
| 查整棵树的子会话元数据或目标的后代 | `store.list_subagent_metas(&cwd, &root_id)?`、`store.list_descendants_bottom_up(&locator)?` |
| 删除子树或按创建时元数据回收空会话 | `store.delete_session_tree(&locator)`、`store.delete_if_untouched_root(&locator, &initial_meta)` |

`normalize_title(raw)?` 把标题整理为单行，移除首尾空白，最多保留 120 个字符。`SessionStore::now_ms()` 提供 Unix 毫秒时间。

## 核心能力设计

### 按父级读取权限

按定位器读取元数据或完整转录时，工作区、会话 ID 和所属根会话必须与定位器一致。子会话缺失谱系时返回 `SessionError::Codec`，以免按根会话处理。

查询 `review/check` 的祖先权限时，从 `review` 的定位器开始，按 `parent_session_id` 向上读到根会话。每一步都要与树内路径的直接父级吻合。若跳过 `review` 或遇到循环，读取会失败，避免遗漏中间约束。同级会话的转录损坏不影响这次查询。存储层只返回各级已保存的模式，由 `agent` 合并运行时约束。

### 为什么回滚后历史只有两轮，下一轮却是第 6 轮

假设转录已有第 1 至 5 轮，随后追加 `Rollback { through_turn_id: 3, reason }`。**回滚无法撤销**。第 3 至 5 轮仍在磁盘，但有效历史只剩 1、2。`open_turn_writer` 从完整记录分配第 6 轮，避免重用已有检查点标签。新写入的第 6 轮在回滚事件之后，仍然可见。这个操作不改变工作区文件。

- 逆序扫描回滚事件，隐藏之前覆盖到指定回合或更晚回合的记录。`Summary` 与 `Compact` 按覆盖的末回合判定。元数据不属于回合，回滚不会还原旧标题或模型。
- `resolve_effective_records` 按 `uuid` 去重摘要。运行时已排队的来信在 `InboxObserved` 处按接收顺序释放，若没有观察标记则在转到下一回合或读取结束时释放。空闲补写有回合号的记录会先写观察标记，防止旧来信移到新记录之后。
- `fork_session` 采用相同的隐藏规则，继承截止点内仍有效的回合记录。新的根元数据继承交互资格，权限采用调用方传入的生效值。分叉自己的首轮号根据继承的记录计算，在本例中是第 3 轮。

### 什么时候必须持锁

创建和分叉在同目录临时文件中完整写入并同步，随后发布为正式文件。创建子会话还要先取锁，把 `SessionMeta` 与 `NewTask` 一起写入，直接交出持锁的首轮写柄。

既有转录通过同目录 `<id>.lock` 上的 OS 排他锁协调写入，锁冲突返回 `SessionError::WriterLocked`。锁与 `.jsonl` 分开，因此读取历史无需等待整个活跃回合。读者不持锁，连续两次查询可能看到不同进度。分配回合号时必须先锁后读，不能复用无锁查询得到的旧记录。

`append_batch` 先编码整批内容，再调用 `write_all` 和 `flush`。缺少末尾换行的完整记录会在首次非空追加时补分隔符。仅打开写柄或追加空批次不会改文件。批量追加没有崩溃事务保证，写入失败时可能已有部分内容落入文件。

### 整树删除与空会话回收

整树删除先锁住各目标文件，锁冲突时不删除成员。实际移除文件或清理锁文件时仍可能中途失败。即使 `result` 为错误，调用方也要按 `deleted` 释放已删除成员的资源。调度器撤回任务时只需条件回收，若写锁已被占用、元数据已变、出现子会话或新增记录，就保留会话。

### 工作区身份与媒体边界

项目目录为 `<data_dir>/projects/<ws_key>`。根转录位于 `sessions/<root>.jsonl`，各层子会话共用 `sessions/<root>/subagents/<child>.jsonl`。Windows 统一路径分隔符，比较、散列和目录键摘要折叠 ASCII 大小写，可读前缀保留原拼写，大小写敏感的数据目录仍可能区分前缀。Unix 保留文件名中的字面反斜杠，不猜测旧记录中的斜杠原意。

单个入站媒体最多 20 MiB，类型由文件头识别。媒体按工作区去重，以内容的 SHA-256 摘要为标识，原始字节写入 `<data_dir>/projects/<ws_key>/assets/`。转录只保存引用，分叉时无需复制媒体字节。

## 数据所有权

- `SessionStore` 持有只读句柄。`reader()` 借出它，克隆只共享不可变的数据目录 `Arc<Path>`。查询结果拥有记录和字节，文件读取结束即可关闭。
- `read_session_meta` 与祖先查询借用定位器，逐行解析转录，只保留最新元数据。祖先查询每读完一级就释放对应的文件和元数据，返回的向量只持有按值复制的权限模式。
- `create_session` 接管输入。`fork_session` 只借用来源定位器，按值返回含新定位器、元数据和已写入记录的 `ForkedSession`。`resolve_effective_records` 接管整批记录，移动保留的正文，避免复制大段工具输出。
- 追加要求独占借用 `&mut SessionWriter`，记录只需借出，成功后可直接移入上下文。释放写柄时先关数据文件，再放开旁路锁，防止下一个写者提前进入。
- `materialize_media` 借用原始字节，调用方保留缓冲区。删除操作借用目标定位器，结果持有已删成员的定位器，文件消失后仍足以定位要清理的派生资源。

## 决策记录

1. **独立保存会话事实**。转录格式与写锁留在存储层，调用方不必依赖模型或 HTTP 协议。空闲时可以释放写锁。
2. **保留原始记录**。回滚无法撤销，与压缩一样只追加事件并统一重放有效历史，回合号从完整记录计算，避免旧检查点被覆盖。
3. **Windows 路径保留原拼写**。比较与目录键摘要按相同规则处理大小写，减少同一工作区被重复加载的机会，同时保留展示所需的路径。
4. **按用途交付读写能力**。SDK 查询、待办回放和模型读取媒体只需 `SessionReader`，会话写入和删除由会话中心等负责生命周期的调用方协调，避免只读调用方接触底层排他写柄。
5. **保留 Unix 路径身份并限定空会话回收**。反斜杠是合法文件名字符，必须保留。取消调度时在锁内核对初始元数据，防止误删已被其他调用方使用的会话。
6. **持久化单一权限模式**。会话存储记录实际生效的模式。分叉时由 `agent` 传入当前值，防止复制子会话尚未更新的旧元数据。
7. **识别分叉后的首次运行**。分叉时用实际继承的末回合计算本地首回合，并把起点保存到新会话元数据。即使分叉后重新打开或回滚，调用方仍可通过 `is_first_local_turn` 判定本次是否首次运行。
8. **单独保存附加上下文**。用户消息与附加内容分别保留身份，共用回合号。相关记录可成批写入，快照、分叉与历史回放使用同一份转录。
9. **保留回合结束时的收件顺序**。中断时尚未处理的来信在回合末尾生效。空闲时通过 `append_after_turn` 向已结束的回合补写内容，写入器把收件边界和借入的记录一起编码，重载后仍能先读到来信。
10. **保留完整的无换行末行**。写柄在持锁时检查文件末字节。若缺少换行符，首次实际追加时将分隔符和新记录一起提交。仅打开写柄、提交空批次或在提交前取消都不会改动原转录。
11. **只返回真正删除的会话**。删除操作清理遗留的锁文件，返回值只包含本次成功删除转录的定位器。错误的根会话标识或重复删除不能触发其他会话的快照清理。
12. **区分已删除成员与操作成败**。锁冲突发生在删除前，文件删除和锁清理则可能中途失败。每成功移除一份转录就记下定位器，即使后续失败也不丢失清理依据。
13. **按谱系查询祖先权限**。遍历整棵树会使无关会话的读取错误阻断当前会话。沿直接父级读取把开销和失败范围限定在祖先链上。

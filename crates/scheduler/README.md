# UTC 定时任务与无人值守会话调度（`scheduler`）

## 模块职责

“每周一检查项目”需要保存计划，让后端按时间发起任务。“等本轮正常结束后再检查”需要沿用当前会话的历史，按前一轮的结束状态决定是否继续。两种任务由不同模块负责。

| 需求 | 谁决定何时启动 | 历史与存储 |
| --- | --- | --- |
| 每周一 UTC 09:00 检查项目 | `scheduler` 按五段 Cron 表达式 `0 9 * * 1` 匹配当前分钟，也支持手动触发。 | 计划保存在 `<data_dir>/automations.json`。每次触发都在目标工作区新建无人值守的根会话，各次结果可以独立查看。 |
| 本轮正常结束后再检查 | `agent` 接收 `MessageDelivery::FollowUp`。会话空闲时直接尝试开局，运行中则等待前序回合正常完成。 | 在原会话中另开一轮。排队的输入只保存在内存中，前序失败、中止或运行时退出后不再执行。 |

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开定时任务管理、触发结果、调度器和 Cron 表达式类型。 |
| `src/cron.rs` | 解析五段 Cron 表达式，判断指定的 UTC 分钟是否匹配任务计划。 |
| `src/manager.rs` | 管理任务增删改查、启停和手动触发，按分钟去重，在无人值守会话中投递任务。 |
| `src/store.rs` | 读写 `automations.json`，检查文件路径并原子保存任务及最近运行状态。 |
| `src/error.rs` | 表达计划无效、任务不存在、存储和执行失败等错误。 |
| `src/tests.rs` | 验证 Cron 字段解析与时间匹配规则。 |
| `Cargo.toml` | 引用会话管理和会话数据类型，由异步运行库驱动定时检查。 |

## 类型定义诠释

- `AutomationId` 是去除首尾空白后长度为 1 到 64 的标识，只允许 ASCII 字母、数字、连字符和下划线。新任务由调度器生成 ID。
- `CronExpr` 持有规范化后的表达式及各字段的有效值集合，重复匹配无需再次解析。
- `CreateAutomationInput` 和 `UpdateAutomationInput` 提供完整任务设置。`AutomationEntry` 另含标识、最近触发结果和内部定时去重记录。名称和任务正文不能为空白，空白模型名按未指定处理，建会话时采用运行时默认模型。
- `TriggerAutomationResult` 返回任务与新会话的 ID。成功表示首条任务消息已投递，后续执行结果应在对应会话中查看。

## 对外提供入口

以下摘录计划匹配与调度管理的公开签名。

```text
impl CronExpr {
    pub fn parse(raw: &str) -> Result<Self, SchedulerError>
    pub fn matches_utc(&self, unix_secs: u64) -> bool
}

impl SchedulerManager {
    pub fn new(
        data_dir: impl AsRef<Path>,
        hub: SessionHub,
        default_model: impl Into<String>,
    ) -> Result<Self, SchedulerError>
    pub fn list_automations(&self) -> Vec<AutomationEntry>
    pub fn create_automation(&self, input: CreateAutomationInput)
        -> Result<AutomationEntry, SchedulerError>
    pub fn update_automation(&self, id: &AutomationId, input: UpdateAutomationInput)
        -> Result<AutomationEntry, SchedulerError>
    pub fn set_enabled(&self, id: &AutomationId, enabled: bool)
        -> Result<AutomationEntry, SchedulerError>
    pub fn delete_automation(&self, id: &AutomationId) -> Result<(), SchedulerError>
    pub async fn trigger_now(&self, id: &AutomationId)
        -> Result<TriggerAutomationResult, SchedulerError>
    pub async fn trigger_now_with_cancel(&self, id: &AutomationId, cancel: &CancellationToken)
        -> Result<TriggerAutomationResult, SchedulerError>
    pub fn spawn_background_loop(&self, shutdown: CancellationToken) -> task::JoinHandle<()>
}
```

`new` 同步加载任务，文件缺失或为空时从空表开始。创建、更新、启停和删除都需要同步写盘，异步调用方应交给阻塞线程。`list_automations` 直接从内存返回按名称和 ID 排序的快照。

`app-server/src/routes/automations.rs` 的手动触发入口先解析路径参数，再传入请求的取消令牌并等待结果。非法标识返回 `InvalidInput`，未知任务返回 `NotFound`，会话创建或消息投递失败可通过 `Agent` 识别。

```rust
let id = AutomationId::parse(&raw_id)
    .map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
let res = deps
    .scheduler()
    .trigger_now_with_cancel(&id, &cancel)
    .await
    .map_err(|err| ApiError::from_scheduler(&err, req_id))?;
```

`enabled` 只控制定时触发。暂停的任务仍能手动运行，手动运行也不会占用同一分钟的定时机会。仅装配 SDK 不会启动巡检。`app-server` 在 `serve_until` 中启动巡检，直接嵌入 SDK 的宿主可调用 `runtime.scheduler().spawn_background_loop(shutdown)`。

## 核心能力设计

### 从触发计划到启动回合

定时和手动触发都把任务的工作区、模型和权限模式交给 `agent` 建立新会话。`agent::start_automation` 只接受空的无人值守根会话，把已保存的任务正文作为首条输入，跳过 `user_prompt_submit`。用户后来向这个会话发消息仍要经过该钩子。`FollowUp` 也属于用户消息，排到队首才执行准入脚本。

会话的权限模式决定工具能直接执行哪些操作。`SessionInteraction::Unattended` 表示即使有人订阅进度，会话也无法获得人工答复或批准。需要批准的操作会返回工具错误。调度器只记录消息投递结果。要确认任务是否完成，可以用手动触发返回的 `session_id` 或计划记录的 `last_session_id` 查看对应会话。

### 分钟匹配与持久化

表达式按 UTC 的分（0 至 59）、时（0 至 23）、日（1 至 31）、月（1 至 12）、星期（0 至 7）排列。各段支持整数、范围、列表、通配符和正步长，星期日可写 `0` 或 `7`。日和星期都不是单独的 `*` 时，任一命中即可。例如 `0 9 1 * 1` 在每月 1 日和每周一的 09:00 触发，重合时只有一次定时触发。

巡检每 15 秒检查当前 UTC 分钟，不补跑停机期间错过的分钟。符合计划且本分钟尚未认领的任务，先把当前分钟写入 `automations.json` 的 `lastFiredMinute` 字段，再创建会话。更新计划和切换启停都保留该记录。写入失败时跳过这次派发，同分钟后续巡检仍可重试。先认领可避免同一分钟重启时重复派发。代价是认领后即使创建会话失败或进程意外退出，这一轮也不会自动补发。

### 取消与停机

SDK 调用方丢弃等待中的 `trigger_now` Future 会通知后台任务取消。若还要等回收完成，可用 `trigger_now_with_cancel`，取消传入的令牌并继续等待。HTTP 客户端断开时，`app-server` 通过该令牌通知调度器，继续跟踪处理任务，直到回收或投递结束。停用或删除计划不会停止已派发的会话。要中止已启动的回合，需向对应会话发送中止请求。

| 时机 | 后果 |
| --- | --- |
| 建会话前观察到取消 | 跳过创建。 |
| 已建会话，在投递前观察到取消 | 不发送任务。`agent` 只回收仍未使用的空会话。其他写者持锁、已有新增记录、元数据改变或已有子会话时保留会话。 |
| 已进入 `agent::start_automation` | 后台任务继续投递并记录结果，取消等待无法撤回消息。 |
| 巡检收到停机信号 | 认领前观察到取消就停止。已经落盘认领的任务继续建会话和投递。调用方等待巡检句柄即可等到本批派发结束，无需等模型完成回合。 |

### 配置提交与运行记录

修改任务设置或认领定时任务时，调度器先向同目录临时文件写入快照并同步，替换 `automations.json` 成功后才更新内存。读写失败由 `Io` 或 `Codec` 报告。

投递结果采用不同的顺序。调度器先更新内存中的时间和错误摘要，有新会话 ID 才替换旧值，再尝试保存整表。任务已删除时跳过更新。保存失败会记录告警，内存结果可能尚未持久化，已经完成的投递仍然有效。因而最近的错误和仍显示的会话 ID 可能对应不同次触发。

## 数据所有权

- 同一 `SchedulerManager` 的克隆共享会话中心、目录、默认模型、内存表和写锁。写入方先取得 `io_lock`，再短暂锁住 `state` 获取最新快照，避免旧结果覆盖并发编辑。磁盘同步时不持有内存表锁。
- 定时与手动触发都把任务快照和管理器句柄移入独立任务，后续修改或删除不撤回这次派发。任务正文移动到新会话，权限模式按值复制。若需回收，初始元数据交给会话管理者核对。
- 手动触发的外层 Future 持有取消守卫，丢弃时通知后台任务。`trigger_now_with_cancel` 借用外部令牌，守卫只取消本次派发的子令牌。巡检由启动者持有令牌和等待句柄。停止巡检要取消令牌并等待句柄，单独丢弃句柄会让任务继续运行。

## 决策记录

1. 将调度与会话写入分开。创建、消息投递和空会话回收都交给 `agent`，调度器无需取得会话写句柄。
2. **UTC 分钟去重和手动取消**。巡检按分钟去重，停机时排空已认领的任务。SDK 取消等待时，只有在投递前观察到取消才尝试回收未使用的会话。
3. **分开权限模式与交互资格**。自动化任务只保存一种权限模式。会话创建时固定无人值守，避免有观察者接入后改变审批资格。
4. **区分调度任务与用户消息**。调度器把任务正文移交给 `agent::start_automation`，只用于启动新建的无人值守会话。后续用户提交依然经过输入钩子。
5. **收窄调度入口**。`agent::start_automation` 和 `agent::reclaim_untouched_session` 只用于调度器与会话协作，嵌入方通过调度器启动自动化。
6. **分开取消通知与等待收尾**。手动触发可接收外部取消令牌，让服务能在客户端断开时撤销尚未投递的任务，并在释放目录锁前等到会话回收结束。

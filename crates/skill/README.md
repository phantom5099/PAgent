# 查找工作区技能与读取 SKILL.md（`skill`）

## 模块职责

给定工作区，就能一次查出当前可用的技能。`skill` 负责寻找 `SKILL.md`、处理同名覆盖、读取原文。宿主 `pagent` 共享一个 `SkillRegistry`，供设置页列目录、回合开局生成提示词和模型按需调用 `use_skill`。回合引擎负责冻结提示词。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 导出查询类型和工具注册函数。 |
| `src/registry.rs` | 限定目录范围，合并来源，列出摘要、读取全文或生成提示词。 |
| `src/name.rs` | 解析用于精确匹配的技能名。 |
| `src/frontmatter.rs` | 从文件头提取顶层 `name` 和 `description`。 |
| `src/tool.rs` | 将 `use_skill` 绑定到调用者工作区，在阻塞线程中读盘。 |
| `src/error.rs` | 区分非法名称、未找到、文件超限和 I/O 故障。 |
| `src/tests.rs` | 验证同名覆盖、单个来源故障和全部现存来源故障。 |
| `Cargo.toml` | 声明工具、异步任务、参数解析和诊断依赖。 |

## 类型定义诠释

- `SkillScope::Global` 只查 `<data_dir>/skills/`。`SkillScope::Workspace(cwd)` 同时查全局和 `<cwd>/.pagent/skills/`。传入的是工作区根目录。
- `SkillName` 是查找键。去掉首尾空白后允许 1 至 64 个 Unicode 标量值，拒绝 `/`、`\`、`..` 和控制字符。匹配区分大小写。
- `SkillSummary` 持有生效的 `name`、`description`、规范化的 `skill_path` 和 `source`。`SkillSource::Global`、`Project` 分别标识实际选中的全局文件和项目文件。摘要路径只反映本次扫描，读取时应按名称查找。
- `SkillError` 将无效输入 `InvalidName` 与查询失败 `NotFound`、`TooLarge`、`Io` 分开。目录中可见的文件仍可能超出全文读取上限。

## 对外提供入口

### 查询和注册签名

```text
impl SkillRegistry {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self
    pub fn list_skills(&self, scope: &SkillScope) -> Result<Vec<SkillSummary>, SkillError>
    pub fn read_skill_body(&self, scope: &SkillScope, name: &SkillName) -> Result<String, SkillError>
    pub fn format_prompt_catalog(&self, cwd: &Path) -> Option<String>
}

impl SkillName {
    pub fn parse(raw: &str) -> Result<Self, SkillError>
    pub fn as_str(&self) -> &str
}

impl SkillSource {
    pub const fn as_str(self) -> &'static str
}

pub fn register_skill_tools(builder: &mut ToolRegistryBuilder, registry: Arc<SkillRegistry>)
```

### 一次查询工作区的有效技能

在 SDK 中，`runtime.skills()` 借出运行时的注册表。传入工作区即可获取合并后的列表，无需再查一次全局目录。

```rust
use std::path::PathBuf;
use skill::{SkillError, SkillRegistry, SkillScope, SkillSummary};

fn available(registry: &SkillRegistry, workspace: PathBuf) -> Result<Vec<SkillSummary>, SkillError> {
    registry.list_skills(&SkillScope::Workspace(workspace))
}
```

例如，全局安装了 `review` 和 `lint`，项目的 `.pagent/skills/team/SKILL.md` 在文件头声明 `name: review`。上面的调用按名称依次返回 `lint`（全局）和 `review`（项目）。项目目录名 `team` 不会成为另一个入口。只查 `Global` 仍能看到全局版 `review`。

### 已知名称时直接读取

```rust
use skill::{SkillError, SkillName, SkillRegistry, SkillScope};

fn review(registry: &SkillRegistry, scope: &SkillScope) -> Result<String, SkillError> {
    registry.read_skill_body(scope, &SkillName::parse("review")?)
}
```

### 工具与提示词

- 组合根调用 `register_skill_tools(&mut builder, skills)`，把共享的 `Arc<SkillRegistry>` 交给工具。模型调用 `use_skill` 并传入 `{"name":"review"}`，得到包含文件头的 UTF-8 Markdown 全文。参数非法、找不到文件、超限、读盘失败或阻塞任务失败都会返回工具错误。
- 需要开场索引时，`registry.format_prompt_catalog(cwd)` 返回由名称、来源与简介组成的提示词段。没有可用技能或发现失败时返回 `None`。

## 核心能力设计

1. 在每个来源下只检查一级子目录中的 `SKILL.md`。规范化后，技能目录须位于数据根或工作区内，子目录和文件须留在对应技能目录内。读取全文前再检查文件路径，缩短路径被替换的风险窗口。
2. 列表只读取每份文件开头至多 16 KiB。首行和结束行均以 `---` 分隔时，提取顶层单行值并去掉成对引号。不解析完整 YAML。未取得名称时使用子目录名，未取得简介时用空串。无效名称或无法读取、解码的文件头会被跳过。
3. 各来源按子目录名排序后依次写入同一张有序表。相同技能名以后写入的为准，项目排在全局之后。来源不存在视为空。目录出错且另一个来源成功扫描时记录告警、保留可用结果，否则列表和读取返回 `Io`。
4. 每次查询独立扫描。全文最多 256 KiB，超出时返回 `TooLarge`，不截断。回合中途修改文件后，`use_skill` 可以读到新内容，已冻结的提示词仍保留开局摘要。

## 数据所有权

- `SkillRegistry` 只保存数据根路径。运行时、提示词回调与工具共享 `Arc<SkillRegistry>`，工作区随每次调用传入，避免不同项目共用错误的覆盖结果。
- 三个查询入口同步读盘，借用作用域或路径，返回独立的摘要列表或字符串。扫描表随查询释放。异步宿主应在阻塞线程池调用这些入口。
- `use_skill` 启动时先检查取消，再把名称、工作区和共享句柄移入阻塞任务。已经开始的同步读取可继续完成，取消不会强行中断文件系统调用。

## 决策记录

1. 将技能发现放在独立模块。回合引擎只接收目录回调和工具，技能文件布局可以独立调整。
2. 目录和全文共用覆盖规则，分别限制扫描与读取大小。长指令按需进入模型上下文，代价是每次读取重新扫描。
3. 将工具准备和执行分开，允许只读技能查询与其他安全调用并行。
4. 按运行时共享工具、按回合刷新目录。切换工作区无需重建注册表。

# 会话待办清单（`tools-todo`）

## 模块职责

模型通过 `todo_write` 替换当前会话的整份清单，通过 `todo_read` 取回有效历史中的最近一份清单。工具负责条目格式和校验，回合引擎保存结果，`session` 负责按回滚记录重建有效历史。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开待办清单读写工具的注册入口。 |
| `src/todo.rs` | 定义待办项和状态，校验整份清单，从有效转录中读取最近一次成功写入的清单。 |
| `src/tests.rs` | 验证去除首尾空白后重复的标识会被拒绝。 |
| `Cargo.toml` | 引用工具契约与会话记录类型，待办清单沿用会话转录保存。 |

## 类型定义诠释

- `TodoItem` 的 `id`、`content` 和 `status` 是每一项的必填字段。`id` 在本次提交的清单内唯一，跨次更新可以复用。
- `TodoStatus` 接受 `pending`、`in_progress`、`completed`，分别表示待处理、进行中和已完成。工具只校验本次提交，不检查上次状态与本次状态之间的转换。
- `TodoListPayload` 保存有序的 `todos` 数组。以上类型均为私有。两项工具间传递的是普通工具结果中的 JSON 文本。

## 对外提供入口

### 注册签名

```text
pub fn register_todo_tools(builder: &mut ToolRegistryBuilder, reader: SessionReader)
```

### 宿主调用

```rust
use session::SessionReader;
use tool::ToolRegistry;

fn todo_tools(reader: SessionReader) -> ToolRegistry {
    let mut builder = ToolRegistry::builder();
    tools_todo::register_todo_tools(&mut builder, reader);
    builder.build()
}
```

### 模型调用

`todo_write` 接收整份清单，成功时返回相同结构。下面的参数把当前清单替换为一项任务。

```json
{"todos":[{"id":"review","content":"核对示例","status":"in_progress"}]}
```

`todo_read` 使用 `{}`。该写入被记录后即可读回上面的对象。发送 `todo_write` 参数 `{"todos":[]}` 可明确清空清单，读取时不会再向前寻找旧的非空版本。

## 核心能力设计

1. `todo_write` 串行执行。先去除 `id` 和 `content` 的首尾空白再判空、查重。整份校验成功才返回规范化 JSON。解析失败、空白字段、重复 ID 或无效状态返回工具错误，不会部分更新。
2. `todo_read` 可以并行。按工作区、根会话 ID 和当前会话 ID 定位转录。`SessionReader::read_ui_turns` 已排除被回滚的记录，工具逆序查找可解析为清单的 `todo_write` 结果。纯文本失败结果会跳过。
3. 从未写过有效清单时返回 `{"todos":[]}`。定位失败、读盘失败、任务异常或取消都返回工具错误，调用方可以区分读取失败和空清单。

## 数据所有权

- 写工具借用参数文本，校验后将规范化条目编码为独立字符串，交给回合引擎提交。它没有会话写句柄，也不修改用户文件。
- 读工具接管 `SessionReader`。每次调用把句柄副本和本次会话定位器移入阻塞任务，任务结束后释放历史视图。回合取消时工具停止等待，已经派发的同步读取仍可能完成。

## 决策记录

1. 将清单格式留在工具内。会话只保存普通工具结果，无需增加专用转录类型。
2. 从有效历史恢复最近的清单，回滚不需要同步清理旁路文件。代价是读取时需要加载历史。
3. 将准备和执行分开，读写经统一调度。清单更新不申请工作区写入权限。
4. 将会话身份移入调用上下文。工具组共享只读句柄，同一工作区的不同会话可以保有独立清单。

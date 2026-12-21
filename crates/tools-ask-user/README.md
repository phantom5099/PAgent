# 结构化用户提问（`tools-ask-user`）

## 模块职责

`ask_user` 将一组题目交给宿主展示，按照同一份题面校验答复，并把答案返回模型。`tools-ask-user` 定义题型和交付规则，`pagent` 适配交互端口，根会话 Actor 管理挂起请求、订阅和撤回。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开注册入口、问题与答案类型、提问端口。 |
| `src/ask.rs` | 解析模型参数，检查题目和选项，发起提问并格式化结果。 |
| `src/question.rs` | 定义题面、答案和单次待答对象，按原题校验答案并交付结果。 |
| `src/tests.rs` | 验证拒绝非法题目、答错后重试、交付与撤回的先后顺序。 |
| `Cargo.toml` | 引入工具契约、结构化数据与单次异步通知依赖。 |

## 类型定义诠释

- `AskUserRequest` 用 `id` 标识这次交互，用 `call_id` 关联工具调用。`AskQuestion.id` 仅需在这一组题目内唯一，`AskAnswer.id` 用它对上原题。
- `QuestionKind` 将单选 `Single`、多选 `Multiple` 和文本 `Text` 分开。仅选择题携带 `options`。
- `AskUserReply` 允许提交整组答案 `Answered` 或主动取消 `Cancelled`。`AskUserOutcome` 还包括宿主不可用 `Unavailable`，展示端不能提交这一状态。
- `PendingQuestion` 保存原题和唯一发送端。`AskCommitOutcome::Committed` 表示已交付，`InvalidAnswer` 允许按原题重试，`NotFound` 表示发送端已消耗或接收端已关闭。

## 对外提供入口

### 端口和待答对象签名

```text
pub fn register_ask_user_tool(builder: &mut ToolRegistryBuilder, port: impl AskUserPort + 'static)

pub trait AskUserPort: Send + Sync {
    fn ask(
        &self,
        ctx: &ToolContext<'_>,
        pending: PendingQuestion,
        wait: impl Future<Output = Option<AskUserOutcome>> + Send,
    ) -> impl Future<Output = Result<AskUserOutcome, String>> + Send;
}

impl PendingQuestion {
    pub const fn request(&self) -> &Arc<AskUserRequest>
    pub fn is_closed(&self) -> bool
    pub fn try_commit(&mut self, reply: AskUserReply) -> AskCommitOutcome
    pub fn cancel(self)
}
```

### 宿主提交答复

宿主注册时调用 `register_ask_user_tool(builder, Questions(hub))`。在持有对应待答对象的交互处理器中，可以这样提交一道单选题的答复。

```rust
use tools_ask_user::{AskAnswer, AskCommitOutcome, AskUserReply, PendingQuestion};

fn choose(pending: &mut PendingQuestion) -> AskCommitOutcome {
    let answer = AskAnswer { id: "scope".into(), values: vec!["全部".into()] };
    pending.try_commit(AskUserReply::Answered(vec![answer]))
}
```

### 模型输入和输出

```json
{"questions":[{"id":"scope","prompt":"检查哪些文件？","questionType":"single","options":["全部","仅变更文件"]}]}
```

答复成功后返回 `{"answers":[{"questionId":"scope","values":["全部"]}]}`。请求格式错误、用户取消、交互不可用或端口返回错误时，模型收到工具错误。

## 核心能力设计

1. 提问串行执行。`questions` 至少有一题，去除首尾空白后的 ID 唯一，ID 和题干都非空。选择题去除选项两端空白、过滤空项后须至少剩一项。文本题省略 `options`。无效题目不会交给端口。
2. 端口用调用上下文定位发起会话。宿主将待答对象交给根会话，展示端只收到可共享的题面。没有可交互订阅者时释放发送端，等待结果为 `Unavailable`。
3. 每题须恰好回答一次。`single` 必须精确选中一个候选值，`multiple` 至少选一个且不能重复，`text` 恰有一个非空白字符串。题号未知、漏答或答案非法时保留待答对象。
4. 答案通过校验或用户明确取消后，只能成功交付一次。回合取消时等待端先关闭接收通道，再取出并发交付的结果。若还没有结果，`wait` 返回 `None`，宿主撤回挂起项并按取消结束。

## 数据所有权

`AskUserPort::ask` 只借用本次上下文，按值接管待答对象和等待任务。`Arc<AskUserRequest>` 允许已发出的事件和重连快照继续展示题目，但只有持有 `PendingQuestion` 的一方可以答复。`try_commit` 可变借用对象，校验成功才移出发送端。`cancel` 消费对象并尝试通知等待端。

## 决策记录

1. 让题型与校验归工具所有，扩充题型无需改动会话调度。
2. 校验成功后才交付，用户可以纠正答案，无需让模型再次发起提问。
3. 提问只在执行阶段登记，避免未开始的调用占用等待位置。
4. 将唯一答复权交给会话。事件自带只读题面，订阅者无需另查原题。
5. 输入和答复校验错误只描述类别，避免回显题目、选项或答案。

//! 按名称查找工具，按首次注册顺序保留各模块的工具排列。

use std::sync::Arc;

use indexmap::IndexMap;

use crate::{Tool, ToolSpec};

/// 运行时共享的只读工具目录。克隆后仍访问同一批实现。
///
/// 下面的工具在执行时读取调用者身份。两个会话共用一个注册项。
///
/// ```
/// use std::borrow::Cow;
/// use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
/// use tokio_util::sync::CancellationToken;
/// use tool::{CallProgress, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome,
///            ToolRegistry, ToolSpec};
///
/// struct Caller;
/// impl Tool for Caller {
///     fn spec(&self) -> ToolSpec {
///         ToolSpec {
///             name: "caller",
///             description: "Return this session ID",
///             parameters_schema_json: r#"{"type":"object"}"#,
///             parallel_safe: true,
///             modifies_files: false,
///             accesses_network: false,
///         }
///     }
///
///     fn prepare<'a>(&'a self, _: &'a str, _: &'a ToolContext<'a>) -> PrepareFuture<'a> {
///         PreparedCall::plain(|ctx| async move { ToolOutcome::ok(ctx.session_id()) })
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut builder = ToolRegistry::builder();
/// builder.register(Caller);
/// let registry = builder.build();
/// let caller = registry.get("caller").ok_or("missing tool")?;
/// let workspace = tempfile::tempdir()?;
/// let policy = ExecutionPolicy::new(
///     workspace.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled,
/// );
/// let cancel = CancellationToken::new();
/// for id in ["root", "child"] {
///     let ctx = ToolContext::new(id, "root", "call", Cow::Borrowed(&policy), &cancel);
///     let plan = caller.prepare("{}", &ctx).await.map_err(|error| error.text)?;
///     let facts = plan.facts(caller.spec());
///     assert!(!facts.mutates && !facts.network && !facts.process && facts.requested.is_none());
///     let CallProgress::Complete(result) = plan.execute(ctx.clone()).await else {
///         return Err("unexpected extra stage".into());
///     };
///     assert_eq!(result, ToolOutcome::ok(id));
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Default)]
pub struct ToolRegistry {
    tools: Arc<IndexMap<&'static str, Box<dyn Tool>>>,
}

impl ToolRegistry {
    /// 创建空注册表构建器。
    #[must_use]
    pub fn builder() -> ToolRegistryBuilder {
        ToolRegistryBuilder::default()
    }

    /// 按名称借用实现。未注册的名称返回 `None`。
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&dyn Tool> {
        self.tools.get(name).map(Box::as_ref)
    }

    /// 按首次注册顺序返回全部工具规格。
    #[must_use]
    pub fn specs(&self) -> Vec<ToolSpec> {
        self.tools.values().map(|t| t.spec()).collect()
    }

    /// 通知全部实现清理指定会话的资源。工具本身仍留在目录中。
    pub fn close_session(&self, session_id: &str) {
        for tool in self.tools.values() {
            tool.on_session_closed(session_id);
        }
    }
}

/// 在共享目录前收集工具。注册时转移实现的所有权，构建后不能继续追加。
#[derive(Default)]
pub struct ToolRegistryBuilder {
    tools: IndexMap<&'static str, Box<dyn Tool>>,
}

impl ToolRegistryBuilder {
    /// 新工具追加到末尾，同名工具在原位置替换实现。
    pub fn register<T: Tool + 'static>(&mut self, tool: T) -> &mut Self {
        let name = tool.spec().name;
        self.tools.insert(name, Box::new(tool));
        self
    }

    /// 冻结为只读共享 [`ToolRegistry`]。
    #[must_use]
    pub fn build(self) -> ToolRegistry {
        ToolRegistry {
            tools: Arc::new(self.tools),
        }
    }
}

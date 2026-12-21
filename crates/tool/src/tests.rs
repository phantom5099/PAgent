use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use crate::{
    CallProgress, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistry,
    ToolSpec,
};

struct EchoTool(&'static str);

impl Tool for EchoTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.0,
            description: "Echo input",
            parameters_schema_json: r#"{"type":"object"}"#,
            parallel_safe: false,
            modifies_files: true,
            accesses_network: true,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |_| async move { ToolOutcome::ok(arguments_json) })
    }
}

#[tokio::test]
async fn tools_keep_registration_order_and_declared_capabilities() {
    let mut builder = ToolRegistry::builder();
    builder
        .register(EchoTool("second"))
        .register(EchoTool("first"))
        .register(EchoTool("extra"))
        .register(EchoTool("second"));
    let registry = builder.build();
    let names: Vec<_> = registry.specs().into_iter().map(|spec| spec.name).collect();
    assert_eq!(names, ["second", "first", "extra"]);

    let ws = tempdir().unwrap();
    let cancel = CancellationToken::new();
    let policy = ExecutionPolicy::new(ws.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled);
    let ctx = ToolContext::new(
        "s1",
        "s1",
        "call-2",
        std::borrow::Cow::Borrowed(&policy),
        &cancel,
    );
    let tool = registry.get("first").unwrap();
    let plan = tool.prepare("input", &ctx).await.unwrap();
    let facts = plan.facts(tool.spec());
    assert!(facts.mutates && facts.network);
    let CallProgress::Complete(result) = plan.execute(ctx.clone()).await else {
        panic!("unexpected continuation");
    };
    assert_eq!(result.text, "input");
}

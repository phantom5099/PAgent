//! 注册同一会话树内的派生、发信、列举、等待和中断工具。
//! 工具从调用上下文定位发起者，目标由模型提供。会话中心检查树关系并调度操作。

mod tools;

#[cfg(test)]
mod tests;

pub use tools::register_subagent_tools;

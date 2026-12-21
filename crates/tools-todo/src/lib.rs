//! `todo_write` 生成整份清单的工具结果，由回合引擎写入转录。
//! `todo_read` 从当前会话的有效历史读取最近一份清单，因此回滚也会改变读取结果。

mod todo;

#[cfg(test)]
mod tests;

pub use todo::register_todo_tools;

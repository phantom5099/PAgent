//! 连接本机已运行的 CDP 端点，提供导航、页面文本快照、点击与输入。
//! 成功导航会为当前会话登记目标主机。后续操作在页面内检查主机，浏览器与标签页由外部管理。

mod cdp;
mod tools;

#[cfg(test)]
mod tests;

pub use tools::register_browser_tools;

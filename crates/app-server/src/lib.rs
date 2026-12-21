//! 将已有的 `pagent` 运行时绑定到本机回环地址，提供 HTTP 接口和 SSE 事件流。
//!
//! 调用 [`bind_loopback`] 后即可读取 [`RunningServer::port`]。
//! 用 [`RunningServer::serve_until`] 启动服务并等待停机，服务退出不会关闭调用方保留的运行时。

mod error;
mod lease;
mod middleware;
mod routes;
mod server;
mod sse;

#[cfg(test)]
mod tests;

pub use server::{RunningServer, ServerError, bind_loopback};

//! 按完整模型 ID 从内置目录选择供应商，统一不同协议的消息、增量和工具调用。
//!
//! [`ModelCatalog`] 可离线查询。[`HttpModelClient`] 在推理时通过宿主查询凭据，
//! 通过 [`ModelClient`] 向调用者交付增量和最终结果。会话记录与消息的转换由调用方负责。

mod catalog;
mod client;
mod error;
mod openai_chat;
mod openai_responses;
mod secret;
mod transport;
mod types;

#[cfg(test)]
mod tests;

pub use catalog::{
    ModelCapabilities, ModelCatalog, ModelEntry, ModelSelection, ModelSelectionError,
};
pub use client::{DeltaSink, HttpModelClient, ModelClient};
pub use error::LlmError;
pub use types::{
    CompletionRequest, CompletionResponse, ContentPart, ModelMessage, ReasoningBlock, StreamDelta,
    TokenUsage, ToolCallRequest, ToolDefinition,
};

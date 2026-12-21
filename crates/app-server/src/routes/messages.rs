//! 消息投递、跨回合观察与显式中止。投递意图交由会话在提交时裁决。

use std::{fmt, marker::PhantomData};

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use pagent::{
    AssembledRuntime,
    sessions::{
        IncomingMedia, IncomingPart, MessageDelivery, SendMessageInput, SendMessageOutcome,
        SessionId, SubscriberKind, TurnId,
    },
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{MapAccess, Visitor, value::MapAccessDeserializer},
};
use tokio_util::sync::CancellationToken;

use super::parse_locator;
use crate::{error::ApiError, middleware::RequestId, sse::into_sse_response};

#[derive(Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireInputPart {
    Text {
        text: String,
    },
    Media {
        data_base64: String,
        #[serde(default)]
        filename: Option<String>,
    },
}

#[derive(Deserialize)]
pub(super) struct PostMessageRequest(#[serde(deserialize_with = "object")] MessageRequest);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MessageRequest {
    cwd: String,
    input: Vec<WireInputPart>,
    input_id: Option<String>,
    #[serde(deserialize_with = "object")]
    delivery: DeliveryRequest,
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum DeliveryRequest {
    Auto {
        #[serde(default = "default_interactive")]
        interactive: bool,
        #[serde(default)]
        detach: bool,
    },
    Steer {
        expected_turn_id: TurnId,
    },
    FollowUp {},
}

#[derive(Serialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum AcceptedMessageResponse {
    Started {
        session_id: SessionId,
        turn_id: TurnId,
    },
    Queued {
        session_id: SessionId,
        turn_id: TurnId,
        input_id: String,
    },
    Scheduled {
        session_id: SessionId,
        input_id: String,
    },
}

#[derive(Deserialize)]
pub(super) struct EventsQuery {
    cwd: String,
    #[serde(default = "default_interactive")]
    interactive: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AbortRequest {
    cwd: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AbortResponse {
    ok: bool,
}

pub(super) async fn post_message(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Extension(shutdown): Extension<CancellationToken>,
    Path(id): Path<String>,
    Json(PostMessageRequest(body)): Json<PostMessageRequest>,
) -> Result<Response, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let parts = decode_input_parts(body.input, &request_id)?;
    let outcome = deps
        .hub()
        .send_message(
            &locator,
            SendMessageInput {
                parts,
                input_id: body.input_id,
                delivery: body.delivery.into(),
            },
        )
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;

    let accepted = match outcome {
        SendMessageOutcome::Started {
            turn_id,
            subscription: Some(sub),
            ..
        } => return Ok(into_sse_response(sub, Some(turn_id), shutdown).into_response()),
        SendMessageOutcome::Started {
            session_id,
            turn_id,
            subscription: None,
        } => AcceptedMessageResponse::Started {
            session_id,
            turn_id,
        },
        SendMessageOutcome::Queued {
            session_id,
            turn_id,
            input_id,
        } => AcceptedMessageResponse::Queued {
            session_id,
            turn_id,
            input_id,
        },
        SendMessageOutcome::Scheduled {
            session_id,
            input_id,
        } => AcceptedMessageResponse::Scheduled {
            session_id,
            input_id,
        },
    };
    Ok((StatusCode::ACCEPTED, Json(accepted)).into_response())
}

pub(super) async fn subscribe_events(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Extension(shutdown): Extension<CancellationToken>,
    Path(id): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Result<Response, ApiError> {
    let locator = parse_locator(&query.cwd, &id, &request_id)?;
    let sub = deps
        .hub()
        .subscribe_events(&locator, subscriber_kind(query.interactive))
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(into_sse_response(sub, None, shutdown).into_response())
}

pub(super) async fn abort_turn(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<AbortRequest>,
) -> Result<Json<AbortResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    deps.hub()
        .abort_turn(&locator)
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(AbortResponse { ok: true }))
}

// Serde 派生的结构体和带标签枚举也接受位置数组。协议要求具名字段，原始键交给派生实现检查。
fn object<'de, T: Deserialize<'de>, D: Deserializer<'de>>(input: D) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    input.deserialize_map(Object(PhantomData))
}

impl From<DeliveryRequest> for MessageDelivery {
    fn from(request: DeliveryRequest) -> Self {
        match request {
            DeliveryRequest::Auto {
                interactive,
                detach,
            } => Self::Auto {
                subscribe: (!detach).then_some(subscriber_kind(interactive)),
            },
            DeliveryRequest::Steer { expected_turn_id } => Self::Steer { expected_turn_id },
            DeliveryRequest::FollowUp {} => Self::FollowUp,
        }
    }
}

const fn default_interactive() -> bool {
    true
}

const fn subscriber_kind(interactive: bool) -> SubscriberKind {
    if interactive {
        SubscriberKind::Interactive
    } else {
        SubscriberKind::Headless
    }
}

fn decode_input_parts(
    raw: Vec<WireInputPart>,
    request_id: &RequestId,
) -> Result<Vec<IncomingPart>, ApiError> {
    let mut parts = Vec::with_capacity(raw.len());
    for part in raw {
        match part {
            WireInputPart::Text { text } => parts.push(IncomingPart::Text(text)),
            WireInputPart::Media {
                data_base64,
                filename,
            } => {
                let bytes = STANDARD.decode(&data_base64).map_err(|_| {
                    ApiError::invalid_input("invalid base64 media payload", request_id.clone())
                })?;
                parts.push(IncomingPart::Media(IncomingMedia { bytes, filename }));
            }
        }
    }
    Ok(parts)
}

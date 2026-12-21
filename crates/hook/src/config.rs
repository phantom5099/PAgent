//! 从 hooks.yaml 加载规则，拒绝事件与匹配条件不相容的配置。

use std::{fs, io::ErrorKind, path::Path, time::Duration};

use serde::Deserialize;

use crate::{CompactTrigger, HookError, event::Event};

#[derive(Deserialize)]
struct RawRule {
    #[serde(flatten)]
    point: Point,
    command: String,
    #[serde(alias = "timeoutMs")]
    timeout_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HooksFile {
    #[serde(default)]
    hooks: Vec<RawRule>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Point {
    SessionStart {},
    UserPromptSubmit {},
    PreToolUse { matcher: Option<String> },
    PostToolUse { matcher: Option<String> },
    PermissionRequest {},
    PreCompact { matcher: Option<CompactTrigger> },
    PostCompact { matcher: Option<CompactTrigger> },
    SubagentStart {},
    SubagentStop {},
    Stop {},
    Interrupt {},
    TurnEnd {},
}

pub(crate) struct Rule {
    pub(crate) point: Point,
    pub(crate) command: String,
    pub(crate) timeout: Duration,
}

impl TryFrom<RawRule> for Rule {
    type Error = HookError;

    fn try_from(raw: RawRule) -> Result<Self, Self::Error> {
        if raw.command.trim().is_empty() {
            return Err(HookError::EmptyCommand);
        }
        Ok(Self {
            point: raw.point,
            command: raw.command,
            timeout: Duration::from_millis(raw.timeout_ms.unwrap_or(10_000).clamp(1, 60_000)),
        })
    }
}

impl Rule {
    pub(crate) fn matches(&self, event: &Event<'_>) -> bool {
        match &self.point {
            Point::SessionStart {} => matches!(event, Event::SessionStart),
            Point::UserPromptSubmit {} => matches!(event, Event::UserPromptSubmit { .. }),
            Point::PreToolUse { matcher: name } => {
                matches!(event, Event::PreToolUse { tool_name, .. } if name.as_deref().is_none_or(|n| n == *tool_name))
            }
            Point::PostToolUse { matcher: name } => {
                matches!(event, Event::PostToolUse { tool_name, .. } if name.as_deref().is_none_or(|n| n == *tool_name))
            }
            Point::PermissionRequest {} => matches!(event, Event::PermissionRequest { .. }),
            Point::PreCompact { matcher: expected } => {
                matches!(event, Event::PreCompact { trigger } if expected.is_none_or(|t| t == *trigger))
            }
            Point::PostCompact { matcher: expected } => {
                matches!(event, Event::PostCompact { trigger, .. } if expected.is_none_or(|t| t == *trigger))
            }
            Point::SubagentStart {} => matches!(event, Event::SubagentStart { .. }),
            Point::SubagentStop {} => matches!(event, Event::SubagentStop { .. }),
            Point::Stop {} => matches!(event, Event::Stop { .. }),
            Point::Interrupt {} => matches!(event, Event::Interrupt),
            Point::TurnEnd {} => matches!(event, Event::TurnEnd { .. }),
        }
    }
}

pub(crate) fn load_rules_from_data_dir(data_dir: &Path) -> Result<Vec<Rule>, HookError> {
    let path = data_dir.join("hooks.yaml");
    let raw = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => return Err(HookError::ReadFailed { path, source }),
    };
    let parsed: Option<HooksFile> =
        yaml_serde::from_str(&raw).map_err(|source| HookError::InvalidYaml {
            path,
            source: Box::new(source),
        })?;
    parsed
        .map(|file| file.hooks)
        .unwrap_or_default()
        .into_iter()
        .map(Rule::try_from)
        .collect()
}

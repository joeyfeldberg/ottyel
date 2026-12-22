//! A playback step is one recorded span. Messages, tool requests and inference
//! detail events enrich a step, never create another execution or model charge.
mod context;
mod usage;

use super::{AttributeMap, SpanDetail, first_string, first_u64};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    Model,
    Agent,
    Retrieval,
    Tool,
    Workflow,
    Embedding,
    Rerank,
    Guardrail,
    Evaluation,
    Prompt,
    Other,
}

impl Kind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Model => "Model",
            Self::Tool => "Tool",
            Self::Agent => "Agent",
            Self::Retrieval => "Retrieval",
            Self::Workflow => "Workflow",
            Self::Embedding => "Embedding",
            Self::Rerank => "Rerank",
            Self::Guardrail => "Guardrail",
            Self::Evaluation => "Evaluation",
            Self::Prompt => "Prompt",
            Self::Other => "Other AI",
        }
    }
}

pub(crate) fn classify(a: &AttributeMap) -> Option<Kind> {
    let op = first_string(
        a,
        &[
            "openinference.span.kind",
            "llm.span.kind",
            "gen_ai.operation.name",
            "llm.operation",
        ],
    );
    let has = |keys: &[&str]| keys.iter().any(|k| a.contains_key(*k));
    Some(
        match op
            .as_deref()
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "llm" | "chat" | "completion" | "completions" | "text_completion"
            | "generate_content" | "generate_text" | "inference" | "responses"
            | "chat.completions" => Kind::Model,
            "agent" | "invoke_agent" | "create_agent" | "agent_step" | "agent.step"
            | "invoke_agent_step" => Kind::Agent,
            "tool" | "execute_tool" | "tool_call" => Kind::Tool,
            "retrieve" | "retriever" | "retrieval" => Kind::Retrieval,
            "chain" | "workflow" | "invoke_workflow" => Kind::Workflow,
            "embedding" | "embeddings" => Kind::Embedding,
            "rerank" | "reranker" => Kind::Rerank,
            "guardrail" => Kind::Guardrail,
            "evaluator" | "evaluation" | "evaluate" => Kind::Evaluation,
            "prompt" => Kind::Prompt,
            _ if has(&[
                "tool.name",
                "gen_ai.tool.name",
                "llm.tool.name",
                "gen_ai.tool.call.arguments",
                "gen_ai.tool.call.result",
                "gen_ai.tool.call.id",
            ]) =>
            {
                Kind::Tool
            }
            _ if has(&[
                "retrieval.documents",
                "gen_ai.retrieval.documents",
                "gen_ai.retrieval.query.text",
            ]) || a.keys().any(|k| k.starts_with("retrieval.documents.")) =>
            {
                Kind::Retrieval
            }
            _ if has(&[
                "llm.model_name",
                "gen_ai.request.model",
                "gen_ai.response.model",
                "openinference.model",
                "llm.input_messages",
                "llm.output_messages",
                "llm.prompt",
                "llm.response",
                "gen_ai.input.messages",
                "gen_ai.output.messages",
                "gen_ai.prompt.0.content",
                "llm.prompts.0.content",
            ]) || a.keys().any(|k| {
                k.starts_with("llm.input_messages.") || k.starts_with("llm.output_messages.")
            }) =>
            {
                Kind::Model
            }
            _ if has(&[
                "tool.arguments",
                "llm.tool.arguments",
                "tool.result",
                "tool.output",
            ]) =>
            {
                Kind::Tool
            }
            _ if has(&["gen_ai.agent.name", "gen_ai.agent.id", "agent.name"]) => Kind::Agent,
            _ if op.is_some() => Kind::Other,
            _ if has(&[
                "llm.provider",
                "gen_ai.system",
                "gen_ai.provider.name",
                "openinference.provider",
                "llm.token_count.total",
                "llm.token_count.prompt",
                "gen_ai.usage.input_tokens",
                "gen_ai.usage.total_tokens",
                "gen_ai.usage.output_tokens",
                "llm.token_count.completion",
                "usage.completion_tokens",
                "usage.prompt_tokens",
                "usage.total_tokens",
            ]) =>
            {
                Kind::Model
            }

            _ => return None,
        },
    )
}

pub(crate) const DETAIL_EVENT: &str = "gen_ai.client.inference.operation.details";
pub(crate) fn add_details(a: &mut AttributeMap, details: AttributeMap) {
    for (k, v) in details {
        a.entry(k).or_insert(v);
    }
    if classify(a).is_none() {
        a.insert("gen_ai.operation.name".into(), "inference".into());
    }
}

fn decoded(value: &Value) -> std::borrow::Cow<'_, Value> {
    if let Some(s) = value.as_str()
        && s.trim_start().starts_with(['[', '{'])
        && let Ok(json) = serde_json::from_str(s)
    {
        return std::borrow::Cow::Owned(json);
    }
    std::borrow::Cow::Borrowed(value)
}

fn message_ids(v: &Value, ids: &mut BTreeSet<String>, call: bool) {
    match v {
        Value::Array(items) => {
            for item in items {
                message_ids(item, ids, call)
            }
        }
        Value::Object(obj) => {
            let is_call = call
                || matches!(
                    v["type"].as_str(),
                    Some("tool_call" | "tool_call_response" | "tool_result")
                );
            for key in ["tool_call_id", "tool_call.id", "call_id", "id"] {
                if (key != "id" || is_call)
                    && let Some(id) = v[key].as_str()
                {
                    ids.insert(id.into());
                }
            }
            for key in ["parts", "content", "tool_calls"] {
                if let Some(child) = obj.get(key) {
                    message_ids(child, ids, key == "tool_calls");
                }
            }
        }
        _ => {}
    }
}

pub(crate) fn relationships(a: &AttributeMap) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for (kind, aliases) in [
        ("session", super::SESSION_KEYS),
        ("conversation", super::CONVERSATION_KEYS),
        ("run", &["gen_ai.run.id", "agent.run.id", "run.id"][..]),
    ] {
        if let Some(id) = first_string(a, aliases)
            && usable(&id)
        {
            keys.insert(format!("{kind}:{id}"));
        }
    }
    let mut ids = BTreeSet::new();
    if let Some(id) = first_string(
        a,
        &[
            "gen_ai.tool.call.id",
            "tool.call.id",
            "tool_call.id",
            "tool_call_id",
            "llm.tool.call.id",
        ],
    ) {
        ids.insert(id);
    }
    for (k, v) in a {
        if matches!(
            k.as_str(),
            "gen_ai.input.messages"
                | "gen_ai.output.messages"
                | "llm.input_messages"
                | "llm.output_messages"
        ) {
            message_ids(&decoded(v), &mut ids, false);
        }
        if (k.starts_with("llm.input_messages.") || k.starts_with("llm.output_messages."))
            && (k.ends_with(".tool_call.id") || k.ends_with(".tool_call_id"))
            && let Some(id) = v.as_str()
        {
            ids.insert(id.into());
        }
    }
    keys.extend(
        ids.into_iter()
            .filter(|id| usable(id))
            .map(|id| format!("tool:{id}")),
    );
    keys
}
fn usable(id: &str) -> bool {
    !matches!(
        id.trim().to_ascii_lowercase().as_str(),
        "" | "unknown" | "null" | "[redacted]" | "redacted" | "***"
    )
}

#[derive(Debug, PartialEq)]
pub(crate) struct Run {
    pub steps: Vec<Step>,
    pub trace_count: usize,
    pub elapsed_ms: f64,
    pub partial: bool,
    pub calls: usize,
    pub tokens: String,
    pub cost: String,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Step {
    pub kind: Kind,
    pub trace: String,
    pub span: String,
    pub service: String,
    pub name: String,
    pub label: String,
    pub status: String,
    pub failed: bool,
    pub retry: Option<&'static str>,
    pub fallback: Option<&'static str>,
    pub offset_ms: f64,
    pub duration_ms: f64,
    pub fields: Vec<(&'static str, String)>,
    pub input: Vec<(String, String)>,
    pub output: Vec<(String, String)>,
    pub prompt: Option<String>,
    pub version: Option<String>,
    pub truncated: bool,
}

fn display(n: Option<impl ToString>) -> String {
    n.map_or_else(|| "unavailable".into(), |v| v.to_string())
}

pub(crate) fn project(mut spans: Vec<SpanDetail>) -> Run {
    spans.sort_by(|a, b| {
        a.start_time_unix_nano
            .cmp(&b.start_time_unix_nano)
            .then_with(|| b.end_time_unix_nano.cmp(&a.end_time_unix_nano))
            .then_with(|| (&a.trace_id, &a.span_id).cmp(&(&b.trace_id, &b.span_id)))
    });
    let start = spans.first().map_or(0, |s| s.start_time_unix_nano);
    let end = spans
        .iter()
        .map(|s| s.end_time_unix_nano)
        .max()
        .unwrap_or(start);
    let ids: BTreeSet<_> = spans.iter().map(|s| (&s.trace_id, &s.span_id)).collect();
    let partial = spans.iter().any(|s| {
        s.start_time_unix_nano <= 0
            || s.end_time_unix_nano < s.start_time_unix_nano
            || (!s.parent_span_id.is_empty() && !ids.contains(&(&s.trace_id, &s.parent_span_id)))
    });
    let trace_count = spans
        .iter()
        .map(|s| &s.trace_id)
        .collect::<BTreeSet<_>>()
        .len();
    let mut steps: Vec<Step> = Vec::new();
    let mut usage = usage::Usage::default();
    let mut last = HashMap::new();
    for mut s in spans {
        let mut details = false;
        for e in &s.events {
            if e.name == DETAIL_EVENT {
                add_details(&mut s.attributes, e.attributes.clone());
                details = true;
            }
        }
        let a = &s.attributes;
        let Some(kind) = classify(a).or_else(|| s.llm.as_ref().map(|_| Kind::Model)) else {
            continue;
        };
        let text = |keys: &[&str]| first_string(a, keys);
        let failed = crate::findings::failed(&s)
            || a.contains_key("error.type")
            || s.events
                .iter()
                .any(|e| e.name == "exception" || e.name == "gen_ai.client.operation.exception");
        let mut fields = vec![];
        let mut label = None;
        if kind == Kind::Model {
            label = usage.record(&s, &mut fields);
        } else if kind == Kind::Tool {
            label = text(&["gen_ai.tool.name", "tool.name", "llm.tool.name"]);
        } else if kind == Kind::Agent {
            label = text(&["gen_ai.agent.name", "agent.name"]);
        }
        let label = label.unwrap_or_else(|| s.span_name.clone());
        let (input, output) = context::capture(kind, a);
        let mut retry = crate::findings::retry_count(&s)
            .filter(|n| *n > 0)
            .map(|_| "retry");
        if first_u64(a, &["gen_ai.retry.count", "llm.retry_count"]).is_some_and(|n| n > 0)
            || s.events
                .iter()
                .any(|e| matches!(e.name.as_str(), "retry" | "gen_ai.retry"))
        {
            retry = Some("retry");
        }
        let mut fallback = [
            "gen_ai.fallback",
            "llm.fallback",
            "fallback",
            "fallback.model",
            "gen_ai.fallback.model",
            "fallback.from",
        ]
        .iter()
        .any(|k| {
            a.get(*k).is_some_and(|v| {
                v.as_bool() == Some(true)
                    || v.as_str().is_some_and(|t| !matches!(t, "" | "false" | "0"))
            })
        })
        .then_some("fallback");
        if s.events
            .iter()
            .any(|e| matches!(e.name.as_str(), "fallback" | "gen_ai.fallback"))
        {
            fallback = Some("fallback");
        }
        if matches!(kind, Kind::Model | Kind::Tool) {
            let key = (
                kind,
                s.trace_id.clone(),
                s.parent_span_id.clone(),
                s.service_name.clone(),
            );
            if let Some(index) = last.insert(key, steps.len()) {
                let prev = &steps[index];
                // A later, unrelated tool under the same agent is not a fallback.
                // Require the same arguments or two adjacent attempts on the same operation.
                let same_input = !input.is_empty() && input == prev.input;
                let adjacent = index + 1 == steps.len()
                    && (kind == Kind::Model || s.span_name == prev.name || prev.label == label);
                if prev.failed
                    && (same_input || adjacent)
                    && prev.offset_ms + prev.duration_ms
                        <= s.start_time_unix_nano.saturating_sub(start) as f64 / 1e6 + 0.001
                {
                    if prev.label == label {
                        retry.get_or_insert("retry (inferred)");
                    } else {
                        fallback.get_or_insert("fallback (inferred)");
                    }
                }
            }
        }
        if details {
            fields.push(("Source", "span + inference detail event".into()));
        }
        if let Some(error) = text(&["error.type"]).or_else(|| {
            s.events
                .iter()
                .find_map(|e| first_string(&e.attributes, &["exception.type", "error.type"]))
        }) {
            fields.push(("Error", error));
        }
        for key in relationships(a) {
            fields.push(("Relation", key));
        }

        let truncated = a.iter().any(|(k, v)| {
            k.ends_with("truncated") && (v.as_bool() == Some(true) || v.as_str() == Some("true"))
        });
        steps.push(Step {
            kind,
            failed,
            retry,
            fallback,
            label,
            fields,
            input,
            output,
            truncated,
            prompt: text(&[
                "gen_ai.prompt.name",
                "llm.prompt_template.name",
                "prompt.name",
                "llm.prompt.name",
            ]),
            version: text(&[
                "gen_ai.prompt.version",
                "llm.prompt_template.version",
                "prompt.version",
                "llm.prompt.version",
            ]),
            trace: s.trace_id,
            span: s.span_id,
            service: s.service_name,
            name: s.span_name,
            status: s.status_code,
            offset_ms: s.start_time_unix_nano.saturating_sub(start) as f64 / 1e6,
            duration_ms: s.duration_ms,
        });
    }
    Run {
        steps,
        trace_count,
        partial,
        calls: usage.calls,
        elapsed_ms: end.saturating_sub(start) as f64 / 1e6,
        tokens: usage.tokens(),
        cost: usage.cost(),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Change {
    pub before: Option<usize>,
    pub after: Option<usize>,
    pub reason: &'static str,
}

// Pair repeated prompts by occurrence within service and prompt identity.
// Span IDs and model choices may differ between runs.
pub(crate) fn compare(a: &Run, b: &Run) -> Vec<Change> {
    fn prompts(run: &Run) -> impl Iterator<Item = (usize, &Step)> {
        run.steps
            .iter()
            .enumerate()
            .filter(|(_, s)| matches!(s.kind, Kind::Model | Kind::Prompt))
    }
    fn key(s: &Step) -> (&str, Kind, &str) {
        (&s.service, s.kind, s.prompt.as_deref().unwrap_or(&s.name))
    }
    let mut unmatched = HashMap::<_, std::collections::VecDeque<_>>::new();
    for (i, s) in prompts(a) {
        unmatched.entry(key(s)).or_default().push_back(i);
    }
    let mut changes = Vec::new();
    for (j, right) in prompts(b) {
        let before = unmatched.get_mut(&key(right)).and_then(|q| q.pop_front());
        let reason = if let Some(i) = before {
            let left = &a.steps[i];
            match (left.version != right.version, left.input != right.input) {
                (false, false) => continue,
                (true, _) if left.version.is_none() || right.version.is_none() => {
                    "version availability"
                }
                (true, true) => "version + context",
                (true, false) => "version",
                (_, true)
                    if left.truncated
                        || right.truncated
                        || left.input.is_empty()
                        || right.input.is_empty() =>
                {
                    "partial context"
                }
                (_, true) => "context",
            }
        } else {
            "added"
        };
        changes.push(Change {
            before,
            after: Some(j),
            reason,
        });
    }
    let mut removed = unmatched.into_values().flatten().collect::<Vec<_>>();
    removed.sort_unstable();
    changes.extend(removed.into_iter().map(|i| Change {
        before: Some(i),
        after: None,
        reason: "removed",
    }));
    changes
}

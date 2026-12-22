//! Preserve message order and roles without treating requested tool calls as executions.
use super::{AttributeMap, Kind, decoded, first_string};
use crate::domain::value_preview;
use serde_json::Value;
use std::collections::BTreeMap;

fn body(v: &Value) -> Option<String> {
    let s = value_preview(v)?;
    Some(if matches!(s.as_str(), "[REDACTED]" | "REDACTED" | "***") {
        "unavailable (redacted)".into()
    } else {
        s
    })
}

type Messages = Vec<(String, String)>;

fn messages(a: &AttributeMap, output: bool) -> Messages {
    let mut result = Vec::new();
    let (direction, role) = if output {
        ("output", "assistant")
    } else {
        ("input", "user")
    };
    if !output && let Some(v) = a.get("gen_ai.system_instructions").and_then(body) {
        result.push(("system".into(), v));
    }
    let start = result.len();
    for key in [
        format!("gen_ai.{direction}.messages"),
        format!("llm.{direction}_messages"),
    ] {
        if let Some(value) = a.get(&key) {
            let parsed = decoded(value);
            let items = parsed
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_else(|| std::slice::from_ref(parsed.as_ref()));
            for item in items {
                let role = item["role"]
                    .as_str()
                    .or(item["message.role"].as_str())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("{role} (inferred)"));
                let mut parts = Vec::new();
                for key in [
                    "content",
                    "message.content",
                    "parts",
                    "tool_calls",
                    "tool_call_id",
                    "text",
                ] {
                    if let Some(v) = item.get(key).and_then(body) {
                        parts.push(if matches!(key, "tool_calls" | "tool_call_id") {
                            format!("{key}  {v}")
                        } else {
                            v
                        });
                    }
                }
                if parts.is_empty()
                    && !item.is_object()
                    && let Some(v) = body(item)
                {
                    parts.push(v);
                }
                result.push((
                    role,
                    if parts.is_empty() {
                        "unavailable".into()
                    } else {
                        parts.join("\n")
                    },
                ));
            }
            if result.len() > start {
                return result;
            }
        }
    }
    // Sort numeric indices, including sparse indices above nine.
    for prefix in [
        format!("llm.{direction}_messages."),
        if output {
            "llm.completions.".into()
        } else {
            "llm.prompts.".into()
        },
        if output {
            "gen_ai.completion.".into()
        } else {
            "gen_ai.prompt.".into()
        },
    ] {
        let mut rows = BTreeMap::<usize, (Option<String>, Vec<String>)>::new();
        for (key, value) in a {
            let Some((index, field)) = key.strip_prefix(&prefix).and_then(|k| k.split_once('.'))
            else {
                continue;
            };
            let (Ok(index), Some(text)) = (index.parse(), body(value)) else {
                continue;
            };
            let entry = rows.entry(index).or_default();
            match field.strip_prefix("message.").unwrap_or(field) {
                "role" => entry.0 = Some(text),
                "content" => entry.1.push(text),
                field => entry.1.push(format!("{field}  {text}")),
            }
        }
        for (_, (r, parts)) in rows {
            result.push((
                r.unwrap_or_else(|| format!("{role} (inferred)")),
                if parts.is_empty() {
                    "unavailable".into()
                } else {
                    parts.join("\n")
                },
            ));
        }
        if result.len() > start {
            break;
        }
    }
    if result.len() == start {
        let keys = if output {
            ["output.value", "llm.response", "gen_ai.completion"]
        } else {
            ["input.value", "llm.prompt", "gen_ai.prompt"]
        };
        if let Some(value) = keys.iter().find_map(|k| a.get(*k).and_then(body)) {
            result.push((format!("{role} (inferred)"), value));
        }
    }
    result
}

pub(super) fn capture(kind: Kind, a: &AttributeMap) -> (Messages, Messages) {
    if kind == Kind::Model || kind == Kind::Prompt {
        let mut input = messages(a, false);
        if let Some(template) = first_string(
            a,
            &[
                "llm.prompt_template.template",
                "gen_ai.prompt.template",
                "prompt.template",
            ],
        ) {
            input.insert(0, ("template".into(), template));
        }
        return (input, messages(a, true));
    }
    let mut input = Vec::new();
    let mut output = Vec::new();
    let (label, inputs, outputs): (_, &[_], &[_]) = match kind {
        Kind::Tool => (
            "arguments",
            &[
                "gen_ai.tool.call.arguments",
                "tool.arguments",
                "tool.input",
                "llm.tool.arguments",
                "input.value",
            ],
            &[
                "gen_ai.tool.call.result",
                "tool.result",
                "tool.output",
                "output.value",
            ],
        ),
        Kind::Retrieval => (
            "query",
            &[
                "gen_ai.retrieval.query.text",
                "retrieval.query",
                "input.value",
            ],
            &[
                "gen_ai.retrieval.documents",
                "retrieval.documents",
                "output.value",
            ],
        ),
        _ => ("input", &["input.value"], &["output.value"]),
    };
    if let Some(v) = inputs.iter().find_map(|k| a.get(*k).and_then(body)) {
        input.push((label.into(), v));
    }
    if let Some(v) = outputs.iter().find_map(|k| a.get(*k).and_then(body)) {
        output.push((
            match kind {
                Kind::Tool => "tool result",
                Kind::Retrieval => "documents",
                _ => "output",
            }
            .into(),
            v,
        ));
    }
    if kind == Kind::Retrieval {
        for (key, v) in a {
            if key.starts_with("retrieval.documents.")
                && let Some(text) = body(v)
            {
                output.push((key.clone(), text));
            }
        }
    }
    (input, output)
}

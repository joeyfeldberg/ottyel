//! Group by actual attributes, never by preview text or an advertised tool definition.
use crate::domain::{SpanDetail, truncate};
use serde_json::Value;

#[derive(PartialOrd, Ord, PartialEq, Eq)]
pub(super) enum Kind {
    Database,
    Retry,
    Failed,
    Tool,
    Context,
    Duplicate,
    Serial,
}

#[derive(PartialOrd, Ord, PartialEq, Eq)]
pub(super) struct Group<'a> {
    pub kind: Kind,
    pub scope: &'a str,
    service: &'a str,
    // Keep the full identity separate from the shortened display label.
    identity: &'a str,
    pub input: String,
}

fn value<'a>(s: &'a SpanDetail, keys: &[&str]) -> Option<&'a Value> {
    keys.iter()
        .filter_map(|k| s.attributes.get(*k))
        .find(|v| !v.is_null() && v.as_str().is_none_or(|v| !v.trim().is_empty()))
}
fn text<'a>(s: &'a SpanDetail, keys: &[&str]) -> Option<&'a str> {
    value(s, keys)?.as_str()
}
fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}
pub(super) fn tokens(s: &SpanDetail) -> Option<u64> {
    value(
        s,
        &[
            "gen_ai.usage.input_tokens",
            "llm.token_count.prompt",
            "usage.prompt_tokens",
        ],
    )
    .and_then(number)
    .or_else(|| s.llm.as_ref()?.input_tokens)
}
pub(crate) fn retry_count(s: &SpanDetail) -> Option<usize> {
    let n = value(
        s,
        &[
            "http.request.resend_count",
            "retry.count",
            "retry_count",
            "rpc.grpc.retry_count",
        ],
    )
    .and_then(number)
    .or_else(|| number(value(s, &["retry.attempt", "attempt.number"])?)?.checked_sub(1))?;
    n.try_into().ok()
}
pub(super) fn ok(s: &SpanDetail) -> bool {
    matches!(s.status_code.as_str(), "OK" | "STATUS_CODE_OK")
}
pub(crate) fn failed(s: &SpanDetail) -> bool {
    matches!(s.status_code.as_str(), "ERROR" | "STATUS_CODE_ERROR")
}
pub(super) fn is_agent(s: &SpanDetail) -> bool {
    text(
        s,
        &[
            "openinference.span.kind",
            "gen_ai.operation.name",
            "llm.span.kind",
        ],
    )
    .is_some_and(|v| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "agent" | "invoke_agent" | "create_agent"
        )
    })
}
fn tool(s: &SpanDetail) -> Option<&str> {
    text(s, &["tool.name", "gen_ai.tool.name", "llm.tool.name"])
}
fn canonical(v: &Value) -> String {
    // OTLP producers send both structured values and JSON-encoded strings.
    if let Some(s) = v.as_str()
        && s.trim_start().starts_with(['{', '['])
        && let Ok(parsed) = serde_json::from_str::<Value>(s)
    {
        return parsed.to_string();
    }
    v.to_string()
}
pub(super) fn input(s: &SpanDetail) -> Option<String> {
    let v = value(
        s,
        &[
            "input.value",
            "request.body",
            "http.request.body",
            "rpc.request",
            "job.input",
            "input.hash",
        ],
    )
    .or_else(|| {
        let method = text(s, &["http.request.method", "http.method"])?;
        if !matches!(method, "GET" | "HEAD") {
            return None;
        }
        value(s, &["url.full", "http.url"])
    })?;
    if matches!(v.as_str(), Some("REDACTED" | "[REDACTED]" | "***")) {
        return None;
    }
    Some(canonical(v))
}

fn db(s: &SpanDetail) -> Option<&str> {
    text(s, &["db.query.text", "db.statement", "db.query.summary"])
}

// Only allow short operation labels. In particular never echo SQL, query
// strings, embedded argument lists or model prompts into the findings feed.
pub(super) fn operation(s: &SpanDetail) -> String {
    if let Some(query) = db(s) {
        let verb = query
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        let verb = match verb.as_str() {
            "SELECT" | "INSERT" | "UPDATE" | "DELETE" | "WITH" | "CALL" => &verb,
            _ => "DB query",
        };
        let shape = sql_shape(query).unwrap_or_default();
        let table = text(s, &["db.collection.name", "db.sql.table"])
            .or_else(|| {
                let mut words = shape.split_whitespace();
                words.find(|word| {
                    word.eq_ignore_ascii_case("from") || word.eq_ignore_ascii_case("into")
                })?;
                words.next()
            })
            .filter(|v| v.chars().all(|c| c.is_alphanumeric() || "._-".contains(c)));
        return table.map_or_else(
            || verb.to_string(),
            |t| format!("{verb} {}", truncate(t, 40)),
        );
    }
    if tokens(s).is_some() && tool(s).is_none() {
        return truncate(
            text(
                s,
                &[
                    "gen_ai.operation.name",
                    "llm.operation",
                    "gen_ai.request.model",
                    "llm.model_name",
                ],
            )
            .unwrap_or("Model call"),
            48,
        );
    }
    if let Some(route) = text(s, &["http.route"]) {
        let method = text(s, &["http.request.method", "http.method"]).unwrap_or_default();
        return truncate(
            format!("{method} {}", route.split('?').next().unwrap_or_default()).trim(),
            64,
        );
    }
    let raw = tool(s)
        .or_else(|| text(s, &["rpc.method", "gen_ai.operation.name"]))
        .unwrap_or(&s.span_name);
    let label = raw
        .split(['?', '(', '{', '[', '=', '\n', '\r', '\t', '"', '\''])
        .next()
        .unwrap_or_default()
        .trim();
    if label.is_empty() {
        return "operation".into();
    }
    truncate(label, 64)
}

pub(super) fn keys<'a>(
    parent: &'a SpanDetail,
    s: &'a SpanDetail,
    agent: &'a str,
) -> Vec<Group<'a>> {
    use Kind::*;
    let mut groups = Vec::new();
    let scope = parent.span_id.as_str();
    let mut add = |kind, scope, input| {
        let identity = match kind {
            Database => text(s, &["db.namespace", "db.name"]).unwrap_or_default(),
            Tool => tool(s).unwrap_or_default(),
            Context => text(s, &["gen_ai.operation.name", "llm.operation"]).unwrap_or_default(),
            _ => &s.span_name,
        };
        groups.push(Group {
            identity,
            kind,
            scope,
            service: &s.service_name,

            input,
        })
    };
    if failed(s) && ok(parent) {
        add(Failed, scope, String::new());
    }
    if value(
        s,
        &[
            "polling",
            "is_polling",
            "poll.enabled",
            "ottyel.ignore_repetition",
        ],
    )
    .is_some_and(|v| v.as_bool() == Some(true) || v.as_str() == Some("true"))
    {
        return groups;
    }
    if let Some(query) = db(s)
        && let Some(shape) = sql_shape(query)
    {
        add(Database, &s.trace_id, shape);
    }
    let explicit = retry_count(s).unwrap_or(0) > 0;
    let args = input(s);
    if explicit || args.is_some() {
        add(Retry, scope, args.clone().unwrap_or_default());
    }
    if tool(s).is_some() {
        if !explicit
            && let Some(v) = value(
                s,
                &[
                    "tool.arguments",
                    "gen_ai.tool.call.arguments",
                    "gen_ai.tool.arguments",
                    "llm.tool.arguments",
                    "tool.input",
                    "input.value",
                ],
            )
            && !matches!(v.as_str(), Some("REDACTED" | "[REDACTED]" | "***"))
        {
            add(Tool, agent, canonical(v));
        }
    } else if tokens(s).is_some() {
        let model = text(
            s,
            &[
                "gen_ai.request.model",
                "llm.model_name",
                "gen_ai.response.model",
            ],
        )
        .or_else(|| s.llm.as_ref()?.model.as_deref())
        .unwrap_or_default();
        let session = text(
            s,
            &[
                "gen_ai.conversation.id",
                "conversation.id",
                "session.id",
                "thread.id",
            ],
        )
        .unwrap_or_default();
        add(Context, agent, format!("{model:?}:{session}"));
    } else if db(s).is_none()
        && !explicit
        && let Some(args) = args
    {
        if ok(s) {
            add(Duplicate, scope, args);
        }
        if !failed(s)
            && (s.span_kind.ends_with("CLIENT")
                || s.attributes.contains_key("rpc.method")
                || s.attributes.contains_key("http.request.method"))
        {
            add(Serial, scope, String::new());
        }
    }
    groups
}

// Keep identifiers and operators, replace numeric and quoted literals. Reject
// unterminated literals/comments rather than grouping ambiguous statements.
fn sql_shape(query: &str) -> Option<String> {
    let mut chars = query.chars().peekable();
    let mut shape = String::new();
    while let Some(c) = chars.next() {
        match c {
            '-' if chars.next_if_eq(&'-').is_some() => {
                chars.by_ref().take_while(|c| *c != '\n').for_each(drop);
            }
            '/' if chars.next_if_eq(&'*').is_some() => loop {
                if chars.next()? == '*' && chars.next_if_eq(&'/').is_some() {
                    break;
                }
            },
            '\'' => {
                loop {
                    match chars.next()? {
                        '\\' => {
                            chars.next()?;
                        }
                        '\'' if chars.next_if_eq(&'\'').is_none() => break,
                        _ => {}
                    }
                }
                shape.push('?');
            }
            '"' | '\u{60}' => {
                shape.push(c);
                loop {
                    let next = chars.next()?;
                    shape.push(next);
                    if next == c {
                        break;
                    }
                }
            }
            '0'..='9' => {
                while chars.next_if(|v| v.is_ascii_digit() || *v == '.').is_some() {}
                shape.push('?');
            }
            c if c.is_alphabetic() || c == '_' => {
                shape.push(c.to_ascii_lowercase());
                while let Some(v) = chars.next_if(|v| v.is_alphanumeric() || *v == '_') {
                    shape.push(v.to_ascii_lowercase());
                }
            }
            c if c.is_whitespace() || c == ';' => continue,
            _ => shape.push(c),
        }
        shape.push(' ');
    }
    (!shape.is_empty()).then_some(shape)
}

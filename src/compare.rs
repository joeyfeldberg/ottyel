//! Pair siblings only inside an already paired parent. Trace and span IDs are
//! local edges, never evidence that two calls in different requests match.
use std::collections::{BTreeMap, HashMap, VecDeque};

use crate::domain::{AttributeMap, SpanDetail};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Request {
    Previous(String),
    Follow(String),
    Pair { baseline: String, selected: String },
}

pub(crate) enum Position<'a> {
    Previous,
    Latest,
    Older(&'a SpanDetail),
    Newer(&'a SpanDetail),
}

#[derive(Debug, PartialEq)]
pub(crate) struct Report {
    pub older: Option<String>,
    pub newer: Option<String>,
    pub a: Summary,
    pub b: Option<Summary>,
    pub rows: Vec<Row>,
    pub unchanged: usize,
    pub groups: Vec<Group>,
}

/// Rows for a single operation under a single pair of parents stay together.
#[derive(Debug, PartialEq)]
pub(crate) struct Group {
    pub rows: std::ops::Range<usize>,
    pub before: usize,
    pub after: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Summary {
    pub id: String,
    pub service: String,
    pub operation: String,
    pub start: i64,
    pub elapsed: Option<f64>,
    pub errors: usize,
    pub calls: usize,
    pub llm_calls: usize,
    pub tokens: Measurement<u64>,
    pub cost: Measurement<f64>,
    pub incomplete: Option<&'static str>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Measurement<T> {
    pub total: T,
    pub reported: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Change {
    Added,
    Removed,
    Changed,
    Same,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Row {
    pub operation: String,
    pub service: String,
    pub parent: Option<String>,
    pub depth: usize,
    pub occurrence: usize,
    pub ambiguous: bool,
    pub change: Change,
    pub before: Option<f64>,
    pub after: Option<f64>,
    pub fields: Vec<Field>,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Field {
    pub name: String,
    pub a: Option<String>,
    pub b: Option<String>,
}

type Fields = BTreeMap<String, String>;

fn volatile(key: &str) -> bool {
    let key = key.to_ascii_lowercase().replace(['-', '_'], ".");
    matches!(
        key.as_str(),
        "id" | "traceid"
            | "spanid"
            | "requestid"
            | "parentid"
            | "traceparent"
            | "timestamp"
            | "start.time"
            | "end.time"
            | "time.unix.nano"
    ) || key.ends_with(".id")
        || key.ends_with(".timestamp")
        || key.ends_with(".time.unix.nano")
}

fn add_attributes(fields: &mut Fields, prefix: &str, attrs: &AttributeMap) {
    for (key, value) in attrs {
        if !volatile(key) {
            fields.insert(format!("{prefix}{key}"), value.to_string());
        }
    }
}

fn fields(span: &SpanDetail) -> Fields {
    let mut result = Fields::new();
    result.insert("Status".into(), span.status_code.clone());
    result.insert("Kind".into(), span.span_kind.clone());
    add_attributes(&mut result, "attr · ", &span.attributes);
    add_attributes(&mut result, "resource · ", &span.resource_attributes);
    for (i, event) in span.events.iter().enumerate() {
        result.insert(format!("event {i}"), event.name.clone());
        add_attributes(&mut result, &format!("event {i} · "), &event.attributes);
    }
    if let Some(llm) = &span.llm {
        for (label, value) in [
            ("Prompt", &llm.prompt_preview),
            ("Output", &llm.output_preview),
            ("Tool arguments", &llm.tool_args),
        ] {
            if let Some(value) = value {
                result.insert(label.into(), value.clone());
            }
        }
        if let Some(tokens) = llm.total_tokens {
            result.insert("Tokens".into(), tokens.to_string());
        }
        if let Some(cost) = llm.cost {
            result.insert("Reported cost".into(), cost.to_string());
        }
        // Keep structured message arrays and any extra values, but don't show a
        // scalar twice when the LLM projection already displays it verbatim.
        for (key, value) in &span.attributes {
            let label = match key.as_str() {
                "input.value"
                | "llm.prompt"
                | "llm.prompts.0.content"
                | "gen_ai.prompt.0.content" => "Prompt",
                "output.value"
                | "llm.response"
                | "llm.completions.0.content"
                | "gen_ai.completion.0.content" => "Output",
                "tool.arguments" | "llm.tool.arguments" => "Tool arguments",
                "llm.token_count.total" | "gen_ai.usage.total_tokens" | "usage.total_tokens" => {
                    "Tokens"
                }
                "llm.cost.total" | "gen_ai.usage.cost" | "usage.cost" | "cost.total" => {
                    "Reported cost"
                }
                _ => continue,
            };
            let raw = format!("attr · {key}");
            if let Some(displayed) = result.get(label)
                && (value.as_str() == Some(displayed) || result.get(&raw) == Some(displayed))
            {
                result.remove(&raw);
            }
        }
    }
    result
}

struct Tree<'a> {
    spans: &'a [SpanDetail],
    children: HashMap<Option<usize>, Vec<usize>>,
    fields: Vec<Fields>,
    summary: Summary,
}

impl<'a> Tree<'a> {
    fn new(spans: &'a [SpanDetail]) -> Self {
        let (summary, children) = summarize(spans);
        Self {
            spans,
            children,
            fields: spans.iter().map(fields).collect(),
            summary,
        }
    }
}

pub(crate) type Children = HashMap<Option<usize>, Vec<usize>>;

/// Shared request identity, completeness checks and elapsed time. Findings
/// do not need the comparison's potentially sensitive per-call field diff.
pub(crate) fn summarize(spans: &[SpanDetail]) -> (Summary, Children) {
    let ids: HashMap<_, _> = spans
        .iter()
        .enumerate()
        .map(|(i, s)| (s.span_id.as_str(), i))
        .collect();
    let mut children = HashMap::<_, Vec<_>>::new();
    let mut roots = spans.iter().filter(|s| s.parent_span_id.is_empty());
    let root = roots.next();
    let mut incomplete = match root {
        None => Some("missing root"),
        Some(_) if roots.next().is_some() => Some("multiple roots"),
        _ => None,
    };
    let mut tokens = Measurement::<u64>::default();
    let mut cost = Measurement::<f64>::default();
    let mut llm_calls = 0;
    let mut errors = 0;
    let mut timing = true;
    let mut start = i64::MAX;
    let mut end = i64::MIN;
    for (i, s) in spans.iter().enumerate() {
        let parent = ids.get(s.parent_span_id.as_str()).copied();
        if !s.parent_span_id.is_empty() && parent.is_none() {
            incomplete.get_or_insert("missing parent");
        }
        children.entry(parent).or_default().push(i);
        timing &= s.start_time_unix_nano > 0 && s.end_time_unix_nano >= s.start_time_unix_nano;
        start = start.min(s.start_time_unix_nano);
        end = end.max(s.end_time_unix_nano);
        errors += usize::from(matches!(
            s.status_code.as_str(),
            "STATUS_CODE_ERROR" | "ERROR"
        ));
        if let Some(llm) = &s.llm {
            llm_calls += 1;
            if let Some(n) = llm
                .total_tokens
                .or_else(|| llm.input_tokens?.checked_add(llm.output_tokens?))
            {
                tokens.total = tokens.total.saturating_add(n);
                tokens.reported += 1;
            }
            if let Some(n) = llm.cost {
                cost.total += n;
                cost.reported += 1;
            }
        }
    }
    if !timing {
        incomplete.get_or_insert("missing timing");
    }
    let label = root.unwrap_or(&spans[0]);
    let summary = Summary {
        id: label.trace_id.clone(),
        service: label.service_name.clone(),
        operation: label.span_name.clone(),
        start,
        elapsed: timing.then(|| (end - start) as f64 / 1e6),
        errors,
        calls: spans.len(),
        llm_calls,
        tokens,
        cost,
        incomplete,
    };
    (summary, children)
}

impl Tree<'_> {
    fn siblings(&self, parent: Option<usize>) -> BTreeMap<(&str, &str), Vec<usize>> {
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for &i in self.children.get(&parent).into_iter().flatten() {
            let span = &self.spans[i];
            groups
                .entry((span.service_name.as_str(), span.span_name.as_str()))
                .or_default()
                .push(i);
        }
        groups
    }
}

// Prefer identical stable attributes before falling back to occurrence order.
// Queues keep thousands of indistinguishable SQL calls from becoming quadratic.
fn align(
    a: &Tree,
    b: &Tree,
    left: &[usize],
    right: &[usize],
) -> Vec<(Option<usize>, Option<usize>)> {
    let mut matches = BTreeMap::<_, VecDeque<_>>::new();
    for (position, &i) in right.iter().enumerate() {
        matches.entry(&b.fields[i]).or_default().push_back(position);
    }
    let mut used = vec![false; right.len()];
    let mut pairs = Vec::new();
    for &i in left {
        let exact = matches.get_mut(&a.fields[i]).and_then(VecDeque::pop_front);
        pairs.push((
            Some(i),
            exact.map(|p| {
                used[p] = true;
                right[p]
            }),
        ));
    }
    let mut rest = right
        .iter()
        .copied()
        .zip(used)
        .filter_map(|(i, used)| (!used).then_some(i));
    for (_, j) in &mut pairs {
        if j.is_none() {
            *j = rest.next();
        }
    }
    pairs.extend(rest.map(|j| (None, Some(j))));
    pairs
}

fn differences(a: &Fields, b: &Fields) -> Vec<Field> {
    a.keys()
        .chain(b.keys().filter(|k| !a.contains_key(*k)))
        .filter(|k| a.get(*k) != b.get(*k))
        .map(|k| Field {
            name: k.clone(),
            a: a.get(k).cloned(),
            b: b.get(k).cloned(),
        })
        .collect()
}

pub(crate) fn compare(left: &[SpanDetail], right: &[SpanDetail]) -> Report {
    let a = Tree::new(left);
    let mut report = Report {
        older: None,
        newer: None,
        a: a.summary.clone(),
        b: None,
        rows: vec![],
        unchanged: 0,
        groups: vec![],
    };
    if right.is_empty() {
        return report;
    }
    let mut b = Tree::new(right);
    let mut pending = vec![(None, None, 0, false)];
    let mut seen = [0, 0];
    let empty = Fields::new();
    while let Some((pa, pb, depth, inherited)) = pending.pop() {
        let mut ga = if depth == 0 || pa.is_some() {
            a.siblings(pa)
        } else {
            BTreeMap::new()
        };
        let mut gb = if depth == 0 || pb.is_some() {
            b.siblings(pb)
        } else {
            BTreeMap::new()
        };
        for &key in gb.keys() {
            ga.entry(key).or_default();
        }
        let mut next = Vec::new();
        for ((service, op), aa) in ga {
            let bb = gb.remove(&(service, op)).unwrap_or_default();
            let (na, nb) = (aa.len(), bb.len());
            let first = report.rows.len();
            let ambiguous = inherited || (na > 0 && nb > 0 && na.max(nb) > 1);
            for (n, (i, j)) in align(&a, &b, &aa, &bb).into_iter().enumerate() {
                seen[0] += usize::from(i.is_some());
                seen[1] += usize::from(j.is_some());
                if i.is_some_and(|_| a.children.contains_key(&i))
                    || j.is_some_and(|_| b.children.contains_key(&j))
                {
                    next.push((i, j, depth + 1, ambiguous));
                }
                let before = i.map(|i| a.spans[i].duration_ms);
                let after = j.map(|j| b.spans[j].duration_ms);
                let fields = differences(
                    i.map_or(&empty, |i| &a.fields[i]),
                    j.map_or(&empty, |j| &b.fields[j]),
                );
                let change = match (i, j) {
                    (None, _) => Change::Added,
                    (_, None) => Change::Removed,
                    _ if before != after || !fields.is_empty() => Change::Changed,
                    _ => {
                        report.unchanged += 1;
                        if !ambiguous {
                            continue;
                        }
                        Change::Same
                    }
                };
                report.rows.push(Row {
                    operation: op.into(),
                    service: service.into(),
                    depth,
                    parent: pa
                        .map(|p| a.spans[p].span_name.clone())
                        .or_else(|| pb.map(|p| b.spans[p].span_name.clone())),
                    occurrence: if na.max(nb) > 1 { n + 1 } else { 0 },
                    ambiguous: ambiguous && i.is_some() && j.is_some(),
                    change,
                    before,
                    after,
                    fields,
                });
            }
            if report.rows.len() > first {
                report.groups.push(Group {
                    rows: first..report.rows.len(),
                    before: na,
                    after: nb,
                });
            }
        }
        pending.extend(next.into_iter().rev());
    }
    if seen[0] != left.len() {
        report.a.incomplete = Some("parent cycle");
    }
    if seen[1] != right.len() {
        b.summary.incomplete = Some("parent cycle");
    }
    report
        .groups
        .sort_by_key(|g| std::cmp::Reverse(g.before.abs_diff(g.after)));
    report.b = Some(b.summary);
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::LlmAttributes;
    use serde_json::json;

    fn span(id: &str, parent: &str, name: &str) -> SpanDetail {
        let mut s = crate::testing::dashboard_snapshot()
            .selected_trace
            .remove(0);
        s.span_id = id.into();
        s.parent_span_id = parent.into();
        s.span_name = name.into();
        s.attributes.clear();
        s.llm = None;
        s
    }

    #[test]
    fn reordered_siblings_and_volatile_fields_do_not_create_changes() {
        let mut a = vec![
            span("1", "", "root"),
            span("2", "1", "db"),
            span("3", "1", "rpc"),
            span("4", "1", "db"),
        ];
        a[1].attributes
            .insert("db.statement".into(), json!("select a"));
        a[3].attributes
            .insert("db.statement".into(), json!("select b"));
        let mut b = a.clone();
        for s in &mut b {
            s.trace_id = "other".into();
            s.span_id.push('x');
            if !s.parent_span_id.is_empty() {
                s.parent_span_id.push('x');
            }
            s.start_time_unix_nano += 9;
            s.end_time_unix_nano += 9;
            s.attributes.insert("request_id".into(), json!("random"));
            s.attributes.insert("timestamp".into(), json!(1234));
            s.events[0].timestamp_unix_nano += 9;
        }
        b[1..].reverse();
        let result = compare(&a, &b);
        assert_eq!(result.unchanged, 4);
        assert_eq!(result.rows.len(), 2);
        assert!(
            result
                .rows
                .iter()
                .all(|r| r.ambiguous && r.change == Change::Same)
        );
    }

    #[test]
    fn identical_operations_under_different_parents_or_services_are_not_paired() {
        let a = vec![
            span("1", "", "root"),
            span("2", "1", "auth"),
            span("3", "1", "cart"),
            span("4", "2", "db"),
            span("5", "1", "rpc"),
        ];
        let mut b = a.clone();
        b[3].parent_span_id = "3".into();
        b[4].service_name = "other".into();
        let result = compare(&a, &b);
        assert_eq!(
            result
                .rows
                .iter()
                .filter(|r| r.change == Change::Removed)
                .count(),
            2
        );
        assert_eq!(
            result
                .rows
                .iter()
                .filter(|r| r.change == Change::Added)
                .count(),
            2
        );
        assert_eq!(result.unchanged, 3);
    }

    #[test]
    fn incomplete_trace_and_partial_measurements_are_distinct_from_zero() {
        let mut a = vec![
            span("1", "", "root"),
            span("2", "bad", "chat"),
            span("3", "1", "chat"),
        ];
        a[1].llm = Some(LlmAttributes {
            cost: Some(0.),
            total_tokens: Some(0),
            ..Default::default()
        });
        a[2].llm = Some(LlmAttributes {
            input_tokens: Some(2),
            ..Default::default()
        });
        let mut b = vec![span("4", "missing", "orphan")];
        b[0].end_time_unix_nano = 0;
        let result = compare(&a, &b);
        assert_eq!(result.a.incomplete, Some("missing parent"));
        assert_eq!(result.a.llm_calls, 2);
        assert_eq!(result.a.tokens.reported, 1);
        assert_eq!(result.a.cost.reported, 1);
        let b = result.b.unwrap();
        assert_eq!(b.incomplete, Some("missing root"));
        assert_eq!(b.cost.reported, 0);
        assert_eq!(b.elapsed, None);
    }
}

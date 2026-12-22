//! Local evidence only. Group keys may contain inputs, but never leave this module.
//! Each refresh builds a replacement list in newest-request-first order.
mod group;
pub(crate) use group::{failed, retry_count};
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use crate::{compare, domain::SpanDetail};
use group::{Group, Kind};

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Rules {
    pub repeated_queries: usize,
    pub retries: usize,
    pub duplicate_work: usize,
    pub failed_children: usize,
    pub tool_calls: usize,
    pub context_multiplier: usize,
    pub context_added_tokens: u64,
    pub serial_calls: usize,
    pub serial_percent: usize,
    pub latency_multiplier: usize,
    pub latency_samples: usize,
}

impl Default for Rules {
    fn default() -> Self {
        Self {
            repeated_queries: 5,
            retries: 2,
            duplicate_work: 3,
            failed_children: 1,
            tool_calls: 3,
            context_multiplier: 3,
            context_added_tokens: 8000,
            serial_calls: 5,
            serial_percent: 70,
            latency_multiplier: 3,
            latency_samples: 30,
        }
    }
}

impl Rules {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let rules: Self = serde_json::from_slice(
            &std::fs::read(path).with_context(|| format!("reading {}", path.display()))?,
        )
        .with_context(|| format!("parsing {}", path.display()))?;
        ensure!(
            rules.serial_percent <= 100,
            "serial_percent must be at most 100"
        );
        ensure!(
            rules.latency_samples == 0 || (10..=100).contains(&rules.latency_samples),
            "latency_samples must be 0 or between 10 and 100"
        );
        for (name, n) in [
            ("repeated_queries", rules.repeated_queries),
            ("duplicate_work", rules.duplicate_work),
            ("tool_calls", rules.tool_calls),
            ("context_multiplier", rules.context_multiplier),
            ("serial_calls", rules.serial_calls),
            ("latency_multiplier", rules.latency_multiplier),
        ] {
            ensure!(n != 1, "{name} must be 0 or at least 2");
        }
        Ok(rules)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Finding {
    pub trace_id: String,
    pub started: i64,
    pub tag: &'static str,
    pub service: String,
    pub operation: String,
    pub title: &'static str,
    pub observed: String,
    pub threshold: String,
    pub evidence: String,
    pub hypothesis: &'static str,
    pub spans: Vec<String>,
}

impl Finding {
    pub fn same_group(&self, other: &Self) -> bool {
        self.trace_id == other.trace_id
            && self.title == other.title
            && self
                .spans
                .first()
                .is_some_and(|id| other.spans.contains(id))
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub(crate) struct Findings {
    pub items: std::sync::Arc<[Finding]>,
    pub selected: usize,
    pub inspecting: bool,
}

impl Findings {
    pub fn current(&self) -> Option<&Finding> {
        self.items.get(self.selected)
    }
    pub fn opened(&self) -> Option<&Finding> {
        self.current().filter(|_| self.inspecting)
    }

    pub fn replace(&mut self, items: Vec<Finding>) {
        let anchor = self
            .current()
            .and_then(|old| items.iter().position(|new| old.same_group(new)));
        self.inspecting &= anchor.is_some();
        self.selected = anchor.unwrap_or_default();
        self.items = items.into();
    }
}

struct Request<'a> {
    summary: compare::Summary,
    root: &'a SpanDetail,
    spans: &'a [SpanDetail],
    children: compare::Children,
}

impl<'a> Request<'a> {
    fn complete(spans: &'a [SpanDetail]) -> Option<Self> {
        if spans.is_empty() {
            return None;
        }
        let (summary, children) = compare::summarize(spans);
        if summary.incomplete.is_some() || summary.elapsed? <= 0.0 {
            return None;
        }
        let root = &spans[*children.get(&None)?.first()?];
        Some(Self {
            summary,
            root,
            spans,
            children,
        })
    }
}

/// Input is the recent filtered page in descending time order. Only complete,
/// strictly earlier requests can establish the baseline for another request.
pub(crate) fn detect(traces: &[Vec<SpanDetail>], rules: &Rules) -> Vec<Finding> {
    let mut requests: Vec<_> = traces.iter().filter_map(|s| Request::complete(s)).collect();
    requests.sort_by_key(|r| std::cmp::Reverse(r.summary.start));
    let mut history = HashMap::<(&str, &str), Vec<&Request>>::new();
    let mut by_trace = Vec::new();
    for request in requests.iter().rev() {
        let mut findings = Vec::new();
        let mut groups = BTreeMap::<Group, Vec<&SpanDetail>>::new();
        // Carry the nearest agent identity through model/tool wrapper spans.
        let mut stack = vec![(request.children[&None][0], request.root.span_id.as_str())];
        let mut visited = 0;
        while let Some((index, agent)) = stack.pop() {
            visited += 1;
            let parent = &request.spans[index];
            let agent = if group::is_agent(parent) {
                &parent.span_id
            } else {
                agent
            };
            for &i in request.children.get(&Some(index)).into_iter().flatten() {
                let child = &request.spans[i];
                stack.push((i, agent));
                for key in group::keys(parent, child, agent) {
                    groups.entry(key).or_default().push(child);
                }
            }
        }
        if visited != request.spans.len() {
            continue;
        } // disconnected parent cycle
        for (key, mut calls) in groups {
            calls.sort_by_key(|s| (s.start_time_unix_nano, &s.span_id));
            if let Some(finding) = evaluate(&key, &calls, request, rules) {
                findings.push(finding);
            }
        }
        let previous = history
            .entry((&request.summary.service, &request.summary.operation))
            .or_default();
        if let Some(outlier) = latency(request, previous, rules) {
            findings.push(outlier);
        }
        previous.push(request);
        by_trace.push(findings);
    }
    by_trace.into_iter().rev().flatten().collect()
}

fn latency(r: &Request, previous: &[&Request], rules: &Rules) -> Option<Finding> {
    let multiplier = rules.latency_multiplier;
    if multiplier < 2 || rules.latency_samples == 0 {
        return None;
    }
    let mut samples: Vec<_> = previous
        .iter()
        .rev()
        .filter(|p| p.summary.start < r.summary.start)
        .filter_map(|p| p.summary.elapsed)
        .take(100)
        .collect();
    let n = samples.len();
    if n < rules.latency_samples.max(10) {
        return None;
    }
    samples.sort_by(f64::total_cmp);
    let p95 = samples[(95 * n).div_ceil(100) - 1];
    let elapsed = r.summary.elapsed?;
    if elapsed < p95 * multiplier as f64 {
        return None;
    }
    Some(Finding {
        trace_id: r.summary.id.clone(),
        started: r.summary.start,
        tag: "LATENCY",
        service: r.summary.service.clone(),
        operation: group::operation(r.root),
        title: "Latency outlier",
        observed: format!("{:.1}× p95", elapsed / p95),
        threshold: format!(
            "≥{multiplier}× p95 · min {} samples",
            rules.latency_samples.max(10)
        ),
        evidence: format!("n={n} prior · {elapsed:.2}ms vs {p95:.2}ms p95"),
        hypothesis: "A slower dependency may explain the increase. Compare with a previous request.",
        spans: vec![r.root.span_id.clone()],
    })
}

fn evaluate(
    key: &Group,
    calls: &[&SpanDetail],
    request: &Request,
    rules: &Rules,
) -> Option<Finding> {
    let first = *calls.first()?;
    let n = calls.len();
    let mut finding = Finding {
        trace_id: first.trace_id.clone(),
        started: request.summary.start,
        tag: match key.kind {
            Kind::Database => "DB",
            Kind::Retry => "RETRY",
            Kind::Failed => "CHILD",
            Kind::Tool => "TOOL",
            Kind::Context => "CONTEXT",
            Kind::Duplicate => "DUP",
            Kind::Serial => "SERIAL",
        },
        service: first.service_name.clone(),
        operation: group::operation(first),
        title: "",
        observed: format!("{n} calls"),
        threshold: String::new(),
        evidence: String::new(),
        hypothesis: "",
        spans: Vec::new(),
    };
    let enabled = |min| min > 0 && n >= min;
    let sequential = || {
        calls
            .windows(2)
            .all(|w| w[0].end_time_unix_nano <= w[1].start_time_unix_nano)
    };
    let elapsed = || calls.iter().map(|s| s.duration_ms).sum::<f64>();
    match key.kind {
        Kind::Database if enabled(rules.repeated_queries) && n > 1 => {
            finding.title = "Repeated query";
            finding.threshold = format!("≥{} matching queries", rules.repeated_queries);
            finding.evidence = format!("Same shape · {:.1}ms total", elapsed());
            finding.hypothesis =
                "A lookup per item may be avoidable. Check whether batching is possible.";
        }
        Kind::Retry if rules.retries > 0 && sequential() => {
            let explicit = calls
                .iter()
                .filter_map(|s| group::retry_count(s))
                .max()
                .unwrap_or(0);
            let failed = calls.iter().take_while(|s| group::failed(s)).count();
            let inferred = if failed + 1 == n && group::ok(calls[n - 1]) && !key.input.is_empty() {
                failed
            } else {
                0
            };
            let retries = explicit.max(inferred);
            if retries < rules.retries {
                return None;
            }
            finding.title = "Retries";
            finding.observed = format!("{retries} retries");
            finding.threshold = format!("≥{} retries", rules.retries);
            finding.evidence = if explicit > 0 {
                format!("Recorded retry count · {n} spans")
            } else {
                format!("{failed} failures then OK · matching input")
            };
            finding.hypothesis =
                "Transient failures may be adding delay. Check status codes and backoff.";
        }
        Kind::Failed if enabled(rules.failed_children) => {
            finding.title = "Failed children";
            finding.observed = format!("{n} failed");
            finding.threshold = format!("≥{} failed under OK parent", rules.failed_children);
            finding.evidence = format!(
                "Parent {} returned OK",
                crate::domain::truncate(key.scope, 16)
            );
            finding.hypothesis =
                "A fallback may have handled the error. Check the parent response.";
        }
        Kind::Tool if enabled(rules.tool_calls) && n > 1 => {
            finding.title = "Possible tool loop";
            finding.threshold = format!("≥{} identical calls", rules.tool_calls);
            finding.evidence = "Same tool and inputs · values hidden".into();
            finding.hypothesis = "The agent may have missed a result. Check the next model turn.";
        }
        Kind::Duplicate if enabled(rules.duplicate_work) && n > 1 => {
            finding.title = "Duplicate work";
            finding.threshold = format!("≥{} matching inputs", rules.duplicate_work);
            finding.evidence = "Same successful operation and input".into();
            finding.hypothesis =
                "Work may be repeated unnecessarily. Check whether the result can be reused.";
        }
        Kind::Context
            if rules.context_multiplier >= 2
                && rules.context_added_tokens > 0
                && n >= 2
                && sequential() =>
        {
            let tokens: Vec<_> = calls.iter().filter_map(|s| group::tokens(s)).collect();
            let start = tokens[0];
            let end = tokens[n - 1];
            if start == 0
                || !tokens.is_sorted()
                || end.saturating_sub(start) < rules.context_added_tokens
                || end / start < rules.context_multiplier as u64
            {
                return None;
            }
            finding.title = "Context growth";
            finding.observed = format!("{:.1}×", end as f64 / start as f64);
            finding.threshold = format!(
                "≥{}× and +{} tokens",
                rules.context_multiplier, rules.context_added_tokens
            );
            finding.evidence = format!("{start} → {end} input tokens · {n} turns");
            finding.hypothesis = "Old messages or tool outputs may be accumulating in the prompt.";
        }
        Kind::Serial
            if enabled(rules.serial_calls) && n > 1 && rules.serial_percent > 0 && sequential() =>
        {
            let share = 100.0 * elapsed() / request.summary.elapsed?;
            if share < rules.serial_percent as f64
                || share > 100.0001
                || calls.iter().any(|s| s.duration_ms <= 0.0)
                || calls
                    .iter()
                    .filter_map(|s| group::input(s))
                    .collect::<HashSet<_>>()
                    .len()
                    != n
            {
                return None;
            }
            finding.title = "Serial calls";
            finding.threshold = format!(
                "≥{} calls · ≥{}% of trace",
                rules.serial_calls, rules.serial_percent
            );
            finding.evidence = format!("No overlap · {share:.0}% of trace · distinct inputs");
            finding.hypothesis =
                "Calls may be independent. Check dependencies before parallelizing.";
        }
        _ => return None,
    }
    finding.spans = calls.iter().map(|s| s.span_id.clone()).collect();
    Some(finding)
}

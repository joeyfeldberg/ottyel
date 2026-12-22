//! Measurements and coverage count only model inference spans.
use super::{SpanDetail, display, first_string, first_u64};
use crate::domain::first_f64;
use serde_json::Value;
use std::collections::BTreeMap;

fn timing(s: &SpanDetail) -> (String, String) {
    let a = &s.attributes;
    let ms = |millis: &[&str], seconds: &[&str]| {
        first_f64(a, millis)
            .or_else(|| first_f64(a, seconds).map(|v| v * 1000.))
            .filter(|v| v.is_finite() && *v >= 0.)
    };
    let reported = ms(
        &[
            "gen_ai.response.time_to_first_token_ms",
            "gen_ai.time_to_first_token_ms",
            "gen_ai.response.ttft_ms",
            "llm.time_to_first_token_ms",
            "llm.ttft_ms",
            "gen_ai.ttft_ms",
        ],
        &["gen_ai.response.time_to_first_token"],
    );
    let chunk = ms(
        &["gen_ai.response.time_to_first_chunk_ms"],
        &[
            "gen_ai.response.time_to_first_chunk",
            "gen_ai.client.operation.time_to_first_chunk",
        ],
    );
    let event = s.events.iter().find(|e| {
        matches!(
            e.name.as_str(),
            "gen_ai.content.chunk"
                | "gen_ai.first_token"
                | "llm.first_token"
                | "first_token"
                | "gen_ai.response.first_chunk"
        ) && (s.start_time_unix_nano..=s.end_time_unix_nano).contains(&e.timestamp_unix_nano)
    });
    let first = reported.or(chunk).or_else(|| {
        Some(
            event?
                .timestamp_unix_nano
                .saturating_sub(s.start_time_unix_nano) as f64
                / 1e6,
        )
    });
    let stream = ms(
        &[
            "gen_ai.response.streaming_duration_ms",
            "gen_ai.streaming_duration_ms",
            "gen_ai.response.stream_duration_ms",
            "llm.streaming_duration_ms",
            "llm.stream_duration_ms",
        ],
        &["gen_ai.response.streaming_duration"],
    );
    let format = |v: Option<f64>, derived: bool| {
        display(v.map(|v| format!("{v:.2} ms{}", if derived { " (derived)" } else { "" })))
    };
    let estimated = first
        .filter(|v| {
            *v <= s.duration_ms && a.get("gen_ai.request.stream") != Some(&Value::Bool(false))
        })
        .map(|v| s.duration_ms - v);
    let proxy =
        reported.is_none() && (chunk.is_some() || event.is_some_and(|e| e.name.contains("chunk")));
    (
        if proxy {
            format!("{} (first chunk, inferred)", format(first, chunk.is_none()))
        } else {
            format(first, reported.is_none())
        },
        format(stream.or(estimated), stream.is_none()),
    )
}

const TOTAL_KEYS: &[&str] = &[
    "llm.token_count.total",
    "gen_ai.usage.total_tokens",
    "usage.total_tokens",
];
fn coverage(total: String, n: usize, calls: usize) -> String {
    if n == 0 {
        "unavailable".into()
    } else if n < calls {
        format!("{total} (partial {n}/{calls})")
    } else {
        total
    }
}

#[derive(Default)]
pub(super) struct Usage {
    pub calls: usize,
    tokens: u128,
    token_count: usize,
    derived: bool,
    costs: BTreeMap<String, f64>,
    cost_count: usize,
}

impl Usage {
    pub fn record(
        &mut self,
        s: &SpanDetail,
        fields: &mut Vec<(&'static str, String)>,
    ) -> Option<String> {
        let a = &s.attributes;
        let text = |keys: &[&str]| first_string(a, keys);
        self.calls += 1;
        let llm = s
            .llm
            .clone()
            .or_else(|| crate::domain::extract_llm_attributes(a, None, None))
            .unwrap_or_default();
        let response = text(&["gen_ai.response.model", "llm.response.model"]);
        let label = response.clone().or(llm.model);
        fields.push((
            "Requested",
            display(text(&["gen_ai.request.model", "llm.model_name"])),
        ));
        fields.push(("Response", display(response)));
        let is_derived = llm.total_tokens.is_some() && first_u64(a, TOTAL_KEYS).is_none();
        if let Some(n) = llm.total_tokens {
            self.tokens += n as u128;
            self.token_count += 1;
            self.derived |= is_derived;
        }
        fields.push((
            "Tokens",
            format!(
                "{} in · {} out · {} total{}",
                display(llm.input_tokens),
                display(llm.output_tokens),
                display(llm.total_tokens),
                if is_derived { " (derived)" } else { "" }
            ),
        ));
        for (title, keys) in [
            (
                "Cache read",
                &[
                    "gen_ai.usage.cache_read.input_tokens",
                    "gen_ai.usage.input_tokens.cached",
                    "llm.token_count.prompt_details.cache_read",
                    "gen_ai.usage.cached_tokens",
                ][..],
            ),
            (
                "Cache write",
                &[
                    "gen_ai.usage.cache_creation.input_tokens",
                    "llm.token_count.prompt_details.cache_write",
                ],
            ),
            (
                "Reasoning",
                &[
                    "gen_ai.usage.reasoning.output_tokens",
                    "gen_ai.usage.output_tokens.reasoning",
                    "llm.token_count.completion_details.reasoning",
                    "gen_ai.usage.reasoning_tokens",
                ],
            ),
        ] {
            fields.push((title, display(first_u64(a, keys))));
        }
        let (first, stream) = timing(s);
        fields.push(("TTFT", first));
        fields.push(("Streaming", stream));
        let currency = text(&[
            "gen_ai.usage.cost.currency",
            "gen_ai.usage.cost_currency",
            "llm.cost.currency",
            "cost.currency",
        ])
        .unwrap_or_else(|| "currency unavailable".into());
        let cost = llm.cost.filter(|c| c.is_finite()).map(|c| {
            self.cost_count += 1;
            *self.costs.entry(currency.clone()).or_default() += c;
            format!("{c} {currency} (reported)")
        });
        fields.push(("Cost", display(cost)));

        label
    }
    pub fn tokens(&self) -> String {
        coverage(
            format!(
                "{}{}",
                self.tokens,
                if self.derived { " (derived)" } else { "" }
            ),
            self.token_count,
            self.calls,
        )
    }
    pub fn cost(self) -> String {
        let cost = self
            .costs
            .into_iter()
            .map(|(unit, total)| format!("{total:.6} {unit}"))
            .collect::<Vec<_>>()
            .join(" + ");

        coverage(cost, self.cost_count, self.calls)
    }
}

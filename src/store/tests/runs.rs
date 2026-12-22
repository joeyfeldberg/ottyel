use super::*;
use crate::domain::run::{self, Kind};

fn step(trace: u8, id: u8, position: u64, name: &str, attributes: Vec<KeyValue>) -> Span {
    let start = now_nanos() as u64 + position * 100_000_000;
    Span {
        trace_id: vec![trace; 16],
        span_id: vec![id; 8],
        name: name.into(),
        attributes,
        start_time_unix_nano: start,
        end_time_unix_nano: start + 90_000_000,
        status: Some(Status {
            code: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn request(spans: Vec<Span>) -> ExportTraceServiceRequest {
    let mut request = trace_request(now_nanos());
    request.resource_spans[0].scope_spans[0].spans = spans;
    request
}
fn tool(id: u8, name: &str, failed: bool) -> Span {
    let mut tool = step(
        2,
        id,
        id as u64 + 2,
        "execute",
        vec![
            string_attr("gen_ai.operation.name", "execute_tool"),
            string_attr("gen_ai.tool.call.id", "call-47"),
            string_attr("gen_ai.tool.name", name),
            string_attr("gen_ai.tool.call.arguments", r#"{"query":"private"}"#),
            string_attr(
                "gen_ai.tool.call.result",
                if failed { "timeout" } else { "answer" },
            ),
        ],
    );
    if failed {
        tool.status.as_mut().unwrap().code = 2;
    }
    tool
}

#[test]
fn playback_follows_tool_retry_fallback_and_session_without_double_charging() {
    let dir = tempdir().unwrap();
    let store = Store::open(&dir.path().join("db"), 24, 1000).unwrap();
    let mut model = step(
        1,
        3,
        2,
        "chat",
        vec![
            string_attr("gen_ai.operation.name", "chat"),
            string_attr("gen_ai.request.model", "primary"),
            string_attr(
                "gen_ai.output.messages",
                r#"[{"role":"assistant","parts":[{"type":"tool_call","id":"call-47","name":"lookup"}]}]"#,
            ),
            int_attr("gen_ai.usage.input_tokens", 10),
            int_attr("gen_ai.usage.output_tokens", 3),
            int_attr("gen_ai.usage.cache_read.input_tokens", 7),
            double_attr("gen_ai.usage.cost", 0.002),
            string_attr("gen_ai.usage.cost.currency", "USD"),
        ],
    );
    model.events.push(Event {
        name: "gen_ai.first_token".into(),
        time_unix_nano: model.start_time_unix_nano + 10_000_000,
        ..Default::default()
    });
    let mut final_call = step(3, 1, 7, "final", vec![string_attr("session.id", "S")]);
    final_call.events.push(Event {
        name: run::DETAIL_EVENT.into(),
        attributes: vec![
            string_attr("gen_ai.request.model", "backup"),
            string_attr(
                "gen_ai.input.messages",
                r#"[{"role":"tool","content":"answer"}]"#,
            ),
            string_attr(
                "gen_ai.output.messages",
                r#"[{"role":"assistant","content":"complete"}]"#,
            ),
        ],
        ..Default::default()
    });
    let spans = vec![
        final_call,
        tool(3, "local", false),
        step(
            1,
            1,
            0,
            "agent",
            vec![
                string_attr("openinference.span.kind", "AGENT"),
                string_attr("session.id", "S"),
                int_attr("llm.token_count.total", 999),
            ],
        ),
        model,
        tool(1, "lookup", true),
        step(
            1,
            2,
            1,
            "search",
            vec![
                string_attr("openinference.span.kind", "RETRIEVER"),
                string_attr("retrieval.documents.0.document.content", "found text"),
            ],
        ),
        tool(2, "lookup", true),
        step(
            4,
            1,
            4,
            "unrelated",
            vec![string_attr("tool.name", "lookup")],
        ),
    ];
    store.ingest_traces(request(spans.clone())).unwrap();
    store.ingest_traces(request(spans)).unwrap();
    assert_eq!(store.counts(None).unwrap().4, 2);
    let run = store.agent_run(&"01".repeat(16)).unwrap();
    assert_eq!(run, store.agent_run(&"02".repeat(16)).unwrap());
    assert_eq!((run.calls, run.trace_count, run.steps.len()), (2, 3, 7));
    assert_eq!(run.tokens, "13 (derived) (partial 1/2)");
    assert_eq!(run.cost, "0.002000 USD (partial 1/2)");
    let steps = &run.steps;
    assert_eq!(steps[0].kind, Kind::Agent);
    assert_eq!(steps[1].kind, Kind::Retrieval);
    assert_eq!(steps[1].output[0].1, "found text");
    assert!(steps[2].fields.contains(&("Cache read", "7".into())));
    assert!(
        steps[2]
            .fields
            .contains(&("TTFT", "10.00 ms (derived)".into()))
    );
    assert!(
        steps[2]
            .fields
            .contains(&("Streaming", "80.00 ms (derived)".into()))
    );
    assert!(steps[3].failed && steps[4].failed && !steps[5].failed);
    assert_eq!(steps[4].retry, Some("retry (inferred)"));
    assert_eq!(steps[5].fallback, Some("fallback (inferred)"));
    assert!(steps[5].input[0].1.contains("private"));
    assert_eq!(steps[5].output[0].1, "answer");
    assert_eq!(steps[6].input[0], ("tool".into(), "answer".into()));
    assert_eq!(steps[6].output[0].1, "complete");

    // Replacing the caller removes both its old tool edge and model projection.
    store
        .ingest_traces(request(vec![step(
            1,
            3,
            2,
            "chain",
            vec![string_attr("openinference.span.kind", "CHAIN")],
        )]))
        .unwrap();
    assert_eq!(store.counts(None).unwrap().4, 1);
    assert_eq!(store.agent_run(&"01".repeat(16)).unwrap().trace_count, 2);
}

#[test]
fn run_without_captured_bodies_keeps_steps_and_prompt_versions() {
    let dir = tempdir().unwrap();
    let store = Store::open(&dir.path().join("db"), 24, 1000).unwrap();
    let model = |trace, id, version| {
        step(
            trace,
            id,
            id as u64,
            "chat",
            vec![
                string_attr("openinference.span.kind", "LLM"),
                string_attr("llm.prompt_template.version", version),
                string_attr("llm.prompt_template.name", "summary"),
            ],
        )
    };
    store
        .ingest_traces(request(vec![
            model(1, 1, "1"),
            model(1, 2, "2"),
            model(2, 1, "1"),
            step(
                2,
                2,
                2,
                "agent",
                vec![string_attr("gen_ai.operation.name", "invoke_agent")],
            ),
            model(2, 3, "3"),
        ]))
        .unwrap();
    let a = store.agent_run(&"01".repeat(16)).unwrap();
    let b = store.agent_run(&"02".repeat(16)).unwrap();
    assert_eq!(a.tokens, "unavailable");
    assert_eq!(a.cost, "unavailable");
    assert!(
        a.steps
            .iter()
            .all(|s| s.input.is_empty() && s.output.is_empty())
    );
    let changes = run::compare(&a, &b);
    assert_eq!(changes.len(), 1);
    assert_eq!(
        (changes[0].before, changes[0].after, changes[0].reason),
        (Some(1), Some(2), "version")
    );
}

#[test]
fn run_is_not_limited_to_the_session_summary_sample() {
    let dir = tempdir().unwrap();
    let store = Store::open(&dir.path().join("db"), 24, 1000).unwrap();
    let spans = (1..=300u32)
        .map(|i| {
            let mut s = step(
                1,
                1,
                u64::from(i),
                "model",
                vec![
                    string_attr("gen_ai.operation.name", "chat"),
                    string_attr("session.id", "long"),
                    int_attr("gen_ai.usage.total_tokens", 1),
                ],
            );
            s.trace_id = u128::from(i).to_be_bytes().to_vec();
            s
        })
        .collect();
    store.ingest_traces(request(spans)).unwrap();
    let run = store.agent_run(&format!("{:032x}", 300)).unwrap();
    assert_eq!(run.trace_count, 300);
    assert_eq!(run.tokens, "300");
    assert_eq!(run.steps[0].trace, format!("{:032x}", 1));
}

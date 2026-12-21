use super::*;
use serde_json::json;

fn trace(n: usize) -> Vec<SpanDetail> {
    (0..=n)
        .map(|i| {
            let start = 1_000_000 + i as i64 * 10_000_000;
            let duration = if i == 0 { 100 } else { 8 };
            SpanDetail {
                trace_id: "trace".into(),
                span_id: i.to_string(),
                parent_span_id: if i == 0 { String::new() } else { "0".into() },
                service_name: "shop".into(),
                span_name: if i == 0 { "checkout" } else { "lookup" }.into(),
                span_kind: "SPAN_KIND_CLIENT".into(),
                status_code: "STATUS_CODE_OK".into(),
                start_time_unix_nano: start,
                end_time_unix_nano: start + duration * 1_000_000,
                duration_ms: duration as f64,
                resource_attributes: Default::default(),
                attributes: Default::default(),
                events: vec![],
                links: vec![],
                llm: None,
            }
        })
        .collect()
}

fn findings(spans: &Vec<SpanDetail>) -> Vec<Finding> {
    detect(std::slice::from_ref(spans), &Rules::default())
}

#[test]
fn sql_literals_group_but_different_operations_do_not() {
    let mut spans = trace(6);
    for (i, s) in spans.iter_mut().enumerate().skip(1) {
        let table = if i == 6 { "cart" } else { "inventory" };
        s.attributes.insert(
            "db.statement".into(),
            json!(format!(
                "SELECT * FROM {table} WHERE id = {i} AND sku='secret-{i}'"
            )),
        );
    }
    let results = findings(&spans);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].spans, ["1", "2", "3", "4", "5"]);
    assert_eq!(results[0].operation, "SELECT inventory");
    assert!(!format!("{results:?}").contains("secret"));
    for min in [0, 6] {
        assert!(
            detect(
                std::slice::from_ref(&spans),
                &Rules {
                    repeated_queries: min,
                    ..Rules::default()
                }
            )
            .is_empty()
        );
    }
    spans[2].attributes.insert("polling".into(), json!(true));
    assert!(findings(&spans).is_empty());
}

#[test]
fn retry_requires_metadata_or_matching_failed_attempts_then_success() {
    let mut spans = trace(3);
    for s in &mut spans[1..=2] {
        s.status_code = "STATUS_CODE_ERROR".into();
    }
    let results = findings(&spans);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].title, "Failed children");
    assert_eq!(results[0].spans, ["1", "2"]);
    spans[0].status_code = "STATUS_CODE_UNSET".into();
    assert!(findings(&spans).is_empty());
    for s in &mut spans[1..] {
        s.attributes
            .insert("input.value".into(), json!("sensitive"));
    }
    let results = findings(&spans);
    assert_eq!(results[0].observed, "2 retries");
    assert!(!format!("{results:?}").contains("sensitive"));
    spans[3].attributes.clear();
    assert!(findings(&spans).is_empty());
    spans[3]
        .attributes
        .insert("http.request.resend_count".into(), json!(3));
    assert_eq!(findings(&spans)[0].observed, "3 retries");
}

#[test]
fn tool_calls_match_canonical_arguments_across_turns_but_not_agents() {
    let mut spans = trace(6);
    for i in 1..=3 {
        let call = &mut spans[i + 3];
        call.parent_span_id = i.to_string();
        call.attributes
            .insert("gen_ai.tool.name".into(), json!("lookup_order"));
        call.attributes.insert(
            "gen_ai.tool.call.arguments".into(),
            json!({"id":"secret","limit":1}),
        );
    }
    spans[5].attributes.insert(
        "gen_ai.tool.call.arguments".into(),
        json!(r#"{ "limit": 1, "id":"secret" }"#),
    );
    let results = findings(&spans);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].title, "Possible tool loop");
    assert_eq!(results[0].operation, "lookup_order");
    assert!(!format!("{results:?}").contains("secret"));
    spans[1]
        .attributes
        .insert("openinference.span.kind".into(), json!("AGENT"));
    assert!(findings(&spans).is_empty());
    spans[1].attributes.clear();
    spans[4].attributes.remove("gen_ai.tool.call.arguments");
    assert!(findings(&spans).is_empty());
    spans[4].attributes.insert(
        "gen_ai.tool.call.arguments".into(),
        json!({"id":"other","limit":1}),
    );
    assert!(findings(&spans).is_empty());
}

#[test]
fn context_needs_ordered_turns_from_the_same_conversation() {
    let mut spans = trace(3);
    for (s, t) in spans[1..].iter_mut().zip([4000, 6800, 18000]) {
        s.attributes
            .insert("gen_ai.usage.input_tokens".into(), json!(t));
    }
    assert_eq!(findings(&spans)[0].observed, "4.5×");
    spans[3]
        .attributes
        .insert("thread.id".into(), json!("another"));
    assert!(findings(&spans).is_empty());
    spans[3].attributes.remove("thread.id");
    spans[2]
        .attributes
        .insert("gen_ai.usage.input_tokens".into(), json!(100));
    assert!(findings(&spans).is_empty());
}

#[test]
fn duplicate_work_requires_matching_successful_inputs() {
    let mut spans = trace(3);
    assert!(findings(&spans).is_empty());
    for s in &mut spans[1..] {
        s.attributes.insert("job.input".into(), json!("same"));
    }
    assert_eq!(findings(&spans)[0].title, "Duplicate work");
    spans[1]
        .attributes
        .insert("job.input".into(), json!("different"));
    assert!(findings(&spans).is_empty());
}

#[test]
fn serialization_requires_distinct_nonoverlapping_expensive_siblings() {
    let mut spans = trace(9);
    for (i, s) in spans.iter_mut().enumerate().skip(1) {
        s.attributes.insert("rpc.request".into(), json!({"id":i}));
    }
    assert_eq!(findings(&spans)[0].title, "Serial calls");
    spans[2].start_time_unix_nano -= 4_000_000;
    assert!(findings(&spans).is_empty());
    spans[2].start_time_unix_nano += 4_000_000;
    spans.pop();
    assert!(findings(&spans).is_empty());
}

#[test]
fn outliers_use_only_earlier_complete_matching_requests_and_nearest_rank_p95() {
    let mut traces: Vec<_> = (0..31)
        .map(|i| {
            let mut spans = trace(0);
            let root = &mut spans[0];
            root.trace_id = i.to_string();
            root.start_time_unix_nano += i * 1_000_000_000;
            root.end_time_unix_nano += i * 1_000_000_000;
            if i >= 29 {
                root.end_time_unix_nano += 400_000_000;
            }
            spans
        })
        .collect();
    let results = detect(&traces, &Rules::default());
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].observed, "5.0× p95");
    assert!(results[0].evidence.contains("n=30"));
    assert_eq!(results[0].trace_id, "30");
    for field in ["service", "name", "parent", "time"] {
        let mut tmp = traces[0].clone();
        match field {
            "service" => tmp[0].service_name = "other".into(),
            "name" => tmp[0].span_name = "different".into(),
            "parent" => tmp[0].parent_span_id = "missing".into(),
            _ => tmp[0].start_time_unix_nano = 0,
        }
        std::mem::swap(&mut traces[0], &mut tmp);
        assert!(detect(&traces, &Rules::default()).is_empty());
        traces[0] = tmp;
    }
}

#[test]
fn repeated_refresh_replaces_the_group_and_preserves_selection() {
    let mut spans = trace(2);
    spans[1].status_code = "ERROR".into();
    let mut view = Findings::default();
    view.replace(findings(&spans));
    view.inspecting = true;
    spans[2].status_code = "ERROR".into();
    view.replace(findings(&spans));
    assert_eq!(view.items.len(), 1);
    assert_eq!(view.opened().unwrap().spans, ["1", "2"]);
    spans[2].parent_span_id = "missing".into();
    view.replace(findings(&spans));
    assert!(view.items.is_empty());
    assert!(!view.inspecting);
}

#[test]
fn configuration_rejects_unknown_keys_and_preserves_unspecified_defaults() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), r#"{"retries":0,"tool_calls":8}"#).unwrap();
    let rules = Rules::load(Some(file.path())).unwrap();
    assert_eq!(
        (rules.retries, rules.tool_calls, rules.serial_calls),
        (0, 8, 5)
    );
    std::fs::write(file.path(), r#"{"retry":4}"#).unwrap();
    assert!(Rules::load(Some(file.path())).is_err());
}

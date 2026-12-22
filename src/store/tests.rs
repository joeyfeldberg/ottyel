use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
    metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    },
    resource::v1::Resource,
    trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span, span::Event, span::Link},
};
use tempfile::tempdir;

use crate::{
    domain::{LlmRollupDimension, LlmTimelineKind, LlmTopCallKind, TraceSummary},
    query::{LogCorrelationFilter, LogFilters, LogSeverityFilter, PageRequest},
};

use super::Store;

mod log_semantics;
mod retention;
mod runs;

#[test]
fn store_ingests_all_three_signals() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store.ingest_traces(trace_request(now)).unwrap();
    store.ingest_logs(log_request(now)).unwrap();
    store.ingest_metrics(metric_request(now)).unwrap();

    let (trace_count, _error_spans, log_count, metric_count, llm_count) =
        store.counts(None).unwrap();
    assert_eq!(trace_count, 1);
    assert_eq!(log_count, 3);
    assert_eq!(metric_count, 1);
    assert_eq!(llm_count, 1);

    let traces = store.recent_traces(None, false, 10, None, None).unwrap();
    assert_eq!(traces[0].trace_id, "0102030405060708090a0b0c0d0e0f10");
    let detail = store
        .trace_detail("0102030405060708090a0b0c0d0e0f10")
        .unwrap();
    assert_eq!(detail[0].events.len(), 1);
    assert_eq!(detail[0].events[0].name, "model.invoke");
    assert_eq!(detail[0].links.len(), 1);
    assert_eq!(detail[0].links[0].span_id, "0909090909090909");
    let llm = store.recent_llm(None, 10, None, None).unwrap();
    assert_eq!(llm[0].model, "gpt-5.4");
    assert_eq!(llm[0].prompt_preview.as_deref(), Some("hello"));
    assert_eq!(llm[0].output_preview.as_deref(), Some("world"));
    assert_eq!(
        store
            .recent_traces(None, false, 10, None, Some("input.value"))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .recent_logs(
                None,
                10,
                None,
                Some("completion finished"),
                &LogFilters::default(),
            )
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .recent_metrics(None, 10, None, Some("tokens.total"))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .recent_llm(None, 10, None, Some("gpt-5.4"))
            .unwrap()
            .len(),
        1
    );

    let threshold_after_trace = now + 2_050_000;
    assert!(
        store
            .recent_traces(None, false, 10, Some(threshold_after_trace), None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .recent_logs(
                None,
                10,
                Some(threshold_after_trace),
                None,
                &LogFilters::default(),
            )
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        store
            .recent_metrics(None, 10, Some(threshold_after_trace), None)
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .recent_llm(None, 10, Some(threshold_after_trace), None)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn error_only_trace_filter_preserves_the_complete_trace_summary() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store
        .ingest_traces(trace_filter_request(now, 0xaa, 0x11, 0x22))
        .unwrap();

    let traces = store.recent_traces(None, true, 10, None, None).unwrap();

    assert_eq!(traces, vec![expected_filter_trace_summary(now, 0xaa)]);
}

#[test]
fn service_and_text_trace_filters_preserve_the_complete_trace_summary() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store
        .ingest_traces(trace_filter_request(now, 0xaa, 0x11, 0x22))
        .unwrap();
    let expected = vec![expected_filter_trace_summary(now, 0xaa)];

    assert_eq!(
        store
            .recent_traces(Some("payments"), false, 10, None, None)
            .unwrap(),
        expected
    );
    assert_eq!(
        store
            .recent_traces(None, false, 10, None, Some("declined-marker"))
            .unwrap(),
        expected
    );
}

#[test]
fn time_window_trace_filter_preserves_complete_summaries_across_pages() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();
    let newer_start = now + 100_000;

    store
        .ingest_traces(trace_filter_request(now, 0xaa, 0x11, 0x22))
        .unwrap();
    store
        .ingest_traces(trace_filter_request(newer_start, 0xbb, 0x33, 0x44))
        .unwrap();

    let threshold = now + 6_000_000;
    let first_page = store
        .recent_traces_page(None, false, &PageRequest::first(1), Some(threshold), None)
        .unwrap();
    let second_page = store
        .recent_traces_page(
            None,
            false,
            &PageRequest {
                limit: 1,
                cursor: first_page.next_cursor.clone(),
            },
            Some(threshold),
            None,
        )
        .unwrap();

    assert_eq!(
        first_page.items,
        vec![expected_filter_trace_summary(newer_start, 0xbb)]
    );
    assert!(first_page.next_cursor.is_some());
    assert_eq!(
        second_page.items,
        vec![expected_filter_trace_summary(now, 0xaa)]
    );
    assert!(second_page.next_cursor.is_none());
}

#[test]
fn recent_logs_apply_severity_correlation_and_text_filters() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store.ingest_logs(log_request(now)).unwrap();

    let error_logs = store
        .recent_logs(
            None,
            10,
            None,
            None,
            &LogFilters {
                severity: LogSeverityFilter::Error,
                ..LogFilters::default()
            },
        )
        .unwrap();
    assert_eq!(error_logs.len(), 1);
    assert_eq!(error_logs[0].severity, "ERROR");

    let span_linked = store
        .recent_logs(
            None,
            10,
            None,
            None,
            &LogFilters {
                correlation: LogCorrelationFilter::SpanLinked,
                ..LogFilters::default()
            },
        )
        .unwrap();
    assert_eq!(span_linked.len(), 1);
    assert!(!span_linked[0].span_id.is_empty());

    let uncorrelated = store
        .recent_logs(
            None,
            10,
            None,
            None,
            &LogFilters {
                correlation: LogCorrelationFilter::Uncorrelated,
                ..LogFilters::default()
            },
        )
        .unwrap();
    assert_eq!(uncorrelated.len(), 1);
    assert!(uncorrelated[0].trace_id.is_empty());

    let pane_text = store
        .recent_logs(
            None,
            10,
            None,
            None,
            &LogFilters {
                search_query: Some("validation".to_string()),
                ..LogFilters::default()
            },
        )
        .unwrap();
    assert_eq!(pane_text.len(), 1);
    assert!(pane_text[0].body.contains("validation"));

    let pinned_trace = store
        .recent_logs(
            None,
            10,
            None,
            None,
            &LogFilters {
                pinned_trace_id: Some("0102030405060708090a0b0c0d0e0f10".to_string()),
                ..LogFilters::default()
            },
        )
        .unwrap();
    assert_eq!(pinned_trace.len(), 2);
    assert!(
        pinned_trace
            .iter()
            .all(|log| log.trace_id == "0102030405060708090a0b0c0d0e0f10")
    );

    let pinned_span = store
        .recent_logs(
            None,
            10,
            None,
            None,
            &LogFilters {
                pinned_trace_id: Some("0102030405060708090a0b0c0d0e0f10".to_string()),
                pinned_span_id: Some("0102030405060708".to_string()),
                ..LogFilters::default()
            },
        )
        .unwrap();
    assert_eq!(pinned_span.len(), 1);
    assert_eq!(pinned_span[0].span_id, "0102030405060708");
}

#[test]
fn cursor_pages_advance_without_rereading_rows() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store.ingest_traces(trace_request(now)).unwrap();
    store
        .ingest_traces(trace_request_variant(
            now + 10_000_000,
            [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17],
            [2, 3, 4, 5, 6, 7, 8, 9],
            "gpt-4o-mini",
            "hola",
            "mundo",
        ))
        .unwrap();
    store.ingest_logs(log_request(now)).unwrap();
    store.ingest_metrics(metric_request(now)).unwrap();
    store
        .ingest_metrics(metric_request_variant(now + 20_000_000, "tokens.total", 24))
        .unwrap();

    let trace_page_1 = store
        .recent_traces_page(None, false, &PageRequest::first(1), None, None)
        .unwrap();
    let trace_page_2 = store
        .recent_traces_page(
            None,
            false,
            &PageRequest {
                limit: 1,
                cursor: trace_page_1.next_cursor.clone(),
            },
            None,
            None,
        )
        .unwrap();
    assert_eq!(trace_page_1.items.len(), 1);
    assert_eq!(trace_page_2.items.len(), 1);
    assert_ne!(
        trace_page_1.items[0].trace_id,
        trace_page_2.items[0].trace_id
    );

    let log_page_1 = store
        .recent_logs_page(
            None,
            &PageRequest::first(1),
            None,
            None,
            &LogFilters::default(),
        )
        .unwrap();
    let log_page_2 = store
        .recent_logs_page(
            None,
            &PageRequest {
                limit: 1,
                cursor: log_page_1.next_cursor.clone(),
            },
            None,
            None,
            &LogFilters::default(),
        )
        .unwrap();
    assert_eq!(log_page_1.items.len(), 1);
    assert_eq!(log_page_2.items.len(), 1);
    assert_ne!(log_page_1.items[0].body, log_page_2.items[0].body);

    let metric_page_1 = store
        .recent_metrics_page(None, &PageRequest::first(1), None, None)
        .unwrap();
    let metric_page_2 = store
        .recent_metrics_page(
            None,
            &PageRequest {
                limit: 1,
                cursor: metric_page_1.next_cursor.clone(),
            },
            None,
            None,
        )
        .unwrap();
    assert_eq!(metric_page_1.items.len(), 1);
    assert_eq!(metric_page_2.items.len(), 1);
    assert_ne!(
        metric_page_1.items[0].timestamp_unix_nano,
        metric_page_2.items[0].timestamp_unix_nano
    );

    let llm_page_1 = store
        .recent_llm_page(None, &PageRequest::first(1), None, None)
        .unwrap();
    let llm_page_2 = store
        .recent_llm_page(
            None,
            &PageRequest {
                limit: 1,
                cursor: llm_page_1.next_cursor.clone(),
            },
            None,
            None,
        )
        .unwrap();
    assert_eq!(llm_page_1.items.len(), 1);
    assert_eq!(llm_page_2.items.len(), 1);
    assert_ne!(llm_page_1.items[0].span_id, llm_page_2.items[0].span_id);
}

#[test]
fn llm_pages_keep_tied_span_ids_from_distinct_traces() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();
    for index in 0..3 {
        let mut request = bounded_llm_trace_request(now, index);
        request.resource_spans[0].scope_spans[0].spans[0].span_id = vec![42; 8];
        store.ingest_traces(request).unwrap();
    }

    let mut request = PageRequest::first(1);
    for index in (0..3).rev() {
        let page = store
            .recent_llm_page(Some("api"), &request, Some(now), Some("gpt-test"))
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].model, format!("gpt-test-{index}"));
        assert_eq!(page.next_cursor.is_some(), index > 0);
        request.cursor = page.next_cursor;
    }
}

#[test]
fn llm_search_matches_span_names_literally_across_lists_and_aggregates() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();
    for (index, name) in ["agent's 5%_off", "agent's 500off"].into_iter().enumerate() {
        let mut request = bounded_llm_trace_request(now, index as u8);
        request.resource_spans[0].scope_spans[0].spans[0].name = name.into();
        store.ingest_traces(request).unwrap();
    }

    let search = Some("agent's 5%_");
    for threshold in [None, Some(now)] {
        let calls = store
            .recent_llm(Some("api"), 10, threshold, search)
            .unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].model, "gpt-test-0");
        let rollups = store.llm_rollups(Some("api"), threshold, search).unwrap();
        assert_eq!(rollups.len(), 3);
        assert!(rollups.iter().all(|r| r.call_count == 1));
        let sessions = store.llm_sessions(Some("api"), threshold, search).unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].correlation_id, "conv-0");
        let models = store
            .llm_model_comparisons(Some("api"), threshold, search)
            .unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].model, calls[0].model);
        let top = store.llm_top_calls(Some("api"), threshold, search).unwrap();
        assert_eq!(top.len(), 2);
        assert!(top.iter().all(|call| call.trace_id == calls[0].trace_id));
    }
}

#[test]
fn llm_rollups_group_tokens_latency_errors_and_cost() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store.ingest_traces(trace_request(now)).unwrap();
    store
        .ingest_traces(trace_request_variant(
            now + 10_000_000,
            [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17],
            [2, 3, 4, 5, 6, 7, 8, 9],
            "gpt-5.4",
            "hola",
            "mundo",
        ))
        .unwrap();
    store
        .ingest_traces(trace_request_variant(
            now + 20_000_000,
            [3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18],
            [3, 4, 5, 6, 7, 8, 9, 10],
            "gpt-4o-mini",
            "bonjour",
            "monde",
        ))
        .unwrap();

    let rollups = store.llm_rollups(None, None, None).unwrap();
    let gpt_54 = rollups
        .iter()
        .find(|item| item.dimension == LlmRollupDimension::Model && item.label == "gpt-5.4")
        .unwrap();

    assert_eq!(gpt_54.call_count, 2);
    assert_eq!(gpt_54.error_count, 0);
    assert_eq!(gpt_54.input_tokens, 10);
    assert_eq!(gpt_54.output_tokens, 14);
    assert_eq!(gpt_54.total_tokens, 24);
    assert_eq!(gpt_54.cost, Some(0.004));
    assert!(
        gpt_54
            .avg_latency_ms
            .is_some_and(|value| (value - 2.0).abs() < 0.001)
    );

    let provider = rollups
        .iter()
        .find(|item| item.dimension == LlmRollupDimension::Provider && item.label == "openai")
        .unwrap();
    assert_eq!(provider.call_count, 3);
    assert_eq!(provider.total_tokens, 36);

    let comparisons = store.llm_model_comparisons(None, None, None).unwrap();
    assert_eq!(comparisons[0].model, "gpt-5.4");
    assert_eq!(comparisons[0].call_count, 2);
    assert_eq!(comparisons[0].total_tokens, 24);

    let top_calls = store.llm_top_calls(None, None, None).unwrap();
    assert!(
        top_calls
            .iter()
            .any(|call| call.kind == LlmTopCallKind::Tokens && call.model == "gpt-5.4")
    );
    assert!(
        top_calls
            .iter()
            .any(|call| call.kind == LlmTopCallKind::Cost && call.cost == Some(0.002))
    );
}

#[test]
fn llm_sessions_group_when_conversation_attrs_exist() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store.ingest_traces(trace_request(now)).unwrap();
    store
        .ingest_traces(trace_request_variant(
            now + 10_000_000,
            [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17],
            [2, 3, 4, 5, 6, 7, 8, 9],
            "gpt-4o-mini",
            "hola",
            "mundo",
        ))
        .unwrap();

    let sessions = store.llm_sessions(None, None, None).unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].correlation_kind, "conversation");
    assert_eq!(sessions[0].correlation_id, "conv-test");
    assert_eq!(sessions[0].call_count, 2);
    assert_eq!(sessions[0].model_count, 2);
    assert_eq!(sessions[0].provider_count, 1);
    assert_eq!(sessions[0].total_tokens, 24);
    assert_eq!(sessions[0].duration_ms, 12.0);
}

#[test]
fn llm_rollups_and_sessions_handle_mixed_openinference_and_gen_ai_payloads() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    store.ingest_traces(trace_request(now)).unwrap();
    store
        .ingest_traces(gen_ai_trace_request(
            now + 10_000_000,
            [9, 8, 7, 6, 5, 4, 3, 2, 10, 11, 12, 13, 14, 15, 16, 17],
            [9, 8, 7, 6, 5, 4, 3, 2],
            "gpt-4.1-mini",
            "conv-genai",
            30,
            0.006,
        ))
        .unwrap();

    let rollups = store.llm_rollups(None, None, None).unwrap();
    let provider = rollups
        .iter()
        .find(|item| item.dimension == LlmRollupDimension::Provider && item.label == "openai")
        .unwrap();
    assert_eq!(provider.call_count, 2);
    assert_eq!(provider.total_tokens, 42);
    assert_eq!(provider.cost, Some(0.008));

    let gen_ai_model = rollups
        .iter()
        .find(|item| item.dimension == LlmRollupDimension::Model && item.label == "gpt-4.1-mini")
        .unwrap();
    assert_eq!(gen_ai_model.call_count, 1);
    assert_eq!(gen_ai_model.total_tokens, 30);

    let sessions = store.llm_sessions(None, None, None).unwrap();
    assert!(
        sessions
            .iter()
            .any(|session| session.correlation_kind == "conversation"
                && session.correlation_id == "conv-test")
    );
    assert!(
        sessions
            .iter()
            .any(|session| session.correlation_kind == "conversation"
                && session.correlation_id == "conv-genai"
                && session.total_tokens == 30)
    );
}

#[test]
fn llm_timeline_loads_only_selected_subtree() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos() as u64;

    store
        .ingest_traces(llm_timeline_trace_request(now))
        .unwrap();

    let timeline = store
        .llm_timeline("0102030405060708090a0b0c0d0e0f10", "1111111111111111")
        .unwrap();

    assert!(
        timeline
            .iter()
            .any(|item| item.kind == LlmTimelineKind::Prompt)
    );
    assert!(
        timeline
            .iter()
            .any(|item| item.kind == LlmTimelineKind::Output)
    );
    assert!(
        timeline
            .iter()
            .any(|item| item.kind == LlmTimelineKind::Tool && item.label == "lookup_customer")
    );
    assert!(!timeline.iter().any(|item| item.label == "cache lookup"));
}

#[test]
fn llm_aggregate_sections_are_bounded() {
    let tempdir = tempdir().unwrap();
    let store = Store::open(&tempdir.path().join("ottyel.db"), 24, 1000).unwrap();
    let now = now_nanos();

    for index in 0..10_u8 {
        store
            .ingest_traces(bounded_llm_trace_request(
                now + i64::from(index) * 10_000_000,
                index,
            ))
            .unwrap();
    }

    let rollups = store.llm_rollups(None, None, None).unwrap();
    assert!(rollups.len() <= 15);

    let sessions = store.llm_sessions(None, None, None).unwrap();
    assert!(sessions.len() <= 5);

    let comparisons = store.llm_model_comparisons(None, None, None).unwrap();
    assert!(comparisons.len() <= 8);

    let top_calls = store.llm_top_calls(None, None, None).unwrap();
    assert!(top_calls.len() <= 8);
}

fn trace_request(now: i64) -> ExportTraceServiceRequest {
    trace_request_variant(
        now,
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
        [1, 2, 3, 4, 5, 6, 7, 8],
        "gpt-5.4",
        "hello",
        "world",
    )
}

fn trace_filter_request(
    now: i64,
    trace_byte: u8,
    root_span_byte: u8,
    child_span_byte: u8,
) -> ExportTraceServiceRequest {
    let trace_id = vec![trace_byte; 16];
    let root_span_id = vec![root_span_byte; 8];
    let now = now as u64;

    ExportTraceServiceRequest {
        resource_spans: vec![
            ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![string_attr("service.name", "frontend")],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                schema_url: String::new(),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope::default()),
                    schema_url: String::new(),
                    spans: vec![Span {
                        trace_id: trace_id.clone(),
                        span_id: root_span_id.clone(),
                        parent_span_id: Vec::new(),
                        trace_state: String::new(),
                        name: "checkout.request".to_string(),
                        kind: span::SpanKind::Server as i32,
                        start_time_unix_nano: now,
                        end_time_unix_nano: now + 5_000_000,
                        attributes: vec![string_attr("http.route", "/checkout")],
                        dropped_attributes_count: 0,
                        events: Vec::new(),
                        dropped_events_count: 0,
                        links: Vec::new(),
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: String::new(),
                            code: 1,
                        }),
                        flags: 0,
                    }],
                }],
            },
            ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![string_attr("service.name", "payments")],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                schema_url: String::new(),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope::default()),
                    schema_url: String::new(),
                    spans: vec![Span {
                        trace_id,
                        span_id: vec![child_span_byte; 8],
                        parent_span_id: root_span_id,
                        trace_state: String::new(),
                        name: "charge-card".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: now + 2_000_000,
                        end_time_unix_nano: now + 8_000_000,
                        attributes: vec![string_attr("payment.result", "declined-marker")],
                        dropped_attributes_count: 0,
                        events: Vec::new(),
                        dropped_events_count: 0,
                        links: Vec::new(),
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: "card declined".to_string(),
                            code: 2,
                        }),
                        flags: 0,
                    }],
                }],
            },
        ],
    }
}

fn expected_filter_trace_summary(now: i64, trace_byte: u8) -> TraceSummary {
    TraceSummary {
        trace_id: format!("{trace_byte:02x}").repeat(16),
        service_name: "frontend".to_string(),
        root_name: "checkout.request".to_string(),
        span_count: 2,
        error_count: 1,
        duration_ms: 8.0,
        started_at_unix_nano: now,
    }
}

fn llm_timeline_trace_request(now: u64) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_attr("service.name", "api")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            schema_url: String::new(),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope::default()),
                schema_url: String::new(),
                spans: vec![
                    Span {
                        trace_id: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        span_id: vec![0x11; 8],
                        parent_span_id: vec![],
                        trace_state: String::new(),
                        name: "chat.completion".to_string(),
                        kind: span::SpanKind::Server as i32,
                        start_time_unix_nano: now,
                        end_time_unix_nano: now + 4_000_000,
                        attributes: vec![
                            string_attr("llm.provider", "openai"),
                            string_attr("llm.model_name", "gpt-5.4"),
                            string_attr("input.value", "hello"),
                            string_attr("output.value", "world"),
                        ],
                        dropped_attributes_count: 0,
                        events: Vec::new(),
                        dropped_events_count: 0,
                        links: Vec::new(),
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: String::new(),
                            code: 1,
                        }),
                        flags: 0,
                    },
                    Span {
                        trace_id: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        span_id: vec![0x22; 8],
                        parent_span_id: vec![0x11; 8],
                        trace_state: String::new(),
                        name: "lookup_customer".to_string(),
                        kind: span::SpanKind::Internal as i32,
                        start_time_unix_nano: now + 1_000_000,
                        end_time_unix_nano: now + 2_000_000,
                        attributes: vec![
                            string_attr("tool.name", "lookup_customer"),
                            string_attr("tool.arguments", "{\"customer_id\":\"123\"}"),
                        ],
                        dropped_attributes_count: 0,
                        events: Vec::new(),
                        dropped_events_count: 0,
                        links: Vec::new(),
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: String::new(),
                            code: 1,
                        }),
                        flags: 0,
                    },
                    Span {
                        trace_id: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        span_id: vec![0x33; 8],
                        parent_span_id: vec![],
                        trace_state: String::new(),
                        name: "cache lookup".to_string(),
                        kind: span::SpanKind::Internal as i32,
                        start_time_unix_nano: now + 500_000,
                        end_time_unix_nano: now + 700_000,
                        attributes: vec![string_attr("cache.key", "customer:123")],
                        dropped_attributes_count: 0,
                        events: Vec::new(),
                        dropped_events_count: 0,
                        links: Vec::new(),
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: String::new(),
                            code: 1,
                        }),
                        flags: 0,
                    },
                ],
            }],
        }],
    }
}

fn bounded_llm_trace_request(now: i64, index: u8) -> ExportTraceServiceRequest {
    let trace_byte = index.saturating_add(10);
    let span_byte = index.saturating_add(40);
    let now = now as u64;

    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_attr("service.name", "api")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            schema_url: String::new(),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope::default()),
                schema_url: String::new(),
                spans: vec![Span {
                    trace_id: vec![trace_byte; 16],
                    span_id: vec![span_byte; 8],
                    parent_span_id: vec![],
                    trace_state: String::new(),
                    name: format!("chat.completion.{index}"),
                    kind: span::SpanKind::Server as i32,
                    start_time_unix_nano: now,
                    end_time_unix_nano: now + 2_000_000 + u64::from(index) * 1_000,
                    attributes: vec![
                        string_attr("llm.provider", "openai"),
                        string_attr("llm.model_name", &format!("gpt-test-{index}")),
                        string_attr("conversation.id", &format!("conv-{index}")),
                        string_attr("input.value", "hello"),
                        string_attr("output.value", "world"),
                        int_attr("llm.token_count.prompt", 5 + i64::from(index)),
                        int_attr("llm.token_count.completion", 7 + i64::from(index)),
                        double_attr("llm.cost.total", 0.001 + f64::from(index) * 0.0001),
                    ],
                    dropped_attributes_count: 0,
                    events: Vec::new(),
                    dropped_events_count: 0,
                    links: Vec::new(),
                    dropped_links_count: 0,
                    status: Some(Status {
                        message: String::new(),
                        code: 1,
                    }),
                    flags: 0,
                }],
            }],
        }],
    }
}

fn trace_request_variant(
    now: i64,
    trace_id: [u8; 16],
    span_id: [u8; 8],
    model: &str,
    input: &str,
    output: &str,
) -> ExportTraceServiceRequest {
    let now = now as u64;
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(any_value::Value::StringValue("api".to_string())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            schema_url: String::new(),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope::default()),
                schema_url: String::new(),
                spans: vec![Span {
                    trace_id: trace_id.to_vec(),
                    span_id: span_id.to_vec(),
                    parent_span_id: vec![],
                    trace_state: String::new(),
                    name: "chat.completion".to_string(),
                    kind: span::SpanKind::Server as i32,
                    start_time_unix_nano: now,
                    end_time_unix_nano: now + 2_000_000,
                    attributes: vec![
                        string_attr("llm.provider", "openai"),
                        string_attr("llm.model_name", model),
                        string_attr("conversation.id", "conv-test"),
                        string_attr("input.value", input),
                        string_attr("output.value", output),
                        int_attr("llm.token_count.prompt", 5),
                        int_attr("llm.token_count.completion", 7),
                        double_attr("llm.cost.total", 0.002),
                    ],
                    dropped_attributes_count: 0,
                    events: vec![Event {
                        time_unix_nano: now + 1_000_000,
                        name: "model.invoke".to_string(),
                        attributes: vec![string_attr("event.phase", "request")],
                        dropped_attributes_count: 0,
                    }],
                    dropped_events_count: 0,
                    links: vec![Link {
                        trace_id: vec![7; 16],
                        span_id: vec![9; 8],
                        trace_state: "linked=true".to_string(),
                        attributes: vec![string_attr("link.kind", "retry")],
                        dropped_attributes_count: 0,
                        flags: 0,
                    }],
                    dropped_links_count: 0,
                    status: Some(Status {
                        message: String::new(),
                        code: 1,
                    }),
                    flags: 0,
                }],
            }],
        }],
    }
}

fn gen_ai_trace_request(
    now: i64,
    trace_id: [u8; 16],
    span_id: [u8; 8],
    model: &str,
    conversation_id: &str,
    total_tokens: i64,
    cost: f64,
) -> ExportTraceServiceRequest {
    let now = now as u64;
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_attr("service.name", "api")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            schema_url: String::new(),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope::default()),
                schema_url: String::new(),
                spans: vec![Span {
                    trace_id: trace_id.to_vec(),
                    span_id: span_id.to_vec(),
                    parent_span_id: vec![],
                    trace_state: String::new(),
                    name: "chat.completion.gen_ai".to_string(),
                    kind: span::SpanKind::Server as i32,
                    start_time_unix_nano: now,
                    end_time_unix_nano: now + 3_000_000,
                    attributes: vec![
                        string_attr("gen_ai.provider.name", "openai"),
                        string_attr("gen_ai.request.model", model),
                        string_attr("gen_ai.operation.name", "chat"),
                        string_attr("gen_ai.conversation.id", conversation_id),
                        string_attr("gen_ai.prompt.0.content", "hello"),
                        string_attr("gen_ai.completion.0.content", "world"),
                        int_attr("gen_ai.usage.total_tokens", total_tokens),
                        double_attr("gen_ai.usage.cost", cost),
                    ],
                    dropped_attributes_count: 0,
                    events: Vec::new(),
                    dropped_events_count: 0,
                    links: Vec::new(),
                    dropped_links_count: 0,
                    status: Some(Status {
                        message: String::new(),
                        code: 1,
                    }),
                    flags: 0,
                }],
            }],
        }],
    }
}

fn log_request(now: i64) -> ExportLogsServiceRequest {
    let now = now as u64;
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![string_attr("service.name", "api")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            schema_url: String::new(),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope::default()),
                schema_url: String::new(),
                log_records: vec![
                    LogRecord {
                        time_unix_nano: now + 2_000_000,
                        observed_time_unix_nano: now + 2_000_100,
                        severity_number: 0,
                        severity_text: "INFO".to_string(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                "completion finished".to_string(),
                            )),
                        }),
                        attributes: vec![string_attr("phase", "completion")],
                        dropped_attributes_count: 0,
                        flags: 0,
                        trace_id: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        span_id: vec![1, 2, 3, 4, 5, 6, 7, 8],
                        event_name: String::new(),
                    },
                    LogRecord {
                        time_unix_nano: now + 2_000_200,
                        observed_time_unix_nano: now + 2_000_250,
                        severity_number: 0,
                        severity_text: "ERROR".to_string(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                "validation failed".to_string(),
                            )),
                        }),
                        attributes: vec![string_attr("error.type", "validation")],
                        dropped_attributes_count: 0,
                        flags: 0,
                        trace_id: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        span_id: vec![],
                        event_name: String::new(),
                    },
                    LogRecord {
                        time_unix_nano: now + 2_000_300,
                        observed_time_unix_nano: now + 2_000_350,
                        severity_number: 0,
                        severity_text: "DEBUG".to_string(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                "{\"message\":\"cache warm\",\"hit\":true}".to_string(),
                            )),
                        }),
                        attributes: vec![string_attr("cache.layer", "memory")],
                        dropped_attributes_count: 0,
                        flags: 0,
                        trace_id: vec![],
                        span_id: vec![],
                        event_name: String::new(),
                    },
                ],
            }],
        }],
    }
}

fn metric_request(now: i64) -> ExportMetricsServiceRequest {
    metric_request_variant(now, "tokens.total", 12)
}

fn metric_request_variant(now: i64, metric_name: &str, value: i64) -> ExportMetricsServiceRequest {
    let now = now as u64;
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![string_attr("service.name", "api")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            schema_url: String::new(),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope::default()),
                schema_url: String::new(),
                metrics: vec![Metric {
                    name: metric_name.to_string(),
                    description: String::new(),
                    unit: "1".to_string(),
                    metadata: vec![],
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            attributes: vec![],
                            start_time_unix_nano: 0,
                            time_unix_nano: now + 2_500_000,
                            exemplars: vec![],
                            flags: 0,
                            value: Some(number_data_point::Value::AsInt(value)),
                        }],
                    })),
                }],
            }],
        }],
    }
}

fn string_attr(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_string())),
        }),
    }
}

fn int_attr(key: &str, value: i64) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::IntValue(value)),
        }),
    }
}

fn double_attr(key: &str, value: f64) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::DoubleValue(value)),
        }),
    }
}

fn now_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

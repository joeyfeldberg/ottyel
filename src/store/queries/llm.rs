use std::collections::{HashMap, HashSet};

use anyhow::Result;
use rusqlite::{params_from_iter, types::Value};
use serde::Deserialize;

use crate::{
    domain::{
        LlmAttributes, LlmModelComparison, LlmRollup, LlmRollupDimension, LlmSessionSummary,
        LlmSummary, LlmTimelineItem, LlmTopCall, LlmTopCallKind, SpanDetail, project_llm_timeline,
    },
    query::{LlmCursor, Page, PageRequest},
    store::{Store, helpers::like_parameter},
};

use super::finish_page;

const LLM_ROLLUP_LIMIT: usize = 5;
const LLM_SESSION_LIMIT: usize = 5;
const LLM_SESSION_SCAN_LIMIT: usize = 256;
const LLM_MODEL_COMPARISON_LIMIT: usize = 8;
const LLM_TOP_CALL_LIMIT: usize = 4;

const RECENT_ORDER: &str =
    "spans.start_time_unix_nano DESC, llm_spans.span_id DESC, llm_spans.trace_id DESC";

/// Lists and aggregates must select the same calls. Only join the parent span
/// when a filter or the projection needs its name or timestamps.
struct LlmFilter {
    clauses: Vec<&'static str>,
    params: Vec<Value>,
    needs_span: bool,
}

impl LlmFilter {
    fn new(service: Option<&str>, threshold: Option<i64>, search: Option<&str>) -> Self {
        let search = search.filter(|s| !s.is_empty());
        let mut clauses = Vec::new();
        let mut params = Vec::new();
        if let Some(query) = search {
            // Reuse the first bound parameter for all searchable fields.
            clauses.push(
                r"(llm_spans.trace_id LIKE ?1 ESCAPE '\'
                OR llm_spans.span_id LIKE ?1 ESCAPE '\'
                OR llm_spans.service_name LIKE ?1 ESCAPE '\'
                OR spans.span_name LIKE ?1 ESCAPE '\'
                OR provider LIKE ?1 ESCAPE '\'
                OR model LIKE ?1 ESCAPE '\'
                OR operation LIKE ?1 ESCAPE '\'
                OR raw_json LIKE ?1 ESCAPE '\')",
            );
            params.push(like_parameter(query).into());
        }
        if let Some(service) = service {
            clauses.push("llm_spans.service_name = ?");
            params.push(service.to_owned().into());
        }
        if let Some(threshold) = threshold {
            clauses.push("spans.end_time_unix_nano >= ?");
            params.push(threshold.into());
        }
        Self {
            clauses,
            params,
            needs_span: threshold.is_some() || search.is_some(),
        }
    }

    fn calls(service: Option<&str>, threshold: Option<i64>, search: Option<&str>) -> Self {
        Self {
            needs_span: true,
            ..Self::new(service, threshold, search)
        }
    }

    fn after(&mut self, cursor: &LlmCursor) {
        self.clauses.push(
            "(spans.start_time_unix_nano, llm_spans.span_id, llm_spans.trace_id) < (?, ?, ?)",
        );
        self.params.extend([
            cursor.started_at_unix_nano.into(),
            cursor.span_id.clone().into(),
            cursor.trace_id.clone().into(),
        ]);
    }

    fn source(&self) -> String {
        let mut sql = String::from("FROM llm_spans");
        if self.needs_span {
            sql.push_str(" INNER JOIN spans USING (trace_id, span_id)");
        }
        if !self.clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&self.clauses.join(" AND "));
        }
        sql
    }
}

impl Store {
    pub fn recent_llm(
        &self,
        service_filter: Option<&str>,
        limit: usize,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmSummary>> {
        Ok(self
            .recent_llm_page(
                service_filter,
                &PageRequest::first(limit),
                threshold_unix_nano,
                search_query,
            )?
            .items)
    }

    pub fn recent_llm_page(
        &self,
        service_filter: Option<&str>,
        page: &PageRequest<LlmCursor>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Page<LlmSummary, LlmCursor>> {
        let conn = self.reader();
        let mut filter = LlmFilter::calls(service_filter, threshold_unix_nano, search_query);
        if let Some(cursor) = &page.cursor {
            filter.after(cursor);
        }
        let sql = format!(
            "SELECT llm_spans.trace_id, llm_spans.span_id, spans.start_time_unix_nano,
                    llm_spans.service_name, spans.span_name, provider, model, operation,
                    input_tokens, output_tokens, total_tokens, cost, latency_ms, status, raw_json
             {} ORDER BY {RECENT_ORDER} LIMIT {}",
            filter.source(),
            page.limit.saturating_add(1),
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(filter.params), |row| {
            let raw_json: serde_json::Value =
                serde_json::from_str(&row.get::<_, String>(14)?).unwrap_or_default();
            let attributes = LlmAttributes::deserialize(&raw_json).unwrap_or_default();
            Ok(LlmSummary {
                trace_id: row.get(0)?,
                span_id: row.get(1)?,
                started_at_unix_nano: row.get(2)?,
                service_name: row.get(3)?,
                span_name: row.get(4)?,
                provider: row.get(5)?,
                model: row.get(6)?,
                operation: row.get(7)?,
                span_kind: attributes.span_kind,
                session_id: attributes.session_id,
                conversation_id: attributes.conversation_id,
                prompt_preview: attributes.prompt_preview,
                output_preview: attributes.output_preview,
                tool_name: attributes.tool_name,
                tool_args: attributes.tool_args,
                input_tokens: row.get(8)?,
                output_tokens: row.get(9)?,
                total_tokens: row.get(10)?,
                cost: row.get(11)?,
                latency_ms: row.get(12)?,
                status: row.get(13)?,
                raw_json,
            })
        })?;
        let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(finish_page(rows, page.limit, |item| LlmCursor {
            started_at_unix_nano: item.started_at_unix_nano,
            span_id: item.span_id.clone(),
            trace_id: item.trace_id.clone(),
        }))
    }

    pub fn llm_timeline(&self, trace_id: &str, span_id: &str) -> Result<Vec<LlmTimelineItem>> {
        let spans = self.llm_timeline_spans(trace_id, span_id)?;
        Ok(project_llm_timeline(&spans, span_id))
    }

    pub fn llm_rollups(
        &self,
        service_filter: Option<&str>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmRollup>> {
        let mut rollups = Vec::new();
        for dimension in [
            LlmRollupDimension::Model,
            LlmRollupDimension::Provider,
            LlmRollupDimension::Service,
        ] {
            rollups.extend(self.llm_rollups_for(
                dimension,
                service_filter,
                threshold_unix_nano,
                search_query,
            )?);
        }
        Ok(rollups)
    }

    fn llm_rollups_for(
        &self,
        dimension: LlmRollupDimension,
        service_filter: Option<&str>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmRollup>> {
        let conn = self.reader();
        let column = match dimension {
            LlmRollupDimension::Model => "model",
            LlmRollupDimension::Provider => "provider",
            LlmRollupDimension::Service => "llm_spans.service_name",
        };
        let filter = LlmFilter::new(service_filter, threshold_unix_nano, search_query);
        let sql = format!(
            r#"
            SELECT {column} AS label,
                   COUNT(*) AS call_count,
                   SUM(CASE WHEN status NOT IN ('STATUS_CODE_UNSET', 'STATUS_CODE_OK', 'unknown') THEN 1 ELSE 0 END) AS error_count,
                   COALESCE(SUM(input_tokens), 0) AS input_tokens,
                   COALESCE(SUM(output_tokens), 0) AS output_tokens,
                   COALESCE(SUM(total_tokens), 0) AS total_tokens,
                   SUM(cost) AS cost,
                   AVG(latency_ms) AS avg_latency_ms
            {}
            GROUP BY {column} ORDER BY total_tokens DESC, call_count DESC, label ASC LIMIT {LLM_ROLLUP_LIMIT}
            "#,
            filter.source(),
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(filter.params), |row| {
            Ok(LlmRollup {
                dimension,
                label: row.get(0)?,
                call_count: row.get::<_, i64>(1)? as usize,
                error_count: row.get::<_, i64>(2)? as usize,
                input_tokens: row.get::<_, i64>(3)? as u64,
                output_tokens: row.get::<_, i64>(4)? as u64,
                total_tokens: row.get::<_, i64>(5)? as u64,
                cost: row.get(6)?,
                avg_latency_ms: row.get(7)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn llm_sessions(
        &self,
        service_filter: Option<&str>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmSessionSummary>> {
        let conn = self.reader();
        let filter = LlmFilter::calls(service_filter, threshold_unix_nano, search_query);
        let sql = format!(
            "SELECT * FROM (
                SELECT llm_spans.service_name, provider, model, total_tokens, cost, status,
                       raw_json, spans.start_time_unix_nano, spans.end_time_unix_nano
                {} ORDER BY {RECENT_ORDER} LIMIT {LLM_SESSION_SCAN_LIMIT}
             ) ORDER BY start_time_unix_nano ASC",
            filter.source(),
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(filter.params), |row| {
            let raw_json: String = row.get(6)?;
            Ok(LlmSessionRow {
                service_name: row.get(0)?,
                provider: row.get(1)?,
                model: row.get(2)?,
                total_tokens: row.get::<_, Option<i64>>(3)?.unwrap_or_default() as u64,
                cost: row.get(4)?,
                status: row.get(5)?,
                llm: serde_json::from_str(&raw_json).unwrap_or_default(),
                start_time_unix_nano: row.get(7)?,
                end_time_unix_nano: row.get(8)?,
            })
        })?;

        let mut by_session = HashMap::new();
        for row in rows {
            let row = row?;
            let Some((kind, id)) = llm_session_key(&row.llm) else {
                continue;
            };
            by_session
                .entry((kind, id))
                .or_insert_with(|| LlmSessionAccumulator::empty(&row))
                .push(&row);
        }

        let mut sessions = by_session
            .into_iter()
            .map(|((correlation_kind, correlation_id), accumulator)| {
                accumulator.finish(correlation_kind, correlation_id)
            })
            .collect::<Vec<_>>();
        sessions.sort_by(|left, right| {
            right
                .last_seen_unix_nano
                .cmp(&left.last_seen_unix_nano)
                .then_with(|| right.total_tokens.cmp(&left.total_tokens))
                .then_with(|| left.correlation_id.cmp(&right.correlation_id))
        });
        sessions.truncate(LLM_SESSION_LIMIT);
        Ok(sessions)
    }

    pub fn llm_model_comparisons(
        &self,
        service_filter: Option<&str>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmModelComparison>> {
        let conn = self.reader();
        let filter = LlmFilter::new(service_filter, threshold_unix_nano, search_query);
        let sql = format!(
            r#"
            SELECT provider, model,
                   COUNT(*) AS call_count,
                   SUM(CASE WHEN status NOT IN ('STATUS_CODE_UNSET', 'STATUS_CODE_OK', 'unknown') THEN 1 ELSE 0 END) AS error_count,
                   COALESCE(SUM(total_tokens), 0) AS total_tokens,
                   SUM(cost) AS cost,
                   AVG(latency_ms) AS avg_latency_ms
            {}
            GROUP BY provider, model ORDER BY total_tokens DESC, call_count DESC, provider ASC, model ASC LIMIT {LLM_MODEL_COMPARISON_LIMIT}
            "#,
            filter.source(),
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(filter.params), |row| {
            Ok(LlmModelComparison {
                provider: row.get(0)?,
                model: row.get(1)?,
                call_count: row.get::<_, i64>(2)? as usize,
                error_count: row.get::<_, i64>(3)? as usize,
                total_tokens: row.get::<_, i64>(4)? as u64,
                cost: row.get(5)?,
                avg_latency_ms: row.get(6)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn llm_top_calls(
        &self,
        service_filter: Option<&str>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmTopCall>> {
        let mut calls = self.llm_top_calls_for(
            LlmTopCallKind::Tokens,
            service_filter,
            threshold_unix_nano,
            search_query,
        )?;
        calls.extend(self.llm_top_calls_for(
            LlmTopCallKind::Cost,
            service_filter,
            threshold_unix_nano,
            search_query,
        )?);
        Ok(calls)
    }

    fn llm_top_calls_for(
        &self,
        kind: LlmTopCallKind,
        service_filter: Option<&str>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<LlmTopCall>> {
        let conn = self.reader();
        let mut filter = LlmFilter::new(service_filter, threshold_unix_nano, search_query);
        if kind == LlmTopCallKind::Cost {
            filter.clauses.push("cost IS NOT NULL");
        }
        let order = match kind {
            LlmTopCallKind::Cost => "COALESCE(cost, -1) DESC, COALESCE(total_tokens, 0) DESC",
            LlmTopCallKind::Tokens => "COALESCE(total_tokens, 0) DESC, COALESCE(cost, -1) DESC",
        };
        let sql = format!(
            "SELECT llm_spans.trace_id, llm_spans.span_id, llm_spans.service_name,
                    provider, model, total_tokens, cost, latency_ms, status
             {} ORDER BY {order}, llm_spans.span_id ASC, llm_spans.trace_id ASC LIMIT {LLM_TOP_CALL_LIMIT}",
            filter.source(),
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(filter.params), |row| {
            Ok(LlmTopCall {
                kind,
                trace_id: row.get(0)?,
                span_id: row.get(1)?,
                service_name: row.get(2)?,
                provider: row.get(3)?,
                model: row.get(4)?,
                total_tokens: row.get::<_, Option<i64>>(5)?.unwrap_or_default() as u64,
                cost: row.get(6)?,
                latency_ms: row.get(7)?,
                status: row.get(8)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    fn llm_timeline_spans(&self, trace_id: &str, span_id: &str) -> Result<Vec<SpanDetail>> {
        let conn = self.reader();
        let mut stmt = conn.prepare(
            r#"
            WITH RECURSIVE subtree AS (
                SELECT span_id
                FROM spans
                WHERE trace_id = ?1 AND span_id = ?2
                UNION
                SELECT spans.span_id
                FROM spans
                INNER JOIN subtree ON spans.parent_span_id = subtree.span_id
                WHERE spans.trace_id = ?1
            )
            SELECT
                trace_id,
                span_id,
                parent_span_id,
                service_name,
                span_name,
                span_kind,
                status_code,
                start_time_unix_nano,
                end_time_unix_nano,
                duration_ms,
                attributes_json,
                llm_json
            FROM spans
            WHERE trace_id = ?1
              AND span_id IN (SELECT span_id FROM subtree)
            ORDER BY start_time_unix_nano ASC
            "#,
        )?;
        let rows = stmt.query_map([trace_id, span_id], |row| {
            let attributes_json: String = row.get(10)?;
            let llm_json: Option<String> = row.get(11)?;
            Ok(SpanDetail {
                trace_id: row.get(0)?,
                span_id: row.get(1)?,
                parent_span_id: row.get(2)?,
                service_name: row.get(3)?,
                span_name: row.get(4)?,
                span_kind: row.get(5)?,
                status_code: row.get(6)?,
                start_time_unix_nano: row.get(7)?,
                end_time_unix_nano: row.get(8)?,
                duration_ms: row.get(9)?,
                resource_attributes: Default::default(),
                attributes: serde_json::from_str(&attributes_json).unwrap_or_default(),
                events: Vec::new(),
                links: Vec::new(),
                llm: llm_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .unwrap_or_default(),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

fn llm_session_key(llm: &LlmAttributes) -> Option<(String, String)> {
    llm.conversation_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(|value| ("conversation".to_string(), value.to_string()))
        .or_else(|| {
            llm.session_id
                .as_deref()
                .filter(|value| !value.is_empty())
                .map(|value| ("session".to_string(), value.to_string()))
        })
}

#[derive(Debug)]
struct LlmSessionRow {
    service_name: String,
    provider: String,
    model: String,
    total_tokens: u64,
    cost: Option<f64>,
    status: String,
    llm: LlmAttributes,
    start_time_unix_nano: i64,
    end_time_unix_nano: i64,
}

#[derive(Debug)]
struct LlmSessionAccumulator {
    service_name: String,
    call_count: usize,
    error_count: usize,
    models: HashSet<String>,
    providers: HashSet<String>,
    total_tokens: u64,
    cost: Option<f64>,
    first_seen_unix_nano: i64,
    last_seen_unix_nano: i64,
}

impl LlmSessionAccumulator {
    fn empty(row: &LlmSessionRow) -> Self {
        Self {
            service_name: row.service_name.clone(),
            call_count: 0,
            error_count: 0,
            models: HashSet::new(),
            providers: HashSet::new(),
            total_tokens: 0,
            cost: None,
            first_seen_unix_nano: row.start_time_unix_nano,
            last_seen_unix_nano: row.end_time_unix_nano,
        }
    }

    fn push(&mut self, row: &LlmSessionRow) {
        self.call_count += 1;
        if row.status != "STATUS_CODE_UNSET" && row.status != "STATUS_CODE_OK" {
            self.error_count += 1;
        }
        self.models.insert(row.model.clone());
        self.providers.insert(row.provider.clone());
        self.total_tokens = self.total_tokens.saturating_add(row.total_tokens);
        self.cost = match (self.cost, row.cost) {
            (Some(total), Some(cost)) => Some(total + cost),
            (None, Some(cost)) => Some(cost),
            (total, None) => total,
        };
        self.first_seen_unix_nano = self.first_seen_unix_nano.min(row.start_time_unix_nano);
        self.last_seen_unix_nano = self.last_seen_unix_nano.max(row.end_time_unix_nano);
    }

    fn finish(self, correlation_kind: String, correlation_id: String) -> LlmSessionSummary {
        LlmSessionSummary {
            correlation_kind,
            correlation_id,
            service_name: self.service_name,
            call_count: self.call_count,
            error_count: self.error_count,
            model_count: self.models.len(),
            provider_count: self.providers.len(),
            total_tokens: self.total_tokens,
            cost: self.cost,
            duration_ms: (self.last_seen_unix_nano - self.first_seen_unix_nano).max(0) as f64
                / 1_000_000.0,
            first_seen_unix_nano: self.first_seen_unix_nano,
            last_seen_unix_nano: self.last_seen_unix_nano,
        }
    }
}

use std::collections::HashMap;

use anyhow::Result;

use crate::{
    domain::{
        LogSummary, MetricSummary, SpanDetail, SpanEventDetail, SpanLinkDetail, TraceSummary,
    },
    query::{LogCursor, LogFilters, MetricCursor, Page, PageRequest, TraceCursor},
};

use super::{
    Store,
    helpers::{
        and_threshold_clause, escape_sql, like_pattern, log_correlation_clause,
        log_severity_clause, threshold_clause,
    },
};

mod llm;

impl Store {
    pub fn recent_traces_page(
        &self,
        service_filter: Option<&str>,
        errors_only: bool,
        page: &PageRequest<TraceCursor>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Page<TraceSummary, TraceCursor>> {
        let conn = self.reader();
        let mut sql = r#"
            SELECT
                summary.trace_id,
                COALESCE(MAX(CASE WHEN summary.parent_span_id = '' THEN summary.service_name END), MIN(summary.service_name)) AS service_name,
                COALESCE(MAX(CASE WHEN summary.parent_span_id = '' THEN summary.span_name END), MIN(summary.span_name)) AS root_name,
                COUNT(*) AS span_count,
                SUM(CASE WHEN summary.status_code NOT IN ('STATUS_CODE_UNSET', 'STATUS_CODE_OK') THEN 1 ELSE 0 END) AS error_count,
                MAX(summary.end_time_unix_nano) - MIN(summary.start_time_unix_nano) AS duration_nano,
                MIN(summary.start_time_unix_nano) AS started_at
            FROM spans AS summary
        "#
        .to_string();

        let mut candidate_clauses = Vec::new();
        if let Some(service) = service_filter {
            candidate_clauses.push(format!(
                "candidate.service_name = '{}'",
                escape_sql(service)
            ));
        }
        if errors_only {
            candidate_clauses.push(
                "candidate.status_code NOT IN ('STATUS_CODE_UNSET', 'STATUS_CODE_OK')".to_string(),
            );
        }
        if let Some(threshold) = threshold_unix_nano {
            candidate_clauses.push(format!("candidate.end_time_unix_nano >= {threshold}"));
        }
        if let Some(query) = search_query.filter(|query| !query.is_empty()) {
            let pattern = like_pattern(query);
            candidate_clauses.push(format!(
                "(candidate.trace_id LIKE '{pattern}' ESCAPE '\\' OR candidate.service_name LIKE '{pattern}' ESCAPE '\\' OR candidate.span_name LIKE '{pattern}' ESCAPE '\\' OR candidate.attributes_json LIKE '{pattern}' ESCAPE '\\' OR candidate.resource_attributes_json LIKE '{pattern}' ESCAPE '\\')"
            ));
        }
        if !candidate_clauses.is_empty() {
            sql.push_str(
                " WHERE summary.trace_id IN (SELECT candidate.trace_id FROM spans AS candidate WHERE ",
            );
            sql.push_str(&candidate_clauses.join(" AND "));
            sql.push(')');
        }
        sql.push_str(" GROUP BY summary.trace_id");
        if let Some(cursor) = &page.cursor {
            sql.push_str(&format!(
                " HAVING (MIN(summary.start_time_unix_nano) < {started}) OR (MIN(summary.start_time_unix_nano) = {started} AND summary.trace_id < '{trace_id}')",
                started = cursor.started_at_unix_nano,
                trace_id = escape_sql(&cursor.trace_id),
            ));
        }
        sql.push_str(" ORDER BY started_at DESC, summary.trace_id DESC LIMIT ");
        sql.push_str(&page.limit.saturating_add(1).to_string());

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| {
            Ok(TraceSummary {
                trace_id: row.get(0)?,
                service_name: row.get(1)?,
                root_name: row.get(2)?,
                span_count: row.get(3)?,
                error_count: row.get(4)?,
                duration_ms: row.get::<_, i64>(5)? as f64 / 1_000_000.0,
                started_at_unix_nano: row.get(6)?,
            })
        })?;
        let items = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(finish_page(items, page.limit, |item| TraceCursor {
            started_at_unix_nano: item.started_at_unix_nano,
            trace_id: item.trace_id.clone(),
        }))
    }

    pub fn services(&self, threshold_unix_nano: Option<i64>) -> Result<Vec<String>> {
        let conn = self.reader();
        let mut sql = String::from("SELECT service_name FROM (");
        sql.push_str("SELECT DISTINCT service_name FROM spans");
        if let Some(threshold) = threshold_unix_nano {
            sql.push_str(&format!(" WHERE end_time_unix_nano >= {threshold}"));
        }
        sql.push_str(" UNION SELECT DISTINCT service_name FROM logs");
        if let Some(threshold) = threshold_unix_nano {
            sql.push_str(&format!(" WHERE timestamp_unix_nano >= {threshold}"));
        }
        sql.push_str(" UNION SELECT DISTINCT service_name FROM metrics");
        if let Some(threshold) = threshold_unix_nano {
            sql.push_str(&format!(" WHERE timestamp_unix_nano >= {threshold}"));
        }
        sql.push_str(") WHERE service_name != '' ORDER BY service_name");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(rows)
    }

    pub fn counts(
        &self,
        threshold_unix_nano: Option<i64>,
    ) -> Result<(usize, usize, usize, usize, usize)> {
        let conn = self.reader();
        let trace_count: usize = conn.query_row(
            &format!(
                "SELECT COUNT(DISTINCT trace_id) FROM spans{}",
                threshold_clause("end_time_unix_nano", threshold_unix_nano)
            ),
            [],
            |row| row.get(0),
        )?;
        let error_span_count: usize = conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM spans WHERE status_code NOT IN ('STATUS_CODE_UNSET', 'STATUS_CODE_OK'){}",
                and_threshold_clause("end_time_unix_nano", threshold_unix_nano)
            ),
            [],
            |row| row.get(0),
        )?;
        let log_count: usize = conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM logs{}",
                threshold_clause("timestamp_unix_nano", threshold_unix_nano)
            ),
            [],
            |row| row.get(0),
        )?;
        let metric_count: usize = conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM metrics{}",
                threshold_clause("timestamp_unix_nano", threshold_unix_nano)
            ),
            [],
            |row| row.get(0),
        )?;
        let llm_count: usize = conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM llm_spans INNER JOIN spans ON spans.trace_id = llm_spans.trace_id AND spans.span_id = llm_spans.span_id{}",
                threshold_clause("spans.end_time_unix_nano", threshold_unix_nano)
            ),
            [],
            |row| row.get(0),
        )?;
        Ok((
            trace_count,
            error_span_count,
            log_count,
            metric_count,
            llm_count,
        ))
    }

    pub fn recent_traces(
        &self,
        service_filter: Option<&str>,
        errors_only: bool,
        limit: usize,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<TraceSummary>> {
        Ok(self
            .recent_traces_page(
                service_filter,
                errors_only,
                &PageRequest::first(limit),
                threshold_unix_nano,
                search_query,
            )?
            .items)
    }

    /// Follow the actual root, independently of list paging, search and error filters.
    pub(crate) fn matching_trace(
        &self,
        root: &SpanDetail,
        position: crate::compare::Position<'_>,
    ) -> Result<Option<String>> {
        use crate::compare::Position;
        use rusqlite::OptionalExtension;
        // Use (time, id) so requests with the same start time can still be visited.
        let lower = if matches!(position, Position::Previous) {
            i64::MIN
        } else {
            root.start_time_unix_nano
        };
        let (op, order, start, id) = match position {
            Position::Previous => (
                "<",
                "DESC",
                root.start_time_unix_nano,
                root.trace_id.as_str(),
            ),
            Position::Latest => ("<=", "DESC", i64::MAX, ""),
            Position::Older(s) => ("<", "DESC", s.start_time_unix_nano, s.trace_id.as_str()),
            Position::Newer(s) => (">", "ASC", s.start_time_unix_nano, s.trace_id.as_str()),
        };
        let sql = format!(
            "SELECT trace_id FROM spans
             WHERE service_name = ?1 AND span_name = ?2 AND parent_span_id = ''
               AND start_time_unix_nano > ?3 AND trace_id != ?4
               AND (start_time_unix_nano, trace_id) {op} (?5, ?6)
             ORDER BY start_time_unix_nano {order}, trace_id {order} LIMIT 1"
        );
        self.reader()
            .query_row(
                &sql,
                rusqlite::params![
                    root.service_name,
                    root.span_name,
                    lower,
                    root.trace_id,
                    start,
                    id
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    /// Reuse one indexed statement on a single reader for the recent page.
    /// Don't hydrate events, links, resources or LLM prompt/output projections.
    pub(crate) fn findings(
        &self,
        traces: &[TraceSummary],
        rules: &crate::findings::Rules,
    ) -> Result<Vec<crate::findings::Finding>> {
        let mut remaining = 10_000usize;
        let mut bytes = 16 * 1024 * 1024usize;
        let mut requests = Vec::new();
        {
            let conn = self.reader();
            let mut stmt = conn.prepare(
                "SELECT span_id, parent_span_id, service_name, span_name, span_kind,
                    status_code, start_time_unix_nano, end_time_unix_nano, duration_ms, attributes_json
                 FROM spans WHERE trace_id = ?1 LIMIT ?2"
            )?;
            'scan: for trace in traces.iter().take(500) {
                let count = trace.span_count as usize;
                if count > remaining {
                    continue;
                }
                let mut rows = stmt.query(rusqlite::params![trace.trace_id, count + 1])?;
                let mut spans = Vec::with_capacity(count);
                while let Some(row) = rows.next()? {
                    let raw = row.get_ref(9)?.as_str()?;
                    let size = raw.len()
                        + row.get_ref(2)?.as_str()?.len()
                        + row.get_ref(3)?.as_str()?.len();
                    if size > bytes {
                        break 'scan;
                    }
                    bytes -= size;
                    spans.push(SpanDetail {
                        trace_id: trace.trace_id.clone(),
                        span_id: row.get(0)?,
                        parent_span_id: row.get(1)?,
                        service_name: row.get(2)?,
                        span_name: row.get(3)?,
                        span_kind: row.get(4)?,
                        status_code: row.get(5)?,
                        start_time_unix_nano: row.get(6)?,
                        end_time_unix_nano: row.get(7)?,
                        duration_ms: row.get(8)?,
                        attributes: serde_json::from_str(raw).unwrap_or_default(),
                        resource_attributes: Default::default(),
                        events: Vec::new(),
                        links: Vec::new(),
                        llm: None,
                    });
                }
                remaining -= count;
                // Late arrivals are picked up on the next snapshot, never as a partial group.
                if spans.len() == count {
                    requests.push(spans);
                }
            }
        }
        Ok(crate::findings::detect(&requests, rules))
    }

    pub fn trace_detail(&self, trace_id: &str) -> Result<Vec<SpanDetail>> {
        Self::read_trace(&self.reader(), trace_id)
    }

    pub(crate) fn agent_run(&self, trace_id: &str) -> Result<crate::domain::run::Run> {
        // Visit each relation once, even when many calls share a session.
        // UNION also breaks cycles between a session, a tool and its caller.
        let conn = self.reader();
        let tx = conn.unchecked_transaction()?;
        let mut connected = tx.prepare(
            "WITH RECURSIVE connected(kind, id) AS (
                SELECT 'trace', ?1
                UNION
                SELECT 'key', relation FROM connected JOIN run_keys ON trace_id=id WHERE kind='trace'
                UNION
                SELECT 'trace', trace_id FROM connected JOIN run_keys ON relation=id WHERE kind='key'
            ) SELECT id FROM connected WHERE kind='trace'"
        )?;
        let traces = connected
            .query_map([trace_id], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(connected);
        let mut spans = Vec::new();
        for trace in &traces {
            spans.extend(Self::read_trace(&tx, trace)?);
        }
        tx.commit()?;
        Ok(crate::domain::run::project(spans))
    }

    fn read_trace(conn: &rusqlite::Connection, trace_id: &str) -> Result<Vec<SpanDetail>> {
        let mut events_by_span = Self::span_events_by_trace(conn, trace_id)?;
        let mut links_by_span = Self::span_links_by_trace(conn, trace_id)?;
        let mut stmt = conn.prepare(
            r#"
            SELECT
                trace_id, span_id, parent_span_id, service_name, span_name, span_kind,
                status_code, start_time_unix_nano, end_time_unix_nano, duration_ms,
                resource_attributes_json, attributes_json, llm_json
            FROM spans
            WHERE trace_id = ?1
            ORDER BY start_time_unix_nano ASC, span_id ASC
            "#,
        )?;
        let rows = stmt.query_map([trace_id], |row| {
            let span_id: String = row.get(1)?;
            let resource_attributes_json: String = row.get(10)?;
            let attributes_json: String = row.get(11)?;
            let llm_json: Option<String> = row.get(12)?;
            Ok(SpanDetail {
                trace_id: row.get(0)?,
                parent_span_id: row.get(2)?,
                service_name: row.get(3)?,
                span_name: row.get(4)?,
                span_kind: row.get(5)?,
                status_code: row.get(6)?,
                start_time_unix_nano: row.get(7)?,
                end_time_unix_nano: row.get(8)?,
                duration_ms: row.get(9)?,
                resource_attributes: serde_json::from_str(&resource_attributes_json)
                    .unwrap_or_default(),
                attributes: serde_json::from_str(&attributes_json).unwrap_or_default(),
                events: events_by_span.remove(&span_id).unwrap_or_default(),
                links: links_by_span.remove(&span_id).unwrap_or_default(),
                span_id,
                llm: llm_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .unwrap_or_default(),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn recent_logs(
        &self,
        service_filter: Option<&str>,
        limit: usize,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
        log_filters: &LogFilters,
    ) -> Result<Vec<LogSummary>> {
        Ok(self
            .recent_logs_page(
                service_filter,
                &PageRequest::first(limit),
                threshold_unix_nano,
                search_query,
                log_filters,
            )?
            .items)
    }

    pub fn recent_logs_page(
        &self,
        service_filter: Option<&str>,
        page: &PageRequest<LogCursor>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
        log_filters: &LogFilters,
    ) -> Result<Page<LogSummary, LogCursor>> {
        let conn = self.reader();
        let mut sql = String::from(
            "SELECT id, service_name, timestamp_unix_nano, severity, body, trace_id, span_id, resource_attributes_json, attributes_json FROM logs",
        );
        let mut where_clauses = Vec::new();
        if let Some(service) = service_filter {
            where_clauses.push(format!("service_name = '{}'", escape_sql(service)));
        }
        if let Some(threshold) = threshold_unix_nano {
            where_clauses.push(format!("timestamp_unix_nano >= {threshold}"));
        }
        if let Some(query) = search_query.filter(|query| !query.is_empty()) {
            let pattern = like_pattern(query);
            where_clauses.push(format!(
                "(service_name LIKE '{pattern}' ESCAPE '\\' OR severity LIKE '{pattern}' ESCAPE '\\' OR body LIKE '{pattern}' ESCAPE '\\' OR trace_id LIKE '{pattern}' ESCAPE '\\' OR span_id LIKE '{pattern}' ESCAPE '\\' OR attributes_json LIKE '{pattern}' ESCAPE '\\' OR resource_attributes_json LIKE '{pattern}' ESCAPE '\\')"
            ));
        }
        if let Some(clause) = log_severity_clause(log_filters.severity) {
            where_clauses.push(clause);
        }
        if let Some(clause) = log_correlation_clause(log_filters.correlation) {
            where_clauses.push(clause);
        }
        if let Some(query) = log_filters
            .search_query
            .as_deref()
            .filter(|query| !query.is_empty())
        {
            let pattern = like_pattern(query);
            where_clauses.push(format!(
                "(body LIKE '{pattern}' ESCAPE '\\' OR severity LIKE '{pattern}' ESCAPE '\\' OR trace_id LIKE '{pattern}' ESCAPE '\\' OR span_id LIKE '{pattern}' ESCAPE '\\' OR attributes_json LIKE '{pattern}' ESCAPE '\\' OR resource_attributes_json LIKE '{pattern}' ESCAPE '\\')"
            ));
        }
        if let Some(trace_id) = log_filters.pinned_trace_id.as_deref() {
            where_clauses.push(format!("trace_id = '{}'", escape_sql(trace_id)));
        }
        if let Some(span_id) = log_filters.pinned_span_id.as_deref() {
            where_clauses.push(format!("span_id = '{}'", escape_sql(span_id)));
        }
        if let Some(cursor) = &page.cursor {
            where_clauses.push(format!(
                "(timestamp_unix_nano < {timestamp} OR (timestamp_unix_nano = {timestamp} AND id < {row_id}))",
                timestamp = cursor.timestamp_unix_nano,
                row_id = cursor.row_id,
            ));
        }
        if !where_clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY timestamp_unix_nano DESC, id DESC LIMIT ");
        sql.push_str(&page.limit.saturating_add(1).to_string());

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| {
            let resource_attributes_json: String = row.get(7)?;
            let attributes_json: String = row.get(8)?;
            Ok((
                row.get::<_, i64>(0)?,
                LogSummary {
                    service_name: row.get(1)?,
                    timestamp_unix_nano: row.get(2)?,
                    severity: row.get(3)?,
                    body: row.get(4)?,
                    trace_id: row.get(5)?,
                    span_id: row.get(6)?,
                    resource_attributes: serde_json::from_str(&resource_attributes_json)
                        .unwrap_or_default(),
                    attributes: serde_json::from_str(&attributes_json).unwrap_or_default(),
                },
            ))
        })?;
        let items = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(finish_page(items, page.limit, |(row_id, item)| LogCursor {
            timestamp_unix_nano: item.timestamp_unix_nano,
            row_id: *row_id,
        })
        .map_items(|(_, item)| item))
    }

    pub fn recent_metrics(
        &self,
        service_filter: Option<&str>,
        limit: usize,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Vec<MetricSummary>> {
        Ok(self
            .recent_metrics_page(
                service_filter,
                &PageRequest::first(limit),
                threshold_unix_nano,
                search_query,
            )?
            .items)
    }

    pub fn recent_metrics_page(
        &self,
        service_filter: Option<&str>,
        page: &PageRequest<MetricCursor>,
        threshold_unix_nano: Option<i64>,
        search_query: Option<&str>,
    ) -> Result<Page<MetricSummary, MetricCursor>> {
        let conn = self.reader();
        let mut sql = String::from(
            r#"
            SELECT id, service_name, metric_name, instrument_kind, timestamp_unix_nano, value, summary
            FROM metrics
            "#,
        );
        let mut where_clauses = Vec::new();
        if let Some(service) = service_filter {
            where_clauses.push(format!("service_name = '{}'", escape_sql(service)));
        }
        if let Some(threshold) = threshold_unix_nano {
            where_clauses.push(format!("timestamp_unix_nano >= {threshold}"));
        }
        if let Some(query) = search_query.filter(|query| !query.is_empty()) {
            let pattern = like_pattern(query);
            where_clauses.push(format!(
                "(service_name LIKE '{pattern}' ESCAPE '\\' OR metric_name LIKE '{pattern}' ESCAPE '\\' OR instrument_kind LIKE '{pattern}' ESCAPE '\\' OR summary LIKE '{pattern}' ESCAPE '\\' OR attributes_json LIKE '{pattern}' ESCAPE '\\' OR resource_attributes_json LIKE '{pattern}' ESCAPE '\\')"
            ));
        }
        if let Some(cursor) = &page.cursor {
            where_clauses.push(format!(
                "(timestamp_unix_nano < {timestamp} OR (timestamp_unix_nano = {timestamp} AND id < {row_id}))",
                timestamp = cursor.timestamp_unix_nano,
                row_id = cursor.row_id,
            ));
        }
        if !where_clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY timestamp_unix_nano DESC, id DESC LIMIT ");
        sql.push_str(&page.limit.saturating_add(1).to_string());

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                MetricSummary {
                    service_name: row.get(1)?,
                    metric_name: row.get(2)?,
                    instrument_kind: row.get(3)?,
                    timestamp_unix_nano: row.get(4)?,
                    value: row.get(5)?,
                    summary: row.get(6)?,
                },
            ))
        })?;
        let items = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(
            finish_page(items, page.limit, |(row_id, item)| MetricCursor {
                timestamp_unix_nano: item.timestamp_unix_nano,
                row_id: *row_id,
            })
            .map_items(|(_, item)| item),
        )
    }

    fn span_events_by_trace(
        conn: &rusqlite::Connection,
        trace_id: &str,
    ) -> Result<HashMap<String, Vec<SpanEventDetail>>> {
        let mut stmt = conn.prepare(
            r#"
            SELECT span_id, name, timestamp_unix_nano, attributes_json
            FROM span_events
            WHERE trace_id = ?1
            ORDER BY timestamp_unix_nano ASC
            "#,
        )?;
        let rows = stmt.query_map([trace_id], |row| {
            let attributes_json: String = row.get(3)?;
            Ok((
                row.get::<_, String>(0)?,
                SpanEventDetail {
                    name: row.get(1)?,
                    timestamp_unix_nano: row.get(2)?,
                    attributes: serde_json::from_str(&attributes_json).unwrap_or_default(),
                },
            ))
        })?;

        let mut by_span = HashMap::new();
        for row in rows {
            let (span_id, event) = row?;
            by_span.entry(span_id).or_insert_with(Vec::new).push(event);
        }

        Ok(by_span)
    }

    fn span_links_by_trace(
        conn: &rusqlite::Connection,
        trace_id: &str,
    ) -> Result<HashMap<String, Vec<SpanLinkDetail>>> {
        let mut stmt = conn.prepare(
            r#"
            SELECT span_id, linked_trace_id, linked_span_id, trace_state, attributes_json
            FROM span_links
            WHERE trace_id = ?1
            ORDER BY id ASC
            "#,
        )?;
        let rows = stmt.query_map([trace_id], |row| {
            let attributes_json: String = row.get(4)?;
            Ok((
                row.get::<_, String>(0)?,
                SpanLinkDetail {
                    trace_id: row.get(1)?,
                    span_id: row.get(2)?,
                    trace_state: row.get(3)?,
                    attributes: serde_json::from_str(&attributes_json).unwrap_or_default(),
                },
            ))
        })?;

        let mut by_span = HashMap::new();
        for row in rows {
            let (span_id, link) = row?;
            by_span.entry(span_id).or_insert_with(Vec::new).push(link);
        }

        Ok(by_span)
    }
}

fn finish_page<T, C, F>(mut items: Vec<T>, limit: usize, cursor_for: F) -> Page<T, C>
where
    F: Fn(&T) -> C,
{
    let has_more = items.len() > limit;
    if has_more {
        items.truncate(limit);
    }
    let next_cursor = has_more.then(|| items.last().map(&cursor_for)).flatten();

    Page { items, next_cursor }
}

impl<T, C> Page<T, C> {
    fn map_items<U, F>(self, map: F) -> Page<U, C>
    where
        F: Fn(T) -> U,
    {
        Page {
            items: self.items.into_iter().map(map).collect(),
            next_cursor: self.next_cursor,
        }
    }
}

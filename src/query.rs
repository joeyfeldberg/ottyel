use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        DashboardSnapshot, LlmModelComparison, LlmRollup, LlmSessionSummary, LlmTopCall,
        OverviewStats,
    },
    store::Store,
};

#[derive(Debug, Clone)]
pub struct QueryService {
    store: Store,
    page_size: usize,
}

#[derive(Debug, Clone)]
pub struct Page<T, C> {
    pub items: Vec<T>,
    pub next_cursor: Option<C>,
}

#[derive(Debug, Clone)]
pub struct PageRequest<C> {
    pub limit: usize,
    pub cursor: Option<C>,
}

impl<C> PageRequest<C> {
    pub fn first(limit: usize) -> Self {
        Self {
            limit,
            cursor: None,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct TraceCursor {
    pub started_at_unix_nano: i64,
    pub trace_id: String,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct LogCursor {
    pub timestamp_unix_nano: i64,
    pub row_id: i64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetricCursor {
    pub timestamp_unix_nano: i64,
    pub row_id: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LlmCursor {
    pub started_at_unix_nano: i64,
    pub span_id: String,
    // Older MCP cursors ended at span_id. An empty final key skips that entire tie.
    #[serde(default)]
    pub trace_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryFilters {
    pub service: Option<String>,
    pub errors_only: bool,
    pub time_window: TimeWindow,
    pub search_query: Option<String>,
    pub log_filters: LogFilters,
}

impl Default for QueryFilters {
    fn default() -> Self {
        Self {
            service: None,
            errors_only: false,
            time_window: TimeWindow::TwentyFourHours,
            search_query: None,
            log_filters: LogFilters::default(),
        }
    }
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct LogFilters {
    pub severity: LogSeverityFilter,
    pub correlation: LogCorrelationFilter,
    pub search_query: Option<String>,
    pub pinned_trace_id: Option<String>,
    pub pinned_span_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Default)]
pub enum LogSeverityFilter {
    #[default]
    All,
    Error,
    Warn,
    Info,
    Debug,
}

impl LogSeverityFilter {
    pub const ALL: [Self; 5] = [Self::All, Self::Error, Self::Warn, Self::Info, Self::Debug];

    pub fn label(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug+trace",
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Default)]
pub enum LogCorrelationFilter {
    #[default]
    All,
    TraceLinked,
    SpanLinked,
    Uncorrelated,
}

impl LogCorrelationFilter {
    pub const ALL: [Self; 4] = [
        Self::All,
        Self::TraceLinked,
        Self::SpanLinked,
        Self::Uncorrelated,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::TraceLinked => "trace-linked",
            Self::SpanLinked => "span-linked",
            Self::Uncorrelated => "uncorrelated",
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum TimeWindow {
    #[serde(rename = "15m")]
    FifteenMinutes,
    #[serde(rename = "1h")]
    OneHour,
    #[serde(rename = "6h")]
    SixHours,
    #[serde(rename = "24h")]
    TwentyFourHours,
}

impl TimeWindow {
    pub const ALL: [Self; 4] = [
        Self::FifteenMinutes,
        Self::OneHour,
        Self::SixHours,
        Self::TwentyFourHours,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::FifteenMinutes => "15m",
            Self::OneHour => "1h",
            Self::SixHours => "6h",
            Self::TwentyFourHours => "24h",
        }
    }

    pub fn threshold_unix_nano(self) -> Option<i64> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as i64;
        let nanos = match self {
            Self::FifteenMinutes => Some(15 * 60 * 1_000_000_000_i64),
            Self::OneHour => Some(60 * 60 * 1_000_000_000_i64),
            Self::SixHours => Some(6 * 60 * 60 * 1_000_000_000_i64),
            Self::TwentyFourHours => Some(24 * 60 * 60 * 1_000_000_000_i64),
        }?;
        Some(now.saturating_sub(nanos))
    }
}

impl QueryService {
    pub fn new(store: Store, page_size: usize) -> Self {
        Self { store, page_size }
    }

    pub(crate) fn terminal_snapshot(
        &self,
        filters: &QueryFilters,
        rules: &crate::findings::Rules,
    ) -> Result<(DashboardSnapshot, Vec<crate::findings::Finding>)> {
        let snapshot = self.snapshot(filters)?;
        let findings = self.store.findings(&snapshot.traces, rules)?;
        Ok((snapshot, findings))
    }

    pub fn snapshot(&self, filters: &QueryFilters) -> Result<DashboardSnapshot> {
        let threshold = filters.time_window.threshold_unix_nano();
        let services = self.store.services(threshold)?;
        let (trace_count, error_span_count, log_count, metric_count, llm_count) =
            self.store.counts(threshold)?;
        let traces = self
            .store
            .recent_traces_page(
                filters.service.as_deref(),
                filters.errors_only,
                &PageRequest::first(self.page_size),
                threshold,
                filters.search_query.as_deref(),
            )?
            .items;
        let logs = self
            .store
            .recent_logs_page(
                filters.service.as_deref(),
                &PageRequest::first(self.page_size),
                threshold,
                filters.search_query.as_deref(),
                &filters.log_filters,
            )?
            .items;
        let metrics = self
            .store
            .recent_metrics_page(
                filters.service.as_deref(),
                &PageRequest::first(self.page_size),
                threshold,
                filters.search_query.as_deref(),
            )?
            .items;
        let llm = self
            .store
            .recent_llm_page(
                filters.service.as_deref(),
                &PageRequest::first(self.page_size),
                threshold,
                filters.search_query.as_deref(),
            )?
            .items;
        let llm_rollups = self.store.llm_rollups(
            filters.service.as_deref(),
            threshold,
            filters.search_query.as_deref(),
        )?;
        let llm_sessions = self.store.llm_sessions(
            filters.service.as_deref(),
            threshold,
            filters.search_query.as_deref(),
        )?;
        let llm_model_comparisons = self.store.llm_model_comparisons(
            filters.service.as_deref(),
            threshold,
            filters.search_query.as_deref(),
        )?;
        let llm_top_calls = self.store.llm_top_calls(
            filters.service.as_deref(),
            threshold,
            filters.search_query.as_deref(),
        )?;

        Ok(DashboardSnapshot {
            overview: OverviewStats {
                service_count: services.len(),
                trace_count,
                error_span_count,
                log_count,
                metric_count,
                llm_count,
            },
            services,
            traces,
            selected_trace: Vec::new(),
            logs,
            metrics,
            llm,
            llm_rollups,
            llm_sessions,
            llm_model_comparisons,
            llm_top_calls,
            selected_llm_timeline: Vec::new(),
        })
    }

    pub fn traces_page(
        &self,
        filters: &QueryFilters,
        page: &PageRequest<TraceCursor>,
    ) -> Result<Page<crate::domain::TraceSummary, TraceCursor>> {
        let threshold = filters.time_window.threshold_unix_nano();
        self.store.recent_traces_page(
            filters.service.as_deref(),
            filters.errors_only,
            page,
            threshold,
            filters.search_query.as_deref(),
        )
    }

    pub fn page_size(&self) -> usize {
        self.page_size
    }

    pub fn logs_page(
        &self,
        filters: &QueryFilters,
        page: &PageRequest<LogCursor>,
    ) -> Result<Page<crate::domain::LogSummary, LogCursor>> {
        let threshold = filters.time_window.threshold_unix_nano();
        self.store.recent_logs_page(
            filters.service.as_deref(),
            page,
            threshold,
            filters.search_query.as_deref(),
            &filters.log_filters,
        )
    }

    pub fn metrics_page(
        &self,
        filters: &QueryFilters,
        page: &PageRequest<MetricCursor>,
    ) -> Result<Page<crate::domain::MetricSummary, MetricCursor>> {
        let threshold = filters.time_window.threshold_unix_nano();
        self.store.recent_metrics_page(
            filters.service.as_deref(),
            page,
            threshold,
            filters.search_query.as_deref(),
        )
    }

    pub fn llm_page(
        &self,
        filters: &QueryFilters,
        page: &PageRequest<LlmCursor>,
    ) -> Result<Page<crate::domain::LlmSummary, LlmCursor>> {
        let threshold = filters.time_window.threshold_unix_nano();
        self.store.recent_llm_page(
            filters.service.as_deref(),
            page,
            threshold,
            filters.search_query.as_deref(),
        )
    }

    pub(crate) fn comparison(
        &self,
        request: &crate::compare::Request,
    ) -> Result<crate::compare::Report> {
        use crate::compare::{Position, Request};
        let load = |id: &str| -> Result<Vec<crate::domain::SpanDetail>> {
            let spans = self.trace_detail(id)?;
            anyhow::ensure!(
                !spans.is_empty(),
                "This trace expired. Press Esc and select another request."
            );
            Ok(spans)
        };
        fn root(spans: &[crate::domain::SpanDetail]) -> Result<&crate::domain::SpanDetail> {
            let mut roots = spans.iter().filter(|s| s.parent_span_id.is_empty());
            roots.next().filter(|_|roots.next().is_none()).ok_or_else(||anyhow::anyhow!(
                "Incomplete trace. To compare manually, press Esc, pin another request and choose this one."
            ))
        }
        let (a, b) = match request {
            Request::Previous(id) => {
                let selected = load(id)?;
                let earlier = self.store.matching_trace(root(&selected)?,Position::Previous)?
                    .ok_or_else(||anyhow::anyhow!("No earlier request matches this one. Go back, click Pin, then Follow to wait for the next request."))?;
                (load(&earlier)?, selected)
            }
            Request::Follow(id) => {
                let baseline = load(id)?;
                let latest = self
                    .store
                    .matching_trace(root(&baseline)?, Position::Latest)?;
                (
                    baseline,
                    latest.as_deref().map(load).transpose()?.unwrap_or_default(),
                )
            }
            Request::Pair { baseline, selected } => (load(baseline)?, load(selected)?),
        };
        let mut report = crate::compare::compare(&a, &b);
        if !matches!(request, Request::Previous(_))
            && let (Ok(base), Ok(current)) = (root(&a), root(&b))
        {
            report.older = self.store.matching_trace(base, Position::Older(current))?;
            if matches!(request, Request::Pair { .. }) {
                report.newer = self.store.matching_trace(base, Position::Newer(current))?;
            }
        }
        Ok(report)
    }

    pub fn trace_detail(&self, trace_id: &str) -> Result<Vec<crate::domain::SpanDetail>> {
        self.store.trace_detail(trace_id)
    }

    pub(crate) fn agent_run(&self, trace_id: &str) -> Result<crate::domain::run::Run> {
        self.store.agent_run(trace_id)
    }

    pub fn llm_timeline(
        &self,
        trace_id: &str,
        span_id: &str,
    ) -> Result<Vec<crate::domain::LlmTimelineItem>> {
        self.store.llm_timeline(trace_id, span_id)
    }

    pub fn llm_rollups(&self, filters: &QueryFilters) -> Result<Vec<LlmRollup>> {
        self.store.llm_rollups(
            filters.service.as_deref(),
            filters.time_window.threshold_unix_nano(),
            filters.search_query.as_deref(),
        )
    }

    pub fn llm_sessions(&self, filters: &QueryFilters) -> Result<Vec<LlmSessionSummary>> {
        self.store.llm_sessions(
            filters.service.as_deref(),
            filters.time_window.threshold_unix_nano(),
            filters.search_query.as_deref(),
        )
    }

    pub fn llm_model_comparisons(&self, filters: &QueryFilters) -> Result<Vec<LlmModelComparison>> {
        self.store.llm_model_comparisons(
            filters.service.as_deref(),
            filters.time_window.threshold_unix_nano(),
            filters.search_query.as_deref(),
        )
    }

    pub fn llm_top_calls(&self, filters: &QueryFilters) -> Result<Vec<LlmTopCall>> {
        self.store.llm_top_calls(
            filters.service.as_deref(),
            filters.time_window.threshold_unix_nano(),
            filters.search_query.as_deref(),
        )
    }
}

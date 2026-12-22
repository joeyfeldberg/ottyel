use std::{collections::HashSet, time::Duration};

use ratatui::prelude::Color;
use serde::{Deserialize, Serialize};

use crate::{
    config::Theme,
    query::{LogCorrelationFilter, LogSeverityFilter, TimeWindow},
};

#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub background: Color,
    pub foreground: Color,
    pub accent: Color,
    pub muted: Color,
    pub warning: Color,
    pub success: Color,
    pub error: Color,
    /// Raised background for the header and footer bars.
    pub surface: Color,
    /// Background of the selected row.
    pub selection: Color,
    /// Border of unfocused panels.
    pub border: Color,
}

impl Palette {
    pub fn from_theme(theme: Theme) -> Self {
        match theme {
            Theme::Ember => Self {
                background: Color::Rgb(16, 12, 10),
                foreground: Color::Rgb(245, 226, 208),
                accent: Color::Rgb(255, 126, 56),
                muted: Color::Rgb(139, 116, 98),
                warning: Color::Rgb(255, 210, 74),
                success: Color::Rgb(92, 214, 154),
                error: Color::Rgb(255, 99, 88),
                surface: Color::Rgb(31, 24, 20),
                selection: Color::Rgb(62, 40, 27),
                border: Color::Rgb(74, 58, 47),
            },
            Theme::Tidal => Self {
                background: Color::Rgb(10, 18, 24),
                foreground: Color::Rgb(220, 240, 245),
                accent: Color::Rgb(39, 196, 245),
                muted: Color::Rgb(108, 141, 153),
                warning: Color::Rgb(255, 192, 92),
                success: Color::Rgb(100, 230, 190),
                error: Color::Rgb(255, 107, 107),
                surface: Color::Rgb(17, 30, 39),
                selection: Color::Rgb(21, 57, 76),
                border: Color::Rgb(44, 68, 80),
            },
            Theme::Grove => Self {
                background: Color::Rgb(11, 18, 13),
                foreground: Color::Rgb(229, 240, 212),
                accent: Color::Rgb(112, 204, 92),
                muted: Color::Rgb(102, 132, 98),
                warning: Color::Rgb(245, 194, 74),
                success: Color::Rgb(108, 224, 178),
                error: Color::Rgb(240, 110, 100),
                surface: Color::Rgb(20, 31, 23),
                selection: Color::Rgb(34, 62, 37),
                border: Color::Rgb(49, 71, 51),
            },
            Theme::Paper => Self {
                background: Color::Rgb(244, 236, 224),
                foreground: Color::Rgb(48, 38, 30),
                accent: Color::Rgb(184, 96, 46),
                muted: Color::Rgb(136, 118, 98),
                warning: Color::Rgb(184, 126, 28),
                success: Color::Rgb(54, 138, 92),
                error: Color::Rgb(184, 52, 40),
                surface: Color::Rgb(232, 221, 205),
                selection: Color::Rgb(222, 199, 174),
                border: Color::Rgb(198, 182, 162),
            },
            Theme::Neon => Self {
                background: Color::Rgb(8, 9, 18),
                foreground: Color::Rgb(225, 235, 255),
                accent: Color::Rgb(255, 94, 184),
                muted: Color::Rgb(109, 120, 155),
                warning: Color::Rgb(255, 202, 64),
                success: Color::Rgb(86, 240, 196),
                error: Color::Rgb(255, 84, 112),
                surface: Color::Rgb(18, 20, 37),
                selection: Color::Rgb(50, 24, 66),
                border: Color::Rgb(46, 50, 82),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum Tab {
    #[serde(rename = "overview")]
    Overview,
    #[serde(rename = "traces")]
    Traces,
    #[serde(rename = "logs")]
    Logs,
    #[serde(rename = "metrics")]
    Metrics,
    #[serde(rename = "llm")]
    Llm,
}

impl Tab {
    pub const ALL: [Self; 5] = [
        Self::Overview,
        Self::Traces,
        Self::Logs,
        Self::Metrics,
        Self::Llm,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Traces => "Traces",
            Self::Logs => "Logs",
            Self::Metrics => "Metrics",
            Self::Llm => "LLM",
        }
    }

    pub fn index(self) -> usize {
        Self::ALL
            .iter()
            .position(|tab| *tab == self)
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum LayoutPreset {
    #[serde(rename = "balanced")]
    Balanced,
    #[serde(rename = "primary")]
    PrimaryFocus,
    #[serde(rename = "detail")]
    DetailFocus,
    #[serde(rename = "custom")]
    Custom,
}

impl LayoutPreset {
    pub const ALL: [Self; 3] = [Self::Balanced, Self::PrimaryFocus, Self::DetailFocus];

    pub fn label(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::PrimaryFocus => "primary",
            Self::DetailFocus => "detail",
            Self::Custom => "custom",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ComparisonView {
    pub request: crate::compare::Request,
    pub result: Option<std::sync::Arc<Result<crate::compare::Report, String>>>,
    pub group: usize,
    pub call: Option<usize>,
    pub revealed: bool,
    pub scroll: u16,
}

impl ComparisonView {
    pub fn new(request: crate::compare::Request) -> Self {
        Self {
            request,
            result: None,
            group: 0,
            call: None,
            revealed: false,
            scroll: 0,
        }
    }

    pub fn report(&self) -> Option<&crate::compare::Report> {
        self.result.as_deref()?.as_ref().ok()
    }

    pub fn current_group(&self) -> Option<&crate::compare::Group> {
        self.report()?.groups.get(self.group)
    }

    pub fn current_row(&self) -> Option<&crate::compare::Row> {
        let group = self.current_group()?;
        self.report()?
            .rows
            .get(group.rows.start + self.call.unwrap_or_default())
    }

    pub fn expand(&mut self) {
        if let Some(group) = self.current_group() {
            if group.rows.len() > 1 && self.call.is_none() {
                self.call = Some(0);
            } else {
                self.revealed = !self.revealed;
            }
            self.scroll = 0;
        }
    }

    pub fn back(&mut self) -> bool {
        if self.revealed {
            self.revealed = false;
            self.scroll = 0;
            true
        } else {
            self.call.take().is_some()
        }
    }

    pub fn update(&mut self, result: Result<crate::compare::Report, String>) {
        // A new neighbor in history must not disrupt a manual inspection.
        if !matches!((self.report(), &result), (Some(old), Ok(new))
            if old.a == new.a && old.b == new.b && old.rows == new.rows)
        {
            self.call = None;
            self.select(0);
        }
        self.result = Some(std::sync::Arc::new(result));
    }

    pub fn select(&mut self, index: usize) {
        if self.call.is_some() {
            self.call = Some(index);
        } else {
            self.group = index;
        }
        self.revealed = false;
        self.scroll = 0;
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct UiState {
    pub theme: Theme,
    pub active_tab: usize,
    pub layout_preset: LayoutPreset,
    pub trace_split_pct: u16,
    pub log_split_pct: u16,
    pub metric_split_pct: u16,
    pub llm_split_pct: u16,
    pub trace_view_mode: TraceViewMode,
    pub baseline: Option<crate::domain::TraceSummary>,
    pub(crate) findings: crate::findings::Findings,
    pub(crate) run: Option<super::run::View>,
    pub(crate) run_pin: Option<super::run::Pin>,
    pub(crate) comparison: Option<ComparisonView>,
    pub selected_trace: usize,
    pub trace_list_scroll: usize,
    pub trace_list_follow_selected: bool,
    pub selected_trace_span: usize,
    pub trace_tree_scroll: usize,
    pub trace_tree_follow_selected: bool,
    pub trace_detail_scroll: u16,
    pub collapsed_trace_spans: HashSet<String>,
    pub show_help: bool,
    pub show_context_help: bool,
    pub show_command_palette: bool,
    pub command_query: String,
    pub selected_command: usize,
    pub command_palette_scroll: usize,
    pub logs_focus: PaneFocus,
    pub selected_log: usize,
    pub log_feed_scroll: usize,
    pub log_feed_follow_selected: bool,
    pub log_detail_scroll: u16,
    pub metrics_focus: PaneFocus,
    pub selected_metric: usize,
    pub metric_feed_scroll: usize,
    pub metric_feed_follow_selected: bool,
    pub metric_detail_scroll: u16,
    pub llm_focus: LlmFocus,
    pub selected_llm: usize,
    pub llm_feed_scroll: usize,
    pub llm_feed_follow_selected: bool,
    pub llm_timeline_scroll: u16,
    pub llm_detail_scroll: u16,
    pub llm_expand_prompt: bool,
    pub llm_expand_output: bool,
    pub llm_sort_mode: LlmSortMode,
    pub service_filter_index: Option<usize>,
    pub errors_only: bool,
    pub trace_focus: TraceFocus,
    pub time_window: TimeWindow,
    pub search_query: String,
    pub search_mode: bool,
    pub log_search_query: String,
    pub log_search_mode: bool,
    pub log_severity_filter: LogSeverityFilter,
    pub log_correlation_filter: LogCorrelationFilter,
    pub log_pinned_trace_id: Option<String>,
    pub log_pinned_span_id: Option<String>,
    pub log_tail: bool,
    /// Receiver health for the header; `None` when no receiver runs in this process.
    pub ingest_health: Option<IngestHealthView>,
}

/// Receiver activity summarized for the header over the most recent sampling window.
#[derive(Debug, Clone, PartialEq)]
pub struct IngestHealthView {
    pub records_per_second: f64,
    /// Bucket upper bound for the window's 95th-percentile acknowledgement, if any request
    /// was accepted in a bounded bucket.
    pub recent_ack_p95: Option<Duration>,
    pub rejected_records: u64,
    pub failed_requests: u64,
    pub queued_records: usize,
    /// Failed retention units since the store opened; nonzero means the database may grow.
    pub retention_failures: u64,
    pub last_failure: Option<RecentIngestFailure>,
}

/// A failure recent enough to call out in the header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecentIngestFailure {
    /// For example `unavailable grpc/logs`.
    pub label: String,
    pub age: Duration,
}

impl Default for UiState {
    fn default() -> Self {
        Self {
            theme: Theme::Ember,
            active_tab: 0,
            layout_preset: LayoutPreset::Balanced,
            trace_split_pct: 62,
            log_split_pct: 58,
            metric_split_pct: 52,
            llm_split_pct: 55,
            trace_view_mode: TraceViewMode::List,
            baseline: None,
            findings: Default::default(),
            run: None,
            run_pin: None,
            comparison: None,
            selected_trace: 0,
            trace_list_scroll: 0,
            trace_list_follow_selected: true,
            selected_trace_span: 0,
            trace_tree_scroll: 0,
            trace_tree_follow_selected: true,
            trace_detail_scroll: 0,
            collapsed_trace_spans: HashSet::new(),
            show_help: false,
            show_context_help: false,
            show_command_palette: false,
            command_query: String::new(),
            selected_command: 0,
            command_palette_scroll: 0,
            logs_focus: PaneFocus::Primary,
            selected_log: 0,
            log_feed_scroll: 0,
            log_feed_follow_selected: true,
            log_detail_scroll: 0,
            metrics_focus: PaneFocus::Primary,
            selected_metric: 0,
            metric_feed_scroll: 0,
            metric_feed_follow_selected: true,
            metric_detail_scroll: 0,
            llm_focus: LlmFocus::Feed,
            selected_llm: 0,
            llm_feed_scroll: 0,
            llm_feed_follow_selected: true,
            llm_timeline_scroll: 0,
            llm_detail_scroll: 0,
            llm_expand_prompt: false,
            llm_expand_output: false,
            llm_sort_mode: LlmSortMode::Time,
            service_filter_index: None,
            errors_only: false,
            trace_focus: TraceFocus::TraceList,
            time_window: TimeWindow::TwentyFourHours,
            search_query: String::new(),
            search_mode: false,
            log_search_query: String::new(),
            log_search_mode: false,
            log_severity_filter: LogSeverityFilter::All,
            log_correlation_filter: LogCorrelationFilter::All,
            log_pinned_trace_id: None,
            log_pinned_span_id: None,
            log_tail: false,
            ingest_health: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TraceFocus {
    TraceList,
    TraceTree,
    TraceDetail,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TraceViewMode {
    List,
    Detail,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PaneFocus {
    Primary,
    Detail,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LlmFocus {
    Feed,
    Detail,
    Timeline,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LlmSortMode {
    Time,
    Tokens,
    Cost,
    Latency,
}

impl LlmSortMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::Tokens => "tokens",
            Self::Cost => "cost",
            Self::Latency => "latency",
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::Time => Self::Tokens,
            Self::Tokens => Self::Cost,
            Self::Cost => Self::Latency,
            Self::Latency => Self::Time,
        }
    }
}

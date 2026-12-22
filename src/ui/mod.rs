mod chrome;
pub(crate) mod comparison;
pub(crate) use state::ComparisonView;
mod details;
pub(crate) mod findings;
pub(crate) mod format;
pub(crate) mod geometry;
mod metrics;
mod overview;
mod panes;
pub(crate) mod run;
mod state;
pub(crate) mod style;
mod traces;

pub use metrics::metric_series_count;
pub use state::{
    IngestHealthView, LayoutPreset, LlmFocus, LlmSortMode, Palette, PaneFocus, RecentIngestFailure,
    Tab, TraceFocus, TraceViewMode, UiState,
};
pub(crate) use traces::{
    first_llm_trace_index, next_error_trace_index, parent_trace_index, previous_error_trace_index,
    root_trace_index, selected_trace_span_detail, selected_trace_tree_span, trace_action_at,
    trace_tree_hit, trace_tree_rows, trace_tree_total_lines, visible_trace_tree_len,
};

use ratatui::{Frame, layout::Rect, prelude::Style, widgets::Block};

use crate::domain::DashboardSnapshot;

pub use details::{RenderCache, sync_render_cache};

pub fn render(
    frame: &mut Frame<'_>,
    snapshot: &DashboardSnapshot,
    state: &UiState,
    cache: &RenderCache,
) {
    let palette = Palette::from_theme(state.theme);
    let root = frame.area();
    frame.render_widget(
        Block::default().style(Style::default().bg(palette.background)),
        root,
    );

    let [header, body, footer] = geometry::root_sections(root);
    chrome::render_header(frame, header, snapshot, state, palette);

    if state.run.is_some() {
        run::render(frame, body, state, palette);
        chrome::render_footer(frame, footer, state, palette);
        return;
    }
    match Tab::ALL[state.active_tab] {
        Tab::Overview => overview::render(frame, body, snapshot, &state.findings, palette),
        Tab::Traces => traces::render(frame, body, snapshot, state, &cache.detail, palette),
        Tab::Logs => panes::render_logs(frame, body, snapshot, state, &cache.detail, palette),
        Tab::Metrics => panes::render_metrics(frame, body, snapshot, state, &cache.detail, palette),
        Tab::Llm => panes::render_llm(
            frame,
            body,
            snapshot,
            state,
            &cache.detail,
            &cache.timeline,
            palette,
        ),
    }

    chrome::render_footer(frame, footer, state, palette);

    if state.show_command_palette {
        chrome::render_command_palette(frame, root, state, palette);
    } else if state.show_help {
        chrome::render_help_overlay(frame, root, state, palette);
    } else if state.show_context_help {
        chrome::render_context_help_overlay(frame, root, state, palette);
    }
}

pub fn sync_trace_tree_scroll(root: Rect, snapshot: &DashboardSnapshot, state: &mut UiState) {
    if Tab::ALL[state.active_tab] != Tab::Traces || state.trace_view_mode != TraceViewMode::Detail {
        return;
    }

    let viewport_height = geometry::trace_tree_viewport_height(geometry::trace_tree_area(
        geometry::body_area(root),
        state.trace_split_pct,
    ));
    let tree_rows = traces::trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let total_lines = traces::trace_tree_total_lines(&tree_rows, snapshot.traces.is_empty());
    if state.trace_tree_follow_selected {
        let selected_line = traces::trace_tree_selected_line(state, &tree_rows);
        state.trace_tree_scroll = geometry::trace_tree_scroll_offset(
            state.trace_tree_scroll,
            total_lines,
            selected_line,
            viewport_height,
        );
    } else {
        state.trace_tree_scroll =
            geometry::clamp_window_offset(state.trace_tree_scroll, total_lines, viewport_height);
    }
}

pub fn sync_detail_scroll(
    root: Rect,
    snapshot: &DashboardSnapshot,
    state: &mut UiState,
    cache: &RenderCache,
) {
    let body = geometry::body_area(root);
    if let Some(view) = &mut state.comparison {
        if state.active_tab == Tab::Traces.index() {
            comparison::sync_scroll(view, body, Palette::from_theme(state.theme));
        } else {
            view.revealed = false;
            view.scroll = 0;
        }
    }
    state.trace_list_scroll = geometry::clamp_window_offset(
        state.trace_list_scroll,
        snapshot.traces.len(),
        geometry::table_viewport_height(body),
    );
    if state.trace_list_follow_selected {
        state.trace_list_scroll = geometry::follow_selected_offset(
            state.trace_list_scroll,
            snapshot.traces.len(),
            state.selected_trace,
            geometry::table_viewport_height(body),
        );
    }
    let [log_feed, _] = geometry::log_sections(body, state.log_split_pct);
    state.log_feed_scroll = geometry::clamp_window_offset(
        state.log_feed_scroll,
        snapshot.logs.len(),
        geometry::table_viewport_height(log_feed),
    );
    if state.log_feed_follow_selected {
        state.log_feed_scroll = geometry::follow_selected_offset(
            state.log_feed_scroll,
            snapshot.logs.len(),
            state.selected_log,
            geometry::table_viewport_height(log_feed),
        );
    }
    let [metric_feed, metric_right] = geometry::metric_sections(body, state.metric_split_pct);
    let metric_series = metrics::metric_series_count(snapshot);
    state.metric_feed_scroll = geometry::clamp_window_offset(
        state.metric_feed_scroll,
        metric_series,
        geometry::table_viewport_height(metric_feed),
    );
    if state.metric_feed_follow_selected {
        state.metric_feed_scroll = geometry::follow_selected_offset(
            state.metric_feed_scroll,
            metric_series,
            state.selected_metric,
            geometry::table_viewport_height(metric_feed),
        );
    }
    let [llm_left, _] = geometry::llm_sections(body, state.llm_split_pct);
    let [_, _, llm_feed] = geometry::llm_left_sections(llm_left);
    state.llm_feed_scroll = geometry::clamp_window_offset(
        state.llm_feed_scroll,
        snapshot.llm.len(),
        geometry::table_viewport_height(llm_feed),
    );
    if state.llm_feed_follow_selected {
        state.llm_feed_scroll = geometry::follow_selected_offset(
            state.llm_feed_scroll,
            snapshot.llm.len(),
            state.selected_llm,
            geometry::table_viewport_height(llm_feed),
        );
    }

    let tab = Tab::ALL[state.active_tab];
    if tab != Tab::Traces || state.trace_view_mode != TraceViewMode::Detail {
        state.trace_detail_scroll = 0;
    }
    match tab {
        Tab::Traces if state.trace_view_mode == TraceViewMode::Detail => {
            let (trace_area, _) = findings::trace_areas(body, state);
            clamp_detail_scroll(
                &mut state.trace_detail_scroll,
                &cache.detail,
                geometry::trace_detail_area(trace_area, state.trace_split_pct),
            );
        }
        Tab::Logs => clamp_detail_scroll(
            &mut state.log_detail_scroll,
            &cache.detail,
            geometry::log_detail_area(body, state.log_split_pct),
        ),
        Tab::Metrics => clamp_detail_scroll(
            &mut state.metric_detail_scroll,
            &cache.detail,
            geometry::metric_right_sections(metric_right)[1],
        ),
        Tab::Llm => {
            let [call, timeline] =
                geometry::llm_detail_sections(geometry::llm_detail_area(body, state.llm_split_pct));
            clamp_detail_scroll(&mut state.llm_detail_scroll, &cache.detail, call);
            clamp_detail_scroll(&mut state.llm_timeline_scroll, &cache.timeline, timeline);
        }
        Tab::Traces | Tab::Overview => {}
    }
}

fn clamp_detail_scroll(scroll: &mut u16, paragraph: &ratatui::widgets::Paragraph<'_>, area: Rect) {
    if *scroll == 0 {
        return;
    }
    let width = geometry::detail_viewport_width(area) as u16;
    *scroll = geometry::clamp_scroll(
        *scroll,
        paragraph.line_count(width),
        geometry::detail_viewport_height(area),
    );
}

#[cfg(test)]
mod demo_screens;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod tests;

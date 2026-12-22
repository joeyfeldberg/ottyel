use crossterm::event::{KeyCode, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::Rect;

use crate::{
    commands::{self, PaletteAction},
    config::Theme,
    domain::DashboardSnapshot,
    query::{LogCorrelationFilter, LogFilters, LogSeverityFilter, QueryFilters, TimeWindow},
    ui::{LayoutPreset, LlmFocus, PaneFocus, Tab, TraceFocus, TraceViewMode, UiState},
};

const COMMAND_PALETTE_VISIBLE_ROWS: usize = 8;
const FAST_MOVE_STEP: isize = 5;
const FASTER_MOVE_STEP: isize = 20;
const LAYOUT_RESIZE_STEP: i16 = 5;
const LAYOUT_MIN_PCT: u16 = 30;
const LAYOUT_MAX_PCT: u16 = 70;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum InputOutcome {
    None,
    RefreshDetails,
    RefreshSnapshot,
    Quit,
}

pub(super) fn handle_key(
    code: KeyCode,
    modifiers: KeyModifiers,
    root: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    if state.show_command_palette {
        return handle_command_palette_key(code, modifiers, state, snapshot);
    }

    if state.show_help {
        return handle_help_key(code, state);
    }

    if state.log_search_mode {
        return handle_log_search_key(code, state);
    }

    if state.search_mode {
        return handle_search_key(code, state);
    }

    if state.run.is_some() {
        if code == KeyCode::Char('q')
            || (code == KeyCode::Char('c') && modifiers.contains(KeyModifiers::CONTROL))
        {
            return InputOutcome::Quit;
        }
        crate::ui::run::key(state, code, root);
        return InputOutcome::None;
    }
    if state.active_tab == Tab::Traces.index()
        && code == KeyCode::Char('R')
        && let Some(report) = state.comparison.as_ref().and_then(|v| v.report())
        && let Some(b) = &report.b
    {
        let mut view = crate::ui::run::View::new(b.id.clone());
        view.pair = Some(report.a.id.clone());
        state.run = Some(view);
        return InputOutcome::None;
    }
    let trace = match (Tab::ALL[state.active_tab], code) {
        (Tab::Llm, KeyCode::Enter | KeyCode::Char('R')) => {
            snapshot.llm.get(state.selected_llm).map(|s| &s.trace_id)
        }
        (Tab::Traces, KeyCode::Char('R')) if state.comparison.is_none() => snapshot
            .traces
            .get(state.selected_trace)
            .map(|t| &t.trace_id),
        _ => None,
    };
    if let Some(trace) = trace {
        state.run = Some(crate::ui::run::View::new(trace.clone()));
        return InputOutcome::None;
    }
    let move_step = movement_step(modifiers);

    if state.active_tab == Tab::Traces.index()
        && state.trace_view_mode == TraceViewMode::List
        && comparison_key(code, modifiers, state, snapshot)
    {
        return InputOutcome::None;
    }
    match code {
        KeyCode::Char(':') => {
            open_command_palette(state);
        }
        KeyCode::Char('p') if modifiers.contains(KeyModifiers::CONTROL) => {
            open_command_palette(state);
        }
        KeyCode::Char('/') => {
            state.search_mode = true;
        }
        KeyCode::Char('?') => {
            state.show_help = true;
        }
        KeyCode::Char('H') => {
            state.show_context_help = !state.show_context_help;
        }
        KeyCode::Char('g') => cycle_theme(state),
        KeyCode::Char('w') => cycle_layout_preset(state),
        KeyCode::Char('c') if modifiers.contains(KeyModifiers::CONTROL) => {
            return InputOutcome::Quit;
        }
        KeyCode::Char('=') | KeyCode::Char('+') => resize_active_layout(true, state),
        KeyCode::Char('-') => resize_active_layout(false, state),
        KeyCode::Char('x') if Tab::ALL[state.active_tab] == Tab::Logs => {
            state.log_search_mode = true;
        }
        KeyCode::Char('i')
            if Tab::ALL[state.active_tab] == Tab::Llm && state.llm_focus == LlmFocus::Detail =>
        {
            state.llm_expand_prompt = !state.llm_expand_prompt;
        }
        KeyCode::Char('o')
            if Tab::ALL[state.active_tab] == Tab::Llm && state.llm_focus == LlmFocus::Detail =>
        {
            state.llm_expand_output = !state.llm_expand_output;
        }
        KeyCode::Char('S')
            if Tab::ALL[state.active_tab] == Tab::Llm && state.llm_focus == LlmFocus::Feed =>
        {
            cycle_llm_sort(state);
            return InputOutcome::RefreshDetails;
        }
        KeyCode::Char('q') => return InputOutcome::Quit,
        KeyCode::Char('f') => {
            state.log_tail = !state.log_tail;
            if state.log_tail {
                state.selected_log = 0;
            }
        }
        KeyCode::Char('v') if Tab::ALL[state.active_tab] == Tab::Logs => {
            cycle_log_severity_filter(state);
            return InputOutcome::RefreshSnapshot;
        }
        KeyCode::Char('c') if Tab::ALL[state.active_tab] == Tab::Logs => {
            cycle_log_correlation_filter(state);
            return InputOutcome::RefreshSnapshot;
        }
        KeyCode::Char('u') if Tab::ALL[state.active_tab] == Tab::Logs => {
            if clear_log_pivot(state) {
                return InputOutcome::RefreshSnapshot;
            }
        }
        KeyCode::Tab => {
            state.active_tab = (state.active_tab + 1) % Tab::ALL.len();
        }
        KeyCode::BackTab => {
            state.active_tab = (state.active_tab + Tab::ALL.len() - 1) % Tab::ALL.len();
        }
        KeyCode::Enter if state.active_tab == Tab::Overview.index() => {
            return open_finding(state, snapshot);
        }
        KeyCode::Char('n' | 'N')
            if state.active_tab == Tab::Traces.index() && state.findings.inspecting =>
        {
            navigate_match(state, snapshot, code == KeyCode::Char('N'));
        }
        KeyCode::Enter
            if Tab::ALL[state.active_tab] == Tab::Traces
                && state.trace_view_mode == TraceViewMode::List =>
        {
            open_selected_trace(state);
            return InputOutcome::RefreshDetails;
        }
        KeyCode::Esc => go_back(state),
        KeyCode::Left | KeyCode::Char('h') => move_focus_left(state),
        KeyCode::Right | KeyCode::Char('l') => move_focus_right(state),
        KeyCode::Enter | KeyCode::Char(' ')
            if Tab::ALL[state.active_tab] == Tab::Traces
                && state.trace_view_mode == TraceViewMode::Detail
                && state.trace_focus == TraceFocus::TraceTree =>
        {
            toggle_selected_trace_subtree(state, snapshot)
        }
        KeyCode::Char(' ') if active_detail_pane_height(root, state).is_some() => {
            scroll_active_detail_page(1, root, state);
            return InputOutcome::None;
        }
        KeyCode::Char(' ')
            if active_detail_pane_height(root, state).is_some()
                && modifiers.contains(KeyModifiers::SHIFT) =>
        {
            scroll_active_detail_page(-1, root, state);
            return InputOutcome::None;
        }
        KeyCode::Char('e') => {
            state.errors_only = !state.errors_only;
            return InputOutcome::RefreshSnapshot;
        }
        KeyCode::Char('[') if Tab::ALL[state.active_tab] == Tab::Traces => jump_to_trace_row(
            crate::ui::previous_error_trace_index(snapshot, state),
            state,
        ),
        KeyCode::Char(']') if Tab::ALL[state.active_tab] == Tab::Traces => {
            jump_to_trace_row(crate::ui::next_error_trace_index(snapshot, state), state)
        }
        KeyCode::Char('p') if Tab::ALL[state.active_tab] == Tab::Traces => {
            jump_to_trace_row(crate::ui::parent_trace_index(snapshot, state), state)
        }
        KeyCode::Char('r') if Tab::ALL[state.active_tab] == Tab::Traces => {
            jump_to_trace_row(crate::ui::root_trace_index(snapshot, state), state)
        }
        KeyCode::Char('m') if Tab::ALL[state.active_tab] == Tab::Traces => {
            jump_to_trace_row(crate::ui::first_llm_trace_index(snapshot, state), state)
        }
        KeyCode::Char('L') if Tab::ALL[state.active_tab] == Tab::Traces => {
            if pivot_trace_span_to_logs(state, snapshot) {
                return InputOutcome::RefreshSnapshot;
            }
        }
        KeyCode::Char('t') => {
            cycle_time_window(state);
            return InputOutcome::RefreshSnapshot;
        }
        KeyCode::Char('1') => state.active_tab = tab_index(Tab::Overview),
        KeyCode::Char('2') => state.active_tab = tab_index(Tab::Traces),
        KeyCode::Char('3') => state.active_tab = tab_index(Tab::Logs),
        KeyCode::Char('4') => state.active_tab = tab_index(Tab::Metrics),
        KeyCode::Char('5') => state.active_tab = tab_index(Tab::Llm),
        KeyCode::Char('s') if !snapshot.services.is_empty() => {
            state.service_filter_index = match state.service_filter_index {
                None => Some(0),
                Some(idx) if idx + 1 >= snapshot.services.len() => None,
                Some(idx) => Some(idx + 1),
            };
            return InputOutcome::RefreshSnapshot;
        }
        KeyCode::Down | KeyCode::Char('j') => return move_selection(move_step, state, snapshot),
        KeyCode::Up | KeyCode::Char('k') => return move_selection(-move_step, state, snapshot),
        _ => {}
    }
    InputOutcome::None
}

fn comparison_key(
    code: KeyCode,
    modifiers: KeyModifiers,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> bool {
    use crate::{compare::Request, ui::ComparisonView};
    if modifiers.contains(KeyModifiers::CONTROL) && code == KeyCode::Char('c') {
        return false;
    }
    if code == KeyCode::Char('u') {
        state.baseline = None;
        state.comparison = None;
        return true;
    }
    if code == KeyCode::Char('a')
        && let Some(a) = &state.baseline
    {
        state.comparison = Some(ComparisonView::new(Request::Follow(a.trace_id.clone())));
        return true;
    }
    if let Some(view) = &mut state.comparison {
        let step = movement_step(modifiers);
        match code {
            KeyCode::Char('j') | KeyCode::Down => crate::ui::comparison::navigate(view, step),
            KeyCode::Char('k') | KeyCode::Up => crate::ui::comparison::navigate(view, -step),
            KeyCode::PageDown => crate::ui::comparison::navigate(view, 10),
            KeyCode::PageUp => crate::ui::comparison::navigate(view, -10),
            KeyCode::Char('[' | ']') => {
                if let Some(report) = view.report() {
                    let target = if code == KeyCode::Char('[') {
                        &report.older
                    } else {
                        &report.newer
                    };
                    if let Some(id) = target {
                        *view = ComparisonView::new(Request::Pair {
                            baseline: report.a.id.clone(),
                            selected: id.clone(),
                        });
                    }
                }
            }
            KeyCode::Esc | KeyCode::Left => {
                if !view.back() {
                    state.comparison = None;
                }
            }
            KeyCode::Enter | KeyCode::Char(' ') => view.expand(),
            _ => return false,
        }
        return true;
    }
    let Some(trace) = snapshot.traces.get(state.selected_trace) else {
        return false;
    };
    let pinned = state
        .baseline
        .as_ref()
        .is_some_and(|a| a.trace_id == trace.trace_id);
    match code {
        KeyCode::Char('b') => state.baseline = (!pinned).then(|| trace.clone()),
        KeyCode::Char('c') => {
            let selected = trace.trace_id.clone();
            state.comparison = Some(ComparisonView::new(match &state.baseline {
                None => Request::Previous(selected),
                Some(_) if pinned => Request::Follow(selected),
                Some(a) => Request::Pair {
                    baseline: a.trace_id.clone(),
                    selected,
                },
            }));
        }
        _ => return false,
    }
    true
}

fn movement_step(modifiers: KeyModifiers) -> isize {
    match (
        modifiers.contains(KeyModifiers::CONTROL),
        modifiers.contains(KeyModifiers::SHIFT),
    ) {
        (true, true) => FASTER_MOVE_STEP,
        (true, false) | (false, true) => FAST_MOVE_STEP,
        (false, false) => 1,
    }
}

fn active_detail_pane_height(root: Rect, state: &UiState) -> Option<usize> {
    let body = crate::ui::geometry::body_area(root);
    match Tab::ALL[state.active_tab] {
        Tab::Overview => None,
        Tab::Traces
            if state.trace_view_mode == TraceViewMode::Detail
                && state.trace_focus == TraceFocus::TraceDetail =>
        {
            Some(crate::ui::geometry::detail_viewport_height(
                crate::ui::geometry::trace_detail_area(body, state.trace_split_pct),
            ))
        }
        Tab::Logs if state.logs_focus == PaneFocus::Detail => {
            Some(crate::ui::geometry::detail_viewport_height(
                crate::ui::geometry::log_detail_area(body, state.log_split_pct),
            ))
        }
        Tab::Metrics if state.metrics_focus == PaneFocus::Detail => {
            let [_, right] = crate::ui::geometry::metric_sections(body, state.metric_split_pct);
            Some(crate::ui::geometry::detail_viewport_height(
                crate::ui::geometry::metric_right_sections(right)[1],
            ))
        }
        Tab::Llm => {
            let sections = crate::ui::geometry::llm_detail_sections(
                crate::ui::geometry::llm_detail_area(body, state.llm_split_pct),
            );
            match state.llm_focus {
                LlmFocus::Detail => Some(crate::ui::geometry::detail_viewport_height(sections[0])),
                LlmFocus::Timeline => {
                    Some(crate::ui::geometry::detail_viewport_height(sections[1]))
                }
                LlmFocus::Feed => None,
            }
        }
        _ => None,
    }
}

fn scroll_active_detail_page(direction: isize, root: Rect, state: &mut UiState) {
    let Some(viewport_height) = active_detail_pane_height(root, state) else {
        return;
    };
    let page_step = viewport_height.saturating_sub(1).max(1) as i16;
    scroll_detail((direction as i16) * page_step, state);
}

pub(super) fn handle_mouse(
    event: MouseEvent,
    root: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    if state.run.is_some() {
        match event.kind {
            MouseEventKind::ScrollDown => crate::ui::run::key(state, KeyCode::Char('J'), root),
            MouseEventKind::ScrollUp => crate::ui::run::key(state, KeyCode::Char('K'), root),
            _ => {}
        }
        return InputOutcome::None;
    }
    if state.show_command_palette || state.show_help || state.search_mode || state.log_search_mode {
        return InputOutcome::None;
    }

    match event.kind {
        MouseEventKind::Down(MouseButton::Left) => {
            handle_left_click(event.column, event.row, root, state, snapshot)
        }
        MouseEventKind::ScrollDown => {
            handle_scroll(1, event.column, event.row, root, state, snapshot)
        }
        MouseEventKind::ScrollUp => {
            handle_scroll(-1, event.column, event.row, root, state, snapshot)
        }
        _ => InputOutcome::None,
    }
}

pub(super) fn sync_selection(state: &mut UiState, snapshot: &DashboardSnapshot) {
    if state.findings.inspecting
        && (state.active_tab != Tab::Traces.index()
            || state.trace_view_mode != TraceViewMode::Detail
            || snapshot.selected_trace.is_empty())
    {
        state.findings.inspecting = false;
        state.trace_view_mode = TraceViewMode::List;
        state.trace_focus = TraceFocus::TraceList;
    }
    state.selected_trace = state
        .selected_trace
        .min(snapshot.traces.len().saturating_sub(1));
    state.trace_list_scroll = state
        .trace_list_scroll
        .min(snapshot.traces.len().saturating_sub(1));
    state.selected_trace_span = state
        .selected_trace_span
        .min(crate::ui::visible_trace_tree_len(snapshot, state).saturating_sub(1));
    if snapshot.selected_trace.is_empty() {
        state.trace_view_mode = TraceViewMode::List;
        state.trace_focus = TraceFocus::TraceList;
        state.trace_tree_scroll = 0;
        state.trace_tree_follow_selected = true;
        state.trace_detail_scroll = 0;
        state.collapsed_trace_spans.clear();
    }
    state.selected_log = state
        .selected_log
        .min(snapshot.logs.len().saturating_sub(1));
    state.log_feed_scroll = state
        .log_feed_scroll
        .min(snapshot.logs.len().saturating_sub(1));
    if state.log_tail && !snapshot.logs.is_empty() {
        state.selected_log = 0;
        state.log_feed_scroll = 0;
    }
    state.selected_metric = state
        .selected_metric
        .min(crate::ui::metric_series_count(snapshot).saturating_sub(1));
    state.metric_feed_scroll = state
        .metric_feed_scroll
        .min(crate::ui::metric_series_count(snapshot).saturating_sub(1));
    state.selected_llm = state.selected_llm.min(snapshot.llm.len().saturating_sub(1));
    state.llm_feed_scroll = state
        .llm_feed_scroll
        .min(snapshot.llm.len().saturating_sub(1));

    if let Some(idx) = state.service_filter_index
        && idx >= snapshot.services.len()
    {
        state.service_filter_index = None;
    }
}

fn tab_index(tab: Tab) -> usize {
    Tab::ALL
        .iter()
        .position(|candidate| *candidate == tab)
        .unwrap_or(0)
}

pub(super) fn filters(state: &UiState, services: &[String]) -> QueryFilters {
    QueryFilters {
        service: state
            .service_filter_index
            .and_then(|idx| services.get(idx))
            .cloned(),
        errors_only: state.errors_only,
        time_window: state.time_window,
        search_query: (!state.search_query.is_empty()).then(|| state.search_query.clone()),
        log_filters: LogFilters {
            severity: state.log_severity_filter,
            correlation: state.log_correlation_filter,
            search_query: (!state.log_search_query.is_empty())
                .then(|| state.log_search_query.clone()),
            pinned_trace_id: state.log_pinned_trace_id.clone(),
            pinned_span_id: state.log_pinned_span_id.clone(),
        },
    }
}

fn handle_left_click(
    column: u16,
    row: u16,
    root: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [tabs_area, body, _] = crate::ui::geometry::root_sections(root);
    if crate::ui::geometry::contains(tabs_area, column, row) {
        click_tab(column, tabs_area, state);
        return InputOutcome::None;
    }
    if !crate::ui::geometry::contains(body, column, row) {
        return InputOutcome::None;
    }

    match Tab::ALL[state.active_tab] {
        Tab::Overview => {
            if let Some(index) = crate::ui::findings::hit(body, column, row, &state.findings) {
                if state.findings.selected == index {
                    return open_finding(state, snapshot);
                }
                state.findings.selected = index;
            }
            InputOutcome::None
        }
        Tab::Traces => handle_trace_click(column, row, body, state, snapshot),
        Tab::Logs => handle_logs_click(column, row, body, state, snapshot),
        Tab::Metrics => handle_metrics_click(column, row, body, state, snapshot),
        Tab::Llm => handle_llm_click(column, row, body, state, snapshot),
    }
}

fn click_tab(column: u16, header: Rect, state: &mut UiState) {
    if let Some((tab, _, _)) = crate::ui::geometry::header_tabs(header)
        .into_iter()
        .find(|(_, start, end)| column >= *start && column < *end)
    {
        state.active_tab = tab.index();
    }
}

fn handle_scroll(
    delta: isize,
    column: u16,
    row: u16,
    root: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let body = crate::ui::geometry::body_area(root);
    if !crate::ui::geometry::contains(body, column, row) {
        return InputOutcome::None;
    }

    match Tab::ALL[state.active_tab] {
        Tab::Overview => {
            if crate::ui::geometry::contains(crate::ui::findings::areas(body).findings, column, row)
            {
                return move_selection(delta, state, snapshot);
            }
            InputOutcome::None
        }
        Tab::Traces => {
            if let Some(view) = &mut state.comparison {
                crate::ui::comparison::navigate(view, delta);
                InputOutcome::None
            } else {
                handle_trace_scroll(delta, column, row, body, state, snapshot)
            }
        }
        Tab::Logs => handle_logs_scroll(delta, column, row, body, state, snapshot),
        Tab::Metrics => handle_metrics_scroll(delta, column, row, body, state, snapshot),
        Tab::Llm => handle_llm_scroll(delta, column, row, body, state, snapshot),
    }
}

fn handle_trace_click(
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    if let Some(view) = &mut state.comparison {
        if crate::ui::comparison::click(view, body, column, row) {
            state.comparison = None;
        }
        return InputOutcome::None;
    }
    if state.trace_view_mode == TraceViewMode::List {
        if let Some(index) = table_row_at(body, row, snapshot.traces.len(), state.trace_list_scroll)
        {
            let was_selected = index == state.selected_trace;
            select_trace(index, state);
            if let Some(key) = crate::ui::trace_action_at(body, column) {
                comparison_key(KeyCode::Char(key), KeyModifiers::NONE, state, snapshot);
                return InputOutcome::None;
            }
            if was_selected {
                open_selected_trace(state);
                return InputOutcome::RefreshDetails;
            }
            return InputOutcome::None;
        }
        return InputOutcome::None;
    }

    let [tree_area, detail_area] = crate::ui::geometry::trace_detail_sections(
        crate::ui::findings::trace_areas(body, state).0,
        state.trace_split_pct,
    );
    if crate::ui::geometry::contains(detail_area, column, row) {
        state.trace_focus = TraceFocus::TraceDetail;
        return InputOutcome::None;
    }
    if !crate::ui::geometry::contains(tree_area, column, row) {
        return InputOutcome::None;
    }

    state.trace_focus = TraceFocus::TraceTree;
    if let Some((index, clicked_disclosure)) =
        crate::ui::trace_tree_hit(snapshot, state, tree_area, column, row)
    {
        state.selected_trace_span = index;
        state.trace_tree_follow_selected = true;
        state.trace_detail_scroll = 0;
        if clicked_disclosure {
            toggle_selected_trace_subtree(state, snapshot);
        }
        return InputOutcome::None;
    }
    InputOutcome::None
}

fn handle_logs_click(
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [feed_area, detail_area] = crate::ui::geometry::log_sections(body, state.log_split_pct);
    if crate::ui::geometry::contains(detail_area, column, row) {
        state.logs_focus = PaneFocus::Detail;
        return InputOutcome::None;
    }
    if !crate::ui::geometry::contains(feed_area, column, row) {
        return InputOutcome::None;
    }

    state.logs_focus = PaneFocus::Primary;
    state.log_tail = false;
    if let Some(index) = table_row_at(feed_area, row, snapshot.logs.len(), state.log_feed_scroll) {
        state.selected_log = index;
        state.log_feed_follow_selected = true;
        state.log_detail_scroll = 0;
        return InputOutcome::None;
    }
    InputOutcome::None
}

fn handle_metrics_click(
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [feed_area, right_area] =
        crate::ui::geometry::metric_sections(body, state.metric_split_pct);
    let detail_area = crate::ui::geometry::metric_right_sections(right_area)[1];
    if crate::ui::geometry::contains(detail_area, column, row) {
        state.metrics_focus = PaneFocus::Detail;
        return InputOutcome::None;
    }
    if !crate::ui::geometry::contains(feed_area, column, row) {
        return InputOutcome::None;
    }

    state.metrics_focus = PaneFocus::Primary;
    if let Some(index) = table_row_at(
        feed_area,
        row,
        crate::ui::metric_series_count(snapshot),
        state.metric_feed_scroll,
    ) {
        state.selected_metric = index;
        state.metric_feed_follow_selected = true;
        state.metric_detail_scroll = 0;
        return InputOutcome::None;
    }
    InputOutcome::None
}

fn handle_llm_click(
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [left_area, detail_area] = crate::ui::geometry::llm_sections(body, state.llm_split_pct);
    let [model_detail_area, timeline_area] = crate::ui::geometry::llm_detail_sections(detail_area);
    let [_, _, feed_area] = crate::ui::geometry::llm_left_sections(left_area);
    if crate::ui::geometry::contains(model_detail_area, column, row) {
        state.llm_focus = LlmFocus::Detail;
        return InputOutcome::None;
    }
    if crate::ui::geometry::contains(timeline_area, column, row) {
        state.llm_focus = LlmFocus::Timeline;
        return InputOutcome::None;
    }
    if !crate::ui::geometry::contains(left_area, column, row) {
        return InputOutcome::None;
    }

    state.llm_focus = LlmFocus::Feed;
    if let Some(index) = table_row_at(feed_area, row, snapshot.llm.len(), state.llm_feed_scroll) {
        state.selected_llm = index;
        state.llm_feed_follow_selected = true;
        state.llm_detail_scroll = 0;
        state.llm_timeline_scroll = 0;
        state.llm_expand_prompt = false;
        state.llm_expand_output = false;
        return InputOutcome::RefreshDetails;
    }
    InputOutcome::None
}

fn handle_trace_scroll(
    delta: isize,
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    if state.trace_view_mode == TraceViewMode::List {
        if crate::ui::geometry::contains(body, column, row) {
            state.trace_focus = TraceFocus::TraceList;
            state.trace_list_follow_selected = false;
            state.trace_list_scroll = crate::ui::geometry::scroll_window_offset(
                state.trace_list_scroll,
                snapshot.traces.len(),
                crate::ui::geometry::table_viewport_height(body),
                delta,
            );
        }
        return InputOutcome::None;
    }

    let [tree_area, detail_area] = crate::ui::geometry::trace_detail_sections(
        crate::ui::findings::trace_areas(body, state).0,
        state.trace_split_pct,
    );
    if crate::ui::geometry::contains(detail_area, column, row) {
        state.trace_focus = TraceFocus::TraceDetail;
        scroll_detail(delta as i16, state);
        return InputOutcome::None;
    }
    if crate::ui::geometry::contains(tree_area, column, row) {
        state.trace_focus = TraceFocus::TraceTree;
        let tree_rows =
            crate::ui::trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
        state.trace_tree_follow_selected = false;
        state.trace_tree_scroll = crate::ui::geometry::scroll_window_offset(
            state.trace_tree_scroll,
            crate::ui::trace_tree_total_lines(&tree_rows, snapshot.traces.is_empty()),
            crate::ui::geometry::trace_tree_viewport_height(tree_area),
            delta,
        );
    }
    InputOutcome::None
}

fn handle_logs_scroll(
    delta: isize,
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [feed_area, detail_area] = crate::ui::geometry::log_sections(body, state.log_split_pct);
    if crate::ui::geometry::contains(detail_area, column, row) {
        state.logs_focus = PaneFocus::Detail;
        scroll_detail(delta as i16, state);
        return InputOutcome::None;
    }
    if crate::ui::geometry::contains(feed_area, column, row) {
        state.logs_focus = PaneFocus::Primary;
        state.log_tail = false;
        state.log_feed_follow_selected = false;
        state.log_feed_scroll = crate::ui::geometry::scroll_window_offset(
            state.log_feed_scroll,
            snapshot.logs.len(),
            crate::ui::geometry::table_viewport_height(feed_area),
            delta,
        );
    }
    InputOutcome::None
}

fn handle_metrics_scroll(
    delta: isize,
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [feed_area, right_area] =
        crate::ui::geometry::metric_sections(body, state.metric_split_pct);
    let detail_area = crate::ui::geometry::metric_right_sections(right_area)[1];
    if crate::ui::geometry::contains(detail_area, column, row) {
        state.metrics_focus = PaneFocus::Detail;
        scroll_detail(delta as i16, state);
        return InputOutcome::None;
    }
    if crate::ui::geometry::contains(feed_area, column, row) {
        state.metrics_focus = PaneFocus::Primary;
        state.metric_feed_follow_selected = false;
        state.metric_feed_scroll = crate::ui::geometry::scroll_window_offset(
            state.metric_feed_scroll,
            crate::ui::metric_series_count(snapshot),
            crate::ui::geometry::table_viewport_height(feed_area),
            delta,
        );
    }
    InputOutcome::None
}

fn handle_llm_scroll(
    delta: isize,
    column: u16,
    row: u16,
    body: Rect,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    let [left_area, detail_area] = crate::ui::geometry::llm_sections(body, state.llm_split_pct);
    let [model_detail_area, timeline_area] = crate::ui::geometry::llm_detail_sections(detail_area);
    let [_, _, feed_area] = crate::ui::geometry::llm_left_sections(left_area);
    if crate::ui::geometry::contains(model_detail_area, column, row) {
        state.llm_focus = LlmFocus::Detail;
        scroll_detail(delta as i16, state);
        return InputOutcome::None;
    }
    if crate::ui::geometry::contains(timeline_area, column, row) {
        state.llm_focus = LlmFocus::Timeline;
        scroll_detail(delta as i16, state);
        return InputOutcome::None;
    }
    if crate::ui::geometry::contains(feed_area, column, row) {
        state.llm_focus = LlmFocus::Feed;
        state.llm_feed_follow_selected = false;
        state.llm_feed_scroll = crate::ui::geometry::scroll_window_offset(
            state.llm_feed_scroll,
            snapshot.llm.len(),
            crate::ui::geometry::table_viewport_height(feed_area),
            delta,
        );
    }
    InputOutcome::None
}

fn table_row_at(area: Rect, row: u16, item_count: usize, scroll_offset: usize) -> Option<usize> {
    let content_top = area.y.saturating_add(2);
    let content_bottom = area.y.saturating_add(area.height).saturating_sub(1);
    if row < content_top || row >= content_bottom {
        return None;
    }

    let index = scroll_offset.saturating_add(usize::from(row - content_top));
    (index < item_count).then_some(index)
}

fn select_trace(index: usize, state: &mut UiState) {
    if state.selected_trace == index {
        return;
    }

    state.selected_trace = index;
    state.selected_trace_span = 0;
    state.trace_list_follow_selected = true;
    state.trace_tree_scroll = 0;
    state.trace_tree_follow_selected = true;
    state.trace_detail_scroll = 0;
    state.collapsed_trace_spans.clear();
}

fn move_selection(delta: isize, state: &mut UiState, snapshot: &DashboardSnapshot) -> InputOutcome {
    match Tab::ALL[state.active_tab] {
        Tab::Overview => move_index(
            &mut state.findings.selected,
            state.findings.items.len(),
            delta,
        ),
        Tab::Traces => match state.trace_focus {
            TraceFocus::TraceList => {
                if state.trace_view_mode != TraceViewMode::List {
                    return InputOutcome::None;
                }
                let previous = state.selected_trace;
                move_index(&mut state.selected_trace, snapshot.traces.len(), delta);
                if state.selected_trace != previous {
                    state.selected_trace_span = 0;
                    state.trace_list_follow_selected = true;
                    state.trace_tree_scroll = 0;
                    state.trace_tree_follow_selected = true;
                    state.trace_detail_scroll = 0;
                    state.collapsed_trace_spans.clear();
                }
            }
            TraceFocus::TraceTree => {
                if state.trace_view_mode != TraceViewMode::Detail {
                    return InputOutcome::None;
                }
                let previous = state.selected_trace_span;
                let visible_len = crate::ui::visible_trace_tree_len(snapshot, state);
                move_index(&mut state.selected_trace_span, visible_len, delta);
                if state.selected_trace_span != previous {
                    state.trace_tree_follow_selected = true;
                    state.trace_detail_scroll = 0;
                }
            }
            TraceFocus::TraceDetail if state.trace_view_mode == TraceViewMode::Detail => {
                scroll_detail(delta as i16, state)
            }
            TraceFocus::TraceDetail => {}
        },
        Tab::Logs => match state.logs_focus {
            PaneFocus::Primary => {
                let previous = state.selected_log;
                move_index(&mut state.selected_log, snapshot.logs.len(), delta);
                if delta != 0 {
                    state.log_tail = false;
                }
                if state.selected_log != previous {
                    state.log_feed_follow_selected = true;
                    state.log_detail_scroll = 0;
                }
            }
            PaneFocus::Detail => scroll_detail(delta as i16, state),
        },
        Tab::Metrics => match state.metrics_focus {
            PaneFocus::Primary => {
                let previous = state.selected_metric;
                move_index(
                    &mut state.selected_metric,
                    crate::ui::metric_series_count(snapshot),
                    delta,
                );
                if state.selected_metric != previous {
                    state.metric_feed_follow_selected = true;
                    state.metric_detail_scroll = 0;
                }
            }
            PaneFocus::Detail => scroll_detail(delta as i16, state),
        },
        Tab::Llm => match state.llm_focus {
            LlmFocus::Feed => {
                let previous = state.selected_llm;
                move_index(&mut state.selected_llm, snapshot.llm.len(), delta);
                if state.selected_llm != previous {
                    state.llm_feed_follow_selected = true;
                    state.llm_detail_scroll = 0;
                    state.llm_timeline_scroll = 0;
                    state.llm_expand_prompt = false;
                    state.llm_expand_output = false;
                    return InputOutcome::RefreshDetails;
                }
            }
            LlmFocus::Detail | LlmFocus::Timeline => scroll_detail(delta as i16, state),
        },
    }

    InputOutcome::None
}

fn move_index(selection: &mut usize, max: usize, delta: isize) {
    if max == 0 {
        return;
    }

    let next = (*selection as isize + delta).clamp(0, max.saturating_sub(1) as isize) as usize;
    *selection = next;
}

fn cycle_time_window(state: &mut UiState) {
    let current = TimeWindow::ALL
        .iter()
        .position(|window| *window == state.time_window)
        .unwrap_or(0);
    state.time_window = TimeWindow::ALL[(current + 1) % TimeWindow::ALL.len()];
}

fn cycle_layout_preset(state: &mut UiState) {
    let current = LayoutPreset::ALL
        .iter()
        .position(|preset| *preset == state.layout_preset)
        .unwrap_or(0);
    apply_layout_preset(
        state,
        LayoutPreset::ALL[(current + 1) % LayoutPreset::ALL.len()],
    );
}

fn cycle_theme(state: &mut UiState) {
    let current = Theme::ALL
        .iter()
        .position(|theme| *theme == state.theme)
        .unwrap_or(0);
    state.theme = Theme::ALL[(current + 1) % Theme::ALL.len()];
}

fn cycle_llm_sort(state: &mut UiState) {
    state.llm_sort_mode = state.llm_sort_mode.next();
}

fn apply_layout_preset(state: &mut UiState, preset: LayoutPreset) {
    state.layout_preset = preset;
    match preset {
        LayoutPreset::Balanced => {
            state.trace_split_pct = 62;
            state.log_split_pct = 58;
            state.metric_split_pct = 52;
            state.llm_split_pct = 55;
        }
        LayoutPreset::PrimaryFocus => {
            state.trace_split_pct = 70;
            state.log_split_pct = 65;
            state.metric_split_pct = 60;
            state.llm_split_pct = 60;
        }
        LayoutPreset::DetailFocus => {
            state.trace_split_pct = 45;
            state.log_split_pct = 40;
            state.metric_split_pct = 40;
            state.llm_split_pct = 42;
        }
        LayoutPreset::Custom => {}
    }
}

fn resize_active_layout(grow_focused: bool, state: &mut UiState) {
    let delta = if grow_focused {
        LAYOUT_RESIZE_STEP
    } else {
        -LAYOUT_RESIZE_STEP
    };

    match Tab::ALL[state.active_tab] {
        Tab::Overview => {}
        Tab::Traces if state.trace_view_mode == TraceViewMode::Detail => {
            let signed = if state.trace_focus == TraceFocus::TraceDetail {
                -delta
            } else {
                delta
            };
            resize_split_pct(&mut state.trace_split_pct, signed);
            state.layout_preset = LayoutPreset::Custom;
        }
        Tab::Traces => {}
        Tab::Logs => {
            let signed = if state.logs_focus == PaneFocus::Detail {
                -delta
            } else {
                delta
            };
            resize_split_pct(&mut state.log_split_pct, signed);
            state.layout_preset = LayoutPreset::Custom;
        }
        Tab::Metrics => {
            let signed = if state.metrics_focus == PaneFocus::Detail {
                -delta
            } else {
                delta
            };
            resize_split_pct(&mut state.metric_split_pct, signed);
            state.layout_preset = LayoutPreset::Custom;
        }
        Tab::Llm => {
            let signed = if state.llm_focus == LlmFocus::Feed {
                delta
            } else {
                -delta
            };
            resize_split_pct(&mut state.llm_split_pct, signed);
            state.layout_preset = LayoutPreset::Custom;
        }
    }
}

fn resize_split_pct(value: &mut u16, delta: i16) {
    *value = value
        .saturating_add_signed(delta)
        .clamp(LAYOUT_MIN_PCT, LAYOUT_MAX_PCT);
}

fn cycle_log_severity_filter(state: &mut UiState) {
    let current = LogSeverityFilter::ALL
        .iter()
        .position(|filter| *filter == state.log_severity_filter)
        .unwrap_or(0);
    state.log_severity_filter =
        LogSeverityFilter::ALL[(current + 1) % LogSeverityFilter::ALL.len()];
}

fn cycle_log_correlation_filter(state: &mut UiState) {
    let current = LogCorrelationFilter::ALL
        .iter()
        .position(|filter| *filter == state.log_correlation_filter)
        .unwrap_or(0);
    state.log_correlation_filter =
        LogCorrelationFilter::ALL[(current + 1) % LogCorrelationFilter::ALL.len()];
}

fn clear_log_pivot(state: &mut UiState) -> bool {
    let had_pivot = state.log_pinned_trace_id.is_some() || state.log_pinned_span_id.is_some();
    state.log_pinned_trace_id = None;
    state.log_pinned_span_id = None;
    had_pivot
}

fn pivot_trace_span_to_logs(state: &mut UiState, snapshot: &DashboardSnapshot) -> bool {
    if state.trace_view_mode != TraceViewMode::Detail {
        return false;
    }

    let Some(span) = crate::ui::selected_trace_span_detail(snapshot, state) else {
        return false;
    };

    state.active_tab = tab_index(Tab::Logs);
    state.logs_focus = PaneFocus::Primary;
    state.selected_log = 0;
    state.log_feed_scroll = 0;
    state.log_feed_follow_selected = true;
    state.log_detail_scroll = 0;
    state.log_tail = false;
    state.log_correlation_filter = LogCorrelationFilter::All;
    state.log_pinned_trace_id = Some(span.trace_id);
    state.log_pinned_span_id = Some(span.span_id);
    true
}

fn toggle_selected_trace_subtree(state: &mut UiState, snapshot: &DashboardSnapshot) {
    let Some((span_id, has_children)) = crate::ui::selected_trace_tree_span(snapshot, state) else {
        return;
    };
    if !has_children {
        return;
    }

    if !state.collapsed_trace_spans.insert(span_id.clone()) {
        state.collapsed_trace_spans.remove(&span_id);
    }
}

fn scroll_detail(delta: i16, state: &mut UiState) {
    let scroll = match Tab::ALL[state.active_tab] {
        Tab::Overview => return,
        Tab::Traces => &mut state.trace_detail_scroll,
        Tab::Logs => &mut state.log_detail_scroll,
        Tab::Metrics => &mut state.metric_detail_scroll,
        Tab::Llm if state.llm_focus == LlmFocus::Timeline => &mut state.llm_timeline_scroll,
        Tab::Llm => &mut state.llm_detail_scroll,
    };

    *scroll = scroll.saturating_add_signed(delta);
}

fn jump_to_trace_row(target: Option<usize>, state: &mut UiState) {
    if let Some(index) = target {
        if state.trace_view_mode == TraceViewMode::List {
            return;
        }
        state.selected_trace_span = index;
        state.trace_tree_follow_selected = true;
        state.trace_detail_scroll = 0;
    }
}

fn move_focus_left(state: &mut UiState) {
    match Tab::ALL[state.active_tab] {
        Tab::Overview => {}
        Tab::Traces => match state.trace_view_mode {
            TraceViewMode::List => {
                state.trace_focus = TraceFocus::TraceList;
            }
            TraceViewMode::Detail => {
                state.trace_focus = match state.trace_focus {
                    TraceFocus::TraceDetail => TraceFocus::TraceTree,
                    TraceFocus::TraceTree => TraceFocus::TraceTree,
                    TraceFocus::TraceList => TraceFocus::TraceList,
                };
            }
        },
        Tab::Logs => state.logs_focus = PaneFocus::Primary,
        Tab::Metrics => state.metrics_focus = PaneFocus::Primary,
        Tab::Llm => {
            state.llm_focus = match state.llm_focus {
                LlmFocus::Timeline => LlmFocus::Detail,
                LlmFocus::Detail | LlmFocus::Feed => LlmFocus::Feed,
            }
        }
    }
}

fn move_focus_right(state: &mut UiState) {
    match Tab::ALL[state.active_tab] {
        Tab::Overview => {}
        Tab::Traces => {
            if state.trace_view_mode == TraceViewMode::Detail {
                state.trace_focus = match state.trace_focus {
                    TraceFocus::TraceTree => TraceFocus::TraceDetail,
                    TraceFocus::TraceDetail => TraceFocus::TraceDetail,
                    TraceFocus::TraceList => TraceFocus::TraceTree,
                };
            }
        }
        Tab::Logs => state.logs_focus = PaneFocus::Detail,
        Tab::Metrics => state.metrics_focus = PaneFocus::Detail,
        Tab::Llm => {
            state.llm_focus = match state.llm_focus {
                LlmFocus::Feed => LlmFocus::Detail,
                LlmFocus::Detail | LlmFocus::Timeline => LlmFocus::Timeline,
            }
        }
    }
}

fn open_finding(state: &mut UiState, snapshot: &DashboardSnapshot) -> InputOutcome {
    let Some(f) = state.findings.current() else {
        return InputOutcome::None;
    };
    let Some(index) = snapshot
        .traces
        .iter()
        .position(|t| t.trace_id == f.trace_id)
    else {
        return InputOutcome::None;
    };
    state.active_tab = Tab::Traces.index();
    state.comparison = None;
    state.collapsed_trace_spans.clear();
    select_trace(index, state);
    open_selected_trace(state);
    state.findings.inspecting = true;
    InputOutcome::RefreshDetails
}

fn navigate_match(state: &mut UiState, snapshot: &DashboardSnapshot, reverse: bool) {
    let Some(f) = state.findings.opened() else {
        return;
    };
    state.collapsed_trace_spans.clear();
    let rows = crate::ui::trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let ids: std::collections::HashSet<_> = f.spans.iter().collect();
    let matches: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| ids.contains(&r.span.span_id))
        .map(|(i, _)| i)
        .collect();
    let target = if reverse {
        matches
            .iter()
            .rev()
            .find(|&&i| i < state.selected_trace_span)
            .or(matches.last())
    } else {
        matches
            .iter()
            .find(|&&i| i > state.selected_trace_span)
            .or(matches.first())
    };
    state.trace_focus = TraceFocus::TraceTree;
    jump_to_trace_row(target.copied(), state);
}

fn open_selected_trace(state: &mut UiState) {
    state.trace_view_mode = TraceViewMode::Detail;
    state.trace_focus = TraceFocus::TraceTree;
    state.selected_trace_span = 0;
    state.trace_tree_scroll = 0;
    state.trace_tree_follow_selected = true;
    state.trace_detail_scroll = 0;
}

fn go_back(state: &mut UiState) {
    if state.active_tab == Tab::Traces.index() && state.findings.inspecting {
        state.findings.inspecting = false;
        state.active_tab = Tab::Overview.index();
        state.trace_view_mode = TraceViewMode::List;
        state.trace_focus = TraceFocus::TraceList;
        return;
    }
    match Tab::ALL[state.active_tab] {
        Tab::Overview => {}
        Tab::Traces => match state.trace_view_mode {
            TraceViewMode::List => {
                state.trace_focus = TraceFocus::TraceList;
            }
            TraceViewMode::Detail => {
                state.trace_view_mode = TraceViewMode::List;
                state.trace_focus = TraceFocus::TraceList;
            }
        },
        Tab::Logs => state.logs_focus = PaneFocus::Primary,
        Tab::Metrics => state.metrics_focus = PaneFocus::Primary,
        Tab::Llm => state.llm_focus = LlmFocus::Feed,
    }
}

fn handle_search_key(code: KeyCode, state: &mut UiState) -> InputOutcome {
    match code {
        KeyCode::Esc | KeyCode::Enter => {
            state.search_mode = false;
        }
        KeyCode::Backspace => {
            state.search_query.pop();
        }
        KeyCode::Char('u') if state.search_query.is_empty() => {
            state.search_mode = false;
        }
        KeyCode::Char(character) => {
            state.search_query.push(character);
        }
        _ => {}
    }
    InputOutcome::RefreshSnapshot
}

fn handle_log_search_key(code: KeyCode, state: &mut UiState) -> InputOutcome {
    match code {
        KeyCode::Esc | KeyCode::Enter => {
            state.log_search_mode = false;
        }
        KeyCode::Backspace => {
            state.log_search_query.pop();
        }
        KeyCode::Char('u') if state.log_search_query.is_empty() => {
            state.log_search_mode = false;
        }
        KeyCode::Char(character) => {
            state.log_search_query.push(character);
        }
        _ => {}
    }
    InputOutcome::RefreshSnapshot
}

fn handle_help_key(code: KeyCode, state: &mut UiState) -> InputOutcome {
    match code {
        KeyCode::Esc | KeyCode::Enter | KeyCode::Char('?') => {
            state.show_help = false;
        }
        _ => {}
    }
    InputOutcome::None
}

fn open_command_palette(state: &mut UiState) {
    state.show_help = false;
    state.show_context_help = false;
    state.search_mode = false;
    state.log_search_mode = false;
    state.show_command_palette = true;
    state.command_query.clear();
    state.selected_command = 0;
    state.command_palette_scroll = 0;
}

fn close_command_palette(state: &mut UiState) {
    state.show_command_palette = false;
    state.command_query.clear();
    state.selected_command = 0;
    state.command_palette_scroll = 0;
}

fn handle_command_palette_key(
    code: KeyCode,
    modifiers: KeyModifiers,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    match code {
        KeyCode::Esc => {
            close_command_palette(state);
        }
        KeyCode::Enter => {
            let commands = commands::matching_commands(&state.command_query);
            if let Some(command) = commands.get(state.selected_command).copied() {
                close_command_palette(state);
                return execute_palette_action(command.action, state, snapshot);
            }
        }
        KeyCode::Backspace => {
            state.command_query.pop();
            clamp_palette_selection(state);
        }
        KeyCode::Down | KeyCode::Char('j') => move_palette_selection(1, state),
        KeyCode::Up | KeyCode::Char('k') => move_palette_selection(-1, state),
        KeyCode::Char('p') if modifiers.contains(KeyModifiers::CONTROL) => {
            close_command_palette(state);
        }
        KeyCode::Char(character) if !modifiers.contains(KeyModifiers::CONTROL) => {
            state.command_query.push(character);
            clamp_palette_selection(state);
        }
        _ => {}
    }
    InputOutcome::None
}

fn move_palette_selection(delta: isize, state: &mut UiState) {
    let commands = commands::matching_commands(&state.command_query);
    let previous = state.selected_command;
    move_index(&mut state.selected_command, commands.len(), delta);
    if state.selected_command != previous {
        sync_palette_scroll(state, commands.len());
    }
}

fn clamp_palette_selection(state: &mut UiState) {
    let len = commands::matching_commands(&state.command_query).len();
    state.selected_command = state.selected_command.min(len.saturating_sub(1));
    sync_palette_scroll(state, len);
}

fn sync_palette_scroll(state: &mut UiState, total: usize) {
    if total <= COMMAND_PALETTE_VISIBLE_ROWS {
        state.command_palette_scroll = 0;
        return;
    }

    state.command_palette_scroll = crate::ui::geometry::trace_tree_scroll_offset(
        state.command_palette_scroll,
        total,
        state.selected_command,
        COMMAND_PALETTE_VISIBLE_ROWS,
    );
}

fn execute_palette_action(
    action: PaletteAction,
    state: &mut UiState,
    snapshot: &DashboardSnapshot,
) -> InputOutcome {
    match action {
        PaletteAction::SwitchTab(tab) => {
            state.active_tab = tab_index(tab);
        }
        PaletteAction::SetTheme(theme) => {
            state.theme = theme;
        }
        PaletteAction::CycleTheme => cycle_theme(state),
        PaletteAction::ToggleHelp => {
            state.show_help = true;
        }
        PaletteAction::CycleService => {
            if !snapshot.services.is_empty() {
                state.service_filter_index = match state.service_filter_index {
                    None => Some(0),
                    Some(idx) if idx + 1 >= snapshot.services.len() => None,
                    Some(idx) => Some(idx + 1),
                };
            }
        }
        PaletteAction::ClearService => {
            state.service_filter_index = None;
        }
        PaletteAction::CycleTimeWindow => cycle_time_window(state),
        PaletteAction::ToggleTraceErrors => {
            state.errors_only = !state.errors_only;
            return InputOutcome::RefreshSnapshot;
        }
        PaletteAction::ReturnToTraceList => {
            state.comparison = None;
            state.active_tab = tab_index(Tab::Traces);
            state.trace_view_mode = TraceViewMode::List;
            state.trace_focus = TraceFocus::TraceList;
        }
        PaletteAction::ToggleLogTail => {
            state.active_tab = tab_index(Tab::Logs);
            state.log_tail = !state.log_tail;
            if state.log_tail {
                state.selected_log = 0;
            }
        }
        PaletteAction::ClearGlobalSearch => {
            state.search_query.clear();
            state.search_mode = false;
            return InputOutcome::RefreshSnapshot;
        }
        PaletteAction::ClearLogSearch => {
            state.active_tab = tab_index(Tab::Logs);
            state.log_search_query.clear();
            state.log_search_mode = false;
            return InputOutcome::RefreshSnapshot;
        }
        PaletteAction::Quit => return InputOutcome::Quit,
    }
    match action {
        PaletteAction::CycleService
        | PaletteAction::ClearService
        | PaletteAction::CycleTimeWindow => InputOutcome::RefreshSnapshot,
        _ => InputOutcome::None,
    }
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
    use ratatui::layout::Rect;

    use super::{InputOutcome, handle_mouse};
    use crate::{
        domain::{DashboardSnapshot, LogSummary, OverviewStats, SpanDetail, TraceSummary},
        query::TimeWindow,
        ui::{
            LayoutPreset, LlmFocus, LlmSortMode, PaneFocus, Tab, TraceFocus, TraceViewMode, UiState,
        },
    };

    #[test]
    fn playback_keyboard_opens_calls_and_compared_traces_and_jumps_to_issues() {
        let snapshot = crate::testing::dashboard_snapshot();
        let mut state = UiState {
            active_tab: Tab::Llm.index(),
            ..UiState::default()
        };
        let key = |state: &mut UiState, code| {
            super::handle_key(
                code,
                KeyModifiers::NONE,
                Rect::new(0, 0, 80, 24),
                state,
                &snapshot,
            )
        };
        key(&mut state, KeyCode::Enter);
        let view = state.run.as_mut().unwrap();
        assert_eq!(view.trace, snapshot.llm[0].trace_id);
        let mut spans = snapshot.selected_trace.clone();
        for s in &mut spans {
            s.attributes
                .insert("openinference.span.kind".into(), "TOOL".into());
            s.llm = None;
        }
        spans[1].status_code = "ERROR".into();
        spans[2].attributes.insert("retry.count".into(), 1.into());
        spans[3]
            .attributes
            .insert("gen_ai.fallback".into(), true.into());
        view.load(Ok(crate::domain::run::project(spans)), None);
        for (ch, i) in [('f', 1), ('r', 2), ('m', 3), ('N', 2), ('n', 3)] {
            key(&mut state, KeyCode::Char(ch));
            assert_eq!(state.run.as_ref().unwrap().selected, i);
        }
        key(&mut state, KeyCode::Esc);
        assert!(state.run.is_none());
        state.active_tab = Tab::Traces.index();
        let mut right = snapshot.selected_trace.clone();
        for s in &mut right {
            s.trace_id = "other".into();
        }
        let mut comparison =
            crate::ui::ComparisonView::new(crate::compare::Request::Previous("other".into()));
        comparison.update(Ok(crate::compare::compare(
            &snapshot.selected_trace,
            &right,
        )));
        state.comparison = Some(comparison);
        key(&mut state, KeyCode::Char('R'));
        let view = state.run.unwrap();
        assert_eq!(view.pair.as_ref(), Some(&snapshot.traces[0].trace_id));
        assert_eq!(view.trace, "other");
    }

    #[test]
    fn finding_mouse_keyboard_and_return_navigation() {
        let mut snapshot = snapshot_with_trace();
        let mut a = span("a", "root", 12);
        a.status_code = "STATUS_CODE_ERROR".into();
        let mut b = span("b", "root", 30);
        b.status_code = "STATUS_CODE_ERROR".into();
        b.span_name = a.span_name.clone();
        let mut c = span("c", "root", 50);
        c.status_code = "STATUS_CODE_ERROR".into();
        snapshot.selected_trace = vec![span("root", "", 1), a, b, c];
        let mut state = UiState::default();
        state.findings.replace(crate::findings::detect(
            std::slice::from_ref(&snapshot.selected_trace),
            &Default::default(),
        ));
        let root = Rect::new(0, 0, 120, 40);
        let key = |state: &mut UiState, code| {
            super::handle_key(code, KeyModifiers::NONE, root, state, &snapshot)
        };
        let area = crate::ui::findings::areas(crate::ui::geometry::body_area(root)).findings;
        let click = |state: &mut UiState, row| {
            handle_mouse(
                MouseEvent {
                    kind: MouseEventKind::Down(MouseButton::Left),
                    column: area.x + 3,
                    row,
                    modifiers: KeyModifiers::NONE,
                },
                root,
                state,
                &snapshot,
            )
        };
        assert_eq!(click(&mut state, area.y + 3), InputOutcome::None);
        assert_eq!(state.findings.selected, 1);
        key(&mut state, KeyCode::Char('k'));
        assert_eq!(state.findings.selected, 0);
        assert_eq!(
            key(&mut state, KeyCode::Enter),
            InputOutcome::RefreshDetails
        );
        assert_eq!(state.active_tab, Tab::Traces.index());
        assert_eq!(state.trace_view_mode, TraceViewMode::Detail);
        super::super::focus_span(&mut state, &snapshot, "a");
        assert_eq!(state.selected_trace_span, 1);
        key(&mut state, KeyCode::Char('n'));
        assert_eq!(state.selected_trace_span, 2);
        key(&mut state, KeyCode::Char('N'));
        assert_eq!(state.selected_trace_span, 1);
        key(&mut state, KeyCode::Esc);
        assert_eq!(state.active_tab, Tab::Overview.index());
        assert_eq!(
            click(&mut state, area.bottom() - 2),
            InputOutcome::RefreshDetails
        );
    }

    #[test]
    fn manual_pair_and_follow_keep_the_baseline_by_id() {
        let mut state = UiState {
            active_tab: Tab::Traces.index(),
            ..Default::default()
        };
        let snapshot = crate::testing::dashboard_snapshot();
        let key = |state: &mut UiState, code| {
            super::handle_key(
                code,
                KeyModifiers::NONE,
                Rect::new(0, 0, 120, 40),
                state,
                &snapshot,
            )
        };
        use crate::compare::Request;
        key(&mut state, KeyCode::Char('c'));
        assert_eq!(
            state.comparison.as_ref().unwrap().request,
            Request::Previous(snapshot.traces[0].trace_id.clone())
        );
        key(&mut state, KeyCode::Esc);
        key(&mut state, KeyCode::Char('b'));
        assert!(state.comparison.is_none());
        key(&mut state, KeyCode::Down);
        key(&mut state, KeyCode::Char('c'));
        assert_eq!(
            state.comparison.as_ref().unwrap().request,
            Request::Pair {
                baseline: snapshot.traces[0].trace_id.clone(),
                selected: snapshot.traces[1].trace_id.clone()
            }
        );
        key(&mut state, KeyCode::Char('a'));
        assert_eq!(
            state.comparison.as_ref().unwrap().request,
            Request::Follow(snapshot.traces[0].trace_id.clone())
        );
        key(&mut state, KeyCode::Esc);
        key(&mut state, KeyCode::Char('b'));
        key(&mut state, KeyCode::Char('c'));
        assert_eq!(
            state.comparison.as_ref().unwrap().request,
            Request::Follow(snapshot.traces[1].trace_id.clone())
        );
        key(&mut state, KeyCode::Char('u'));
        assert!(state.baseline.is_none() && state.comparison.is_none());
    }

    #[test]
    fn shift_s_cycles_llm_sort_mode_in_feed() {
        let mut state = UiState {
            active_tab: Tab::Llm as usize,
            llm_focus: LlmFocus::Feed,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: vec!["api".to_string()],
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let first = super::handle_key(
            KeyCode::Char('S'),
            KeyModifiers::SHIFT,
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );
        let second = super::handle_key(
            KeyCode::Char('S'),
            KeyModifiers::SHIFT,
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(first, InputOutcome::RefreshDetails);
        assert_eq!(state.llm_sort_mode, LlmSortMode::Cost);
        assert_eq!(second, InputOutcome::RefreshDetails);
    }

    #[test]
    fn clicking_compare_or_pin_acts_on_the_clicked_row() {
        use crate::compare::Request;
        for width in [80, 120, 236] {
            let mut state = UiState {
                active_tab: Tab::Traces.index(),
                ..Default::default()
            };
            let snapshot = crate::testing::dashboard_snapshot();
            let click = |state: &mut UiState, row, column| {
                handle_mouse(
                    MouseEvent {
                        kind: MouseEventKind::Down(MouseButton::Left),
                        column,
                        row,
                        modifiers: KeyModifiers::empty(),
                    },
                    Rect::new(0, 0, width, 30),
                    state,
                    &snapshot,
                );
            };
            click(&mut state, 4, width - 12);
            assert_eq!(
                state.comparison.as_ref().unwrap().request,
                Request::Previous(snapshot.traces[1].trace_id.clone())
            );
            state.comparison = None;
            click(&mut state, 4, width - 6);
            click(&mut state, 3, width - 12);
            assert_eq!(
                state.comparison.as_ref().unwrap().request,
                Request::Pair {
                    baseline: snapshot.traces[1].trace_id.clone(),
                    selected: snapshot.traces[0].trace_id.clone()
                }
            );
        }
    }

    #[test]
    fn clicking_selected_trace_opens_trace_detail() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            ..UiState::default()
        };
        let snapshot = snapshot_with_trace();

        let outcome = handle_mouse(
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: 4,
                row: 3,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::RefreshDetails);
        assert_eq!(state.trace_view_mode, TraceViewMode::Detail);
        assert_eq!(state.trace_focus, TraceFocus::TraceTree);
    }

    #[test]
    fn clicking_new_trace_in_list_mode_does_not_refresh_details() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            selected_trace: 0,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 2,
                ..empty_overview()
            },
            traces: vec![
                TraceSummary {
                    trace_id: "trace-1".to_string(),
                    service_name: "api".to_string(),
                    root_name: "request".to_string(),
                    span_count: 1,
                    error_count: 0,
                    duration_ms: 1.0,
                    started_at_unix_nano: 1,
                },
                TraceSummary {
                    trace_id: "trace-2".to_string(),
                    service_name: "api".to_string(),
                    root_name: "request".to_string(),
                    span_count: 1,
                    error_count: 0,
                    duration_ms: 1.0,
                    started_at_unix_nano: 2,
                },
            ],
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = handle_mouse(
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: 4,
                row: 4,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.selected_trace, 1);
        assert_eq!(state.trace_view_mode, TraceViewMode::List);
    }

    #[test]
    fn clicking_tab_switches_active_tab() {
        let mut state = UiState::default();
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };
        let metrics_column = tab_click_column(Tab::Metrics, Rect::new(0, 0, 120, 40));

        handle_mouse(
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: metrics_column,
                row: 0,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(state.active_tab, Tab::Metrics as usize);
    }

    fn tab_click_column(tab: Tab, root: Rect) -> u16 {
        let header = crate::ui::geometry::root_sections(root)[0];
        let (_, start, end) = crate::ui::geometry::header_tabs(header)
            .into_iter()
            .find(|(candidate, _, _)| *candidate == tab)
            .expect("every tab fits a test-sized header");
        start + (end - start) / 2
    }

    #[test]
    fn time_window_cycle_wraps_at_twenty_four_hours() {
        let mut state = UiState {
            time_window: TimeWindow::TwentyFourHours,
            ..UiState::default()
        };

        super::cycle_time_window(&mut state);

        assert_eq!(state.time_window, TimeWindow::FifteenMinutes);
        assert!(!TimeWindow::ALL.iter().any(|window| window.label() == "all"));
    }

    #[test]
    fn numeric_shortcuts_switch_tabs() {
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };
        let mut state = UiState::default();

        let outcome = super::handle_key(
            KeyCode::Char('4'),
            KeyModifiers::empty(),
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.active_tab, Tab::Metrics as usize);
    }

    #[test]
    fn w_cycles_layout_presets() {
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };
        let mut state = UiState::default();

        let outcome = super::handle_key(
            KeyCode::Char('w'),
            KeyModifiers::empty(),
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.layout_preset, LayoutPreset::PrimaryFocus);
        assert_eq!(state.trace_split_pct, 70);
        assert_eq!(state.log_split_pct, 65);
    }

    #[test]
    fn resizing_logs_split_marks_layout_custom() {
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };
        let mut state = UiState {
            active_tab: Tab::Logs as usize,
            logs_focus: PaneFocus::Detail,
            ..UiState::default()
        };

        let outcome = super::handle_key(
            KeyCode::Char('='),
            KeyModifiers::empty(),
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.layout_preset, LayoutPreset::Custom);
        assert_eq!(state.log_split_pct, 53);
    }

    #[test]
    fn shift_j_moves_selection_faster() {
        let mut state = UiState {
            active_tab: Tab::Logs as usize,
            logs_focus: PaneFocus::Primary,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                log_count: 20,
                ..empty_overview()
            },
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: (0..20)
                .map(|index| LogSummary {
                    service_name: "api".to_string(),
                    timestamp_unix_nano: index,
                    severity: "INFO".to_string(),
                    body: format!("log {index}"),
                    trace_id: String::new(),
                    span_id: String::new(),
                    resource_attributes: Default::default(),
                    attributes: Default::default(),
                })
                .collect(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = super::handle_key(
            KeyCode::Char('j'),
            KeyModifiers::SHIFT,
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.selected_log, super::FAST_MOVE_STEP as usize);
    }

    #[test]
    fn ctrl_shift_j_moves_selection_even_faster() {
        let mut state = UiState {
            active_tab: Tab::Logs as usize,
            logs_focus: PaneFocus::Primary,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                log_count: 50,
                ..empty_overview()
            },
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: (0..50)
                .map(|index| LogSummary {
                    service_name: "api".to_string(),
                    timestamp_unix_nano: index,
                    severity: "INFO".to_string(),
                    body: format!("log {index}"),
                    trace_id: String::new(),
                    span_id: String::new(),
                    resource_attributes: Default::default(),
                    attributes: Default::default(),
                })
                .collect(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = super::handle_key(
            KeyCode::Char('j'),
            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.selected_log, super::FASTER_MOVE_STEP as usize);
    }

    #[test]
    fn trace_list_keyboard_navigation_stays_local() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            trace_focus: TraceFocus::TraceList,
            trace_view_mode: TraceViewMode::List,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 2,
                ..empty_overview()
            },
            traces: vec![
                TraceSummary {
                    trace_id: "trace-1".to_string(),
                    service_name: "api".to_string(),
                    root_name: "request".to_string(),
                    span_count: 1,
                    error_count: 0,
                    duration_ms: 1.0,
                    started_at_unix_nano: 1,
                },
                TraceSummary {
                    trace_id: "trace-2".to_string(),
                    service_name: "api".to_string(),
                    root_name: "request".to_string(),
                    span_count: 1,
                    error_count: 0,
                    duration_ms: 1.0,
                    started_at_unix_nano: 2,
                },
            ],
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = super::handle_key(
            KeyCode::Char('j'),
            KeyModifiers::empty(),
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.selected_trace, 1);
        assert_eq!(state.trace_view_mode, TraceViewMode::List);
    }

    #[test]
    fn trace_list_scroll_stays_local() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            trace_focus: TraceFocus::TraceList,
            trace_view_mode: TraceViewMode::List,
            selected_trace: 0,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 40,
                ..empty_overview()
            },
            traces: (0..40)
                .map(|index| TraceSummary {
                    trace_id: format!("trace-{index}"),
                    service_name: "api".to_string(),
                    root_name: "request".to_string(),
                    span_count: 1,
                    error_count: 0,
                    duration_ms: 1.0,
                    started_at_unix_nano: index,
                })
                .collect(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = handle_mouse(
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 5,
                row: 10,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.selected_trace, 0);
        assert_eq!(state.trace_list_scroll, 1);
        assert!(!state.trace_list_follow_selected);
        assert_eq!(state.trace_view_mode, TraceViewMode::List);
    }

    #[test]
    fn space_scrolls_active_detail_by_a_page() {
        let mut state = UiState {
            active_tab: Tab::Llm as usize,
            llm_focus: LlmFocus::Detail,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                llm_count: 1,
                ..empty_overview()
            },
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: vec![crate::domain::LlmSummary {
                trace_id: "trace-1".to_string(),
                span_id: "span-1".to_string(),
                started_at_unix_nano: 1,
                service_name: "api".to_string(),
                span_name: "Prompt: unit test".to_string(),
                provider: "openai".to_string(),
                model: "gpt-5.4".to_string(),
                operation: "chat".to_string(),
                span_kind: None,
                session_id: None,
                conversation_id: None,
                prompt_preview: Some(
                    (1..=40)
                        .map(|i| format!("line {i}"))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                output_preview: None,
                tool_name: None,
                tool_args: None,
                input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                cost: None,
                latency_ms: None,
                status: "STATUS_CODE_UNSET".to_string(),
                raw_json: serde_json::json!({}),
            }],
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = super::handle_key(
            KeyCode::Char(' '),
            KeyModifiers::empty(),
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert!(state.llm_detail_scroll > 1);
    }

    #[test]
    fn scrolling_llm_detail_uses_mouse_wheel() {
        let mut state = UiState {
            active_tab: Tab::Llm as usize,
            llm_focus: LlmFocus::Detail,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                llm_count: 1,
                ..empty_overview()
            },
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: vec![crate::domain::LlmSummary {
                trace_id: "trace-1".to_string(),
                span_id: "span-1".to_string(),
                started_at_unix_nano: 1,
                service_name: "api".to_string(),
                span_name: "Prompt: unit test".to_string(),
                provider: "openai".to_string(),
                model: "gpt-5.4".to_string(),
                operation: "chat".to_string(),
                span_kind: None,
                session_id: None,
                conversation_id: None,
                prompt_preview: Some(
                    (1..=20)
                        .map(|i| format!("line {i}"))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                output_preview: None,
                tool_name: None,
                tool_args: None,
                input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                cost: None,
                latency_ms: None,
                status: "STATUS_CODE_UNSET".to_string(),
                raw_json: serde_json::json!({}),
            }],
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        handle_mouse(
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 90,
                row: 10,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(state.llm_focus, LlmFocus::Detail);
        assert_eq!(state.llm_detail_scroll, 1);
    }

    #[test]
    fn scrolling_llm_timeline_uses_its_own_scroll() {
        let mut state = UiState {
            active_tab: Tab::Llm as usize,
            llm_focus: LlmFocus::Detail,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                llm_count: 1,
                ..empty_overview()
            },
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: vec![crate::domain::LlmSummary {
                trace_id: "trace-1".to_string(),
                span_id: "span-1".to_string(),
                started_at_unix_nano: 1,
                service_name: "api".to_string(),
                span_name: "Prompt: unit test".to_string(),
                provider: "openai".to_string(),
                model: "gpt-5.4".to_string(),
                operation: "chat".to_string(),
                span_kind: None,
                session_id: None,
                conversation_id: None,
                prompt_preview: None,
                output_preview: None,
                tool_name: None,
                tool_args: None,
                input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                cost: None,
                latency_ms: None,
                status: "STATUS_CODE_UNSET".to_string(),
                raw_json: serde_json::json!({}),
            }],
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: (0..20)
                .map(|index| crate::domain::LlmTimelineItem {
                    kind: crate::domain::LlmTimelineKind::Step,
                    label: format!("step {index}"),
                    detail: None,
                    offset_ms: index as f64,
                    duration_ms: Some(1.0),
                    status: None,
                })
                .collect(),
        };

        handle_mouse(
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 90,
                row: 35,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(state.llm_focus, LlmFocus::Timeline);
        assert_eq!(state.llm_detail_scroll, 0);
        assert_eq!(state.llm_timeline_scroll, 1);
    }

    #[test]
    fn shift_l_pivots_selected_span_to_logs() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            trace_view_mode: TraceViewMode::Detail,
            trace_focus: TraceFocus::TraceTree,
            selected_trace_span: 1,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 1,
                ..empty_overview()
            },
            traces: vec![TraceSummary {
                trace_id: "trace-1".to_string(),
                service_name: "api".to_string(),
                root_name: "request".to_string(),
                span_count: 2,
                error_count: 0,
                duration_ms: 42.0,
                started_at_unix_nano: 1,
            }],
            selected_trace: vec![span("root", "", 1), span("child", "root", 2)],
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = super::handle_key(
            KeyCode::Char('L'),
            KeyModifiers::SHIFT,
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::RefreshSnapshot);
        assert_eq!(state.active_tab, Tab::Logs as usize);
        assert_eq!(state.logs_focus, PaneFocus::Primary);
        assert_eq!(state.log_pinned_trace_id.as_deref(), Some("trace-1"));
        assert_eq!(state.log_pinned_span_id.as_deref(), Some("child"));
        assert_eq!(
            state.log_correlation_filter,
            crate::query::LogCorrelationFilter::All
        );
    }

    #[test]
    fn u_clears_log_pivot() {
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };
        let mut state = UiState {
            active_tab: Tab::Logs as usize,
            log_pinned_trace_id: Some("trace-1".to_string()),
            log_pinned_span_id: Some("span-1".to_string()),
            ..UiState::default()
        };

        let outcome = super::handle_key(
            KeyCode::Char('u'),
            KeyModifiers::empty(),
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::RefreshSnapshot);
        assert_eq!(state.log_pinned_trace_id, None);
        assert_eq!(state.log_pinned_span_id, None);
    }

    #[test]
    fn scrolling_log_feed_moves_window_not_selection() {
        let mut state = UiState {
            active_tab: Tab::Logs as usize,
            logs_focus: PaneFocus::Primary,
            selected_log: 7,
            log_tail: true,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                log_count: 40,
                ..empty_overview()
            },
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: (0..40)
                .map(|index| LogSummary {
                    service_name: "api".to_string(),
                    timestamp_unix_nano: index,
                    severity: "INFO".to_string(),
                    body: format!("log {index}"),
                    trace_id: String::new(),
                    span_id: String::new(),
                    resource_attributes: Default::default(),
                    attributes: Default::default(),
                })
                .collect(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = handle_mouse(
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 5,
                row: 10,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.logs_focus, PaneFocus::Primary);
        assert_eq!(state.selected_log, 7);
        assert_eq!(state.log_feed_scroll, 1);
        assert!(!state.log_feed_follow_selected);
        assert!(!state.log_tail);
    }

    #[test]
    fn scrolling_trace_tree_moves_window_not_selection() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            trace_view_mode: TraceViewMode::Detail,
            trace_focus: TraceFocus::TraceTree,
            selected_trace_span: 7,
            ..UiState::default()
        };
        let mut selected_trace = vec![span("root", "", 1)];
        selected_trace.extend((0..40).map(|index| span(&format!("child-{index}"), "root", index)));
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 1,
                ..empty_overview()
            },
            traces: vec![TraceSummary {
                trace_id: "trace-1".to_string(),
                service_name: "api".to_string(),
                root_name: "request".to_string(),
                span_count: 41,
                error_count: 0,
                duration_ms: 42.0,
                started_at_unix_nano: 1,
            }],
            selected_trace,
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let outcome = handle_mouse(
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 5,
                row: 10,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert_eq!(outcome, InputOutcome::None);
        assert_eq!(state.trace_focus, TraceFocus::TraceTree);
        assert_eq!(state.selected_trace_span, 7);
        assert_eq!(state.trace_tree_scroll, 1);
        assert!(!state.trace_tree_follow_selected);
    }

    #[test]
    fn clicking_trace_disclosure_toggles_collapsed_subtree() {
        let mut state = UiState {
            active_tab: Tab::Traces as usize,
            trace_view_mode: TraceViewMode::Detail,
            trace_focus: TraceFocus::TraceTree,
            ..UiState::default()
        };
        let snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 1,
                ..empty_overview()
            },
            traces: vec![TraceSummary {
                trace_id: "trace-1".to_string(),
                service_name: "api".to_string(),
                root_name: "request".to_string(),
                span_count: 2,
                error_count: 0,
                duration_ms: 42.0,
                started_at_unix_nano: 1,
            }],
            selected_trace: vec![
                crate::domain::SpanDetail {
                    trace_id: "trace-1".to_string(),
                    span_id: "root".to_string(),
                    parent_span_id: String::new(),
                    service_name: "api".to_string(),
                    span_name: "request".to_string(),
                    span_kind: "SERVER".to_string(),
                    status_code: "STATUS_CODE_OK".to_string(),
                    start_time_unix_nano: 1,
                    end_time_unix_nano: 10,
                    duration_ms: 9.0,
                    resource_attributes: Default::default(),
                    attributes: Default::default(),
                    events: Vec::new(),
                    links: Vec::new(),
                    llm: None,
                },
                crate::domain::SpanDetail {
                    trace_id: "trace-1".to_string(),
                    span_id: "child".to_string(),
                    parent_span_id: "root".to_string(),
                    service_name: "api".to_string(),
                    span_name: "child".to_string(),
                    span_kind: "INTERNAL".to_string(),
                    status_code: "STATUS_CODE_OK".to_string(),
                    start_time_unix_nano: 2,
                    end_time_unix_nano: 9,
                    duration_ms: 7.0,
                    resource_attributes: Default::default(),
                    attributes: Default::default(),
                    events: Vec::new(),
                    links: Vec::new(),
                    llm: None,
                },
            ],
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        handle_mouse(
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: 2,
                row: 5,
                modifiers: KeyModifiers::empty(),
            },
            Rect::new(0, 0, 120, 40),
            &mut state,
            &snapshot,
        );

        assert!(state.collapsed_trace_spans.contains("root"));
    }

    fn empty_overview() -> OverviewStats {
        OverviewStats {
            service_count: 0,
            trace_count: 0,
            error_span_count: 0,
            log_count: 0,
            metric_count: 0,
            llm_count: 0,
        }
    }

    fn snapshot_with_trace() -> DashboardSnapshot {
        DashboardSnapshot {
            services: Vec::new(),
            overview: OverviewStats {
                trace_count: 1,
                ..empty_overview()
            },
            traces: vec![TraceSummary {
                trace_id: "trace-1".to_string(),
                service_name: "api".to_string(),
                root_name: "request".to_string(),
                span_count: 3,
                error_count: 0,
                duration_ms: 42.0,
                started_at_unix_nano: 1,
            }],
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: Vec::new(),
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        }
    }

    fn span(span_id: &str, parent_span_id: &str, start_time_unix_nano: i64) -> SpanDetail {
        SpanDetail {
            trace_id: "trace-1".to_string(),
            span_id: span_id.to_string(),
            parent_span_id: parent_span_id.to_string(),
            service_name: "api".to_string(),
            span_name: span_id.to_string(),
            span_kind: "INTERNAL".to_string(),
            status_code: "STATUS_CODE_OK".to_string(),
            start_time_unix_nano,
            end_time_unix_nano: start_time_unix_nano + 10,
            duration_ms: 10.0,
            resource_attributes: Default::default(),
            attributes: Default::default(),
            events: Vec::new(),
            links: Vec::new(),
            llm: None,
        }
    }
}

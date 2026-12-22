use std::collections::{HashMap, HashSet};

use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    prelude::Style,
    text::{Line, Span},
    widgets::{Cell, Paragraph, Row, Table, Wrap},
};
use serde_json::Value;

use crate::domain::{DashboardSnapshot, SpanDetail, truncate};

use super::{Palette, TraceFocus, TraceViewMode, UiState, chrome, geometry, style};

pub(crate) fn render(
    frame: &mut Frame<'_>,
    area: Rect,
    snapshot: &DashboardSnapshot,
    state: &UiState,
    detail: &Paragraph<'static>,
    palette: Palette,
) {
    if let Some(view) = &state.comparison {
        super::comparison::render(frame, area, view, palette);
        return;
    }
    if state.trace_view_mode == TraceViewMode::List {
        render_trace_list(frame, area, snapshot, state, palette);
        return;
    }

    let (area, sidebar) = super::findings::trace_areas(area, state);
    let finding = state.findings.opened();
    if let (Some(f), Some(side)) = (finding, sidebar) {
        super::findings::render_evidence(frame, side, f, palette);
    }
    let matches: HashSet<_> = finding
        .into_iter()
        .flat_map(|f| f.spans.iter().map(String::as_str))
        .collect();
    let [tree_area, detail_area] = geometry::trace_detail_sections(area, state.trace_split_pct);
    let tree_rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let window = trace_window(&snapshot.selected_trace);
    let tree_line_width = geometry::detail_viewport_width(tree_area);
    let tree_lines = snapshot
        .traces
        .get(state.selected_trace)
        .map(|trace| {
            let root_ok = finding.is_some()
                && snapshot.selected_trace.iter().any(|s| {
                    s.parent_span_id.is_empty() && style::status_label(&s.status_code) == "ok"
                });
            let mut header = trace_summary_lines(trace, root_ok, palette);
            if let Some(f) = finding
                && sidebar.is_none()
            {
                header[2] = Line::from(vec![
                    style::colored(format!("{}  ", f.observed), palette.warning),
                    style::plain(f.threshold.clone(), palette),
                    style::muted(format!("  ·  {}", f.evidence), palette),
                ]);
            }
            header
                .into_iter()
                .chain(build_trace_tree_lines(
                    &tree_rows,
                    state.selected_trace_span,
                    state.trace_focus == TraceFocus::TraceTree,
                    window,
                    tree_line_width,
                    palette,
                    &matches,
                ))
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| vec![style::muted("No trace selected yet.", palette).into()]);
    frame.render_widget(
        Paragraph::new(tree_lines)
            .scroll((
                u16::try_from(state.trace_tree_scroll).unwrap_or(u16::MAX),
                0,
            ))
            .block(style::panel_with_context(
                "Trace",
                &chrome::trace_tree_context(state),
                state.trace_focus == TraceFocus::TraceTree,
                palette,
            )),
        tree_area,
    );

    frame.render_widget(
        detail
            .clone()
            .scroll((state.trace_detail_scroll, 0))
            .block(style::panel(
                "Span",
                state.trace_focus == TraceFocus::TraceDetail,
                palette,
            )),
        detail_area,
    );
}

// Keep mouse targets aligned with the fixed-width action column.
const ACTION_WIDTH: u16 = 17;

pub(crate) fn trace_action_at(area: Rect, x: u16) -> Option<char> {
    let right = area.right().saturating_sub(2);
    if x >= right || area.width < 76 {
        return None;
    }
    match right - x {
        1..=7 => Some('b'),
        9..=ACTION_WIDTH => Some('c'),
        _ => None,
    }
}

fn render_trace_list(
    frame: &mut Frame<'_>,
    area: Rect,
    snapshot: &DashboardSnapshot,
    state: &UiState,
    palette: Palette,
) {
    let compact = area.width < 105;
    let rows: Vec<Row<'_>> = snapshot
        .traces
        .iter()
        .enumerate()
        .skip(state.trace_list_scroll)
        .take(geometry::table_viewport_height(area))
        .map(|(idx, trace)| {
            let pinned = state
                .baseline
                .as_ref()
                .is_some_and(|a| a.trace_id == trace.trace_id);
            let dot_color = if trace.error_count > 0 {
                palette.error
            } else {
                palette.success
            };
            let errors = if trace.error_count > 0 {
                style::colored(trace.error_count.to_string(), palette.error)
            } else {
                style::muted("0", palette)
            };
            let action = if pinned { " Follow  " } else { " Compare " };
            let pin = if pinned { " Unpin " } else { "  Pin  " };
            Row::new(vec![
                Cell::from(style::colored("●", dot_color)),
                Cell::from(style::muted(
                    if compact {
                        super::format::clock(trace.started_at_unix_nano)
                    } else {
                        super::format::local_time(trace.started_at_unix_nano)
                    },
                    palette,
                )),
                Cell::from(style::colored(
                    truncate(&trace.service_name, 16),
                    palette.accent,
                )),
                Cell::from(truncate(&simplify_wrapper_name(&trace.root_name), 60)),
                Cell::from(Line::from(trace.span_count.to_string()).right_aligned()),
                Cell::from(Line::from(errors).right_aligned()),
                Cell::from(Line::from(super::format::duration(trace.duration_ms)).right_aligned()),
                Cell::from(Line::from(vec![
                    Span::styled(
                        action,
                        Style::default()
                            .bg(if idx == state.selected_trace {
                                palette.accent
                            } else {
                                palette.surface
                            })
                            .fg(if idx == state.selected_trace {
                                palette.background
                            } else {
                                palette.accent
                            }),
                    ),
                    Span::raw(" "),
                    Span::styled(
                        pin,
                        Style::default().bg(palette.surface).fg(if pinned {
                            palette.warning
                        } else {
                            palette.foreground
                        }),
                    ),
                ])),
            ])
            .style(style::row(idx == state.selected_trace, palette))
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(1),
            Constraint::Length(if compact { 8 } else { 19 }),
            Constraint::Length(if compact { 12 } else { 16 }),
            Constraint::Min(7),
            Constraint::Length(5),
            Constraint::Length(4),
            Constraint::Length(8),
            Constraint::Length(ACTION_WIDTH),
        ],
    )
    .column_spacing(if compact { 1 } else { 2 })
    .header(
        Row::new(vec![
            Cell::from(""),
            Cell::from("time"),
            Cell::from("service"),
            Cell::from("root span"),
            Cell::from(Line::from("spans").right_aligned()),
            Cell::from(Line::from("errs").right_aligned()),
            Cell::from(Line::from("duration").right_aligned()),
            Cell::from(""),
        ])
        .style(style::header_row(palette)),
    )
    .block(style::panel_with_context(
        "Traces",
        &chrome::trace_list_context(state, snapshot.traces.len()),
        true,
        palette,
    ));
    frame.render_widget(table, area);
    if snapshot.traces.is_empty() {
        render_empty(
            frame,
            area,
            "No traces yet",
            "Point an OTLP exporter at http://127.0.0.1:4318 or grpc://127.0.0.1:4317.",
            palette,
        );
    }
}

fn trace_summary_lines(
    trace: &crate::domain::TraceSummary,
    root_ok: bool,
    palette: Palette,
) -> Vec<Line<'static>> {
    let status = if root_ok && trace.error_count > 0 {
        style::badge("ROOT OK", palette.success, palette)
    } else if trace.error_count > 0 {
        style::badge("ERROR", palette.error, palette)
    } else {
        style::badge("OK", palette.success, palette)
    };
    vec![
        Line::from(vec![
            style::strong(simplify_wrapper_name(&trace.root_name), palette),
            Span::raw("  "),
            status,
        ]),
        Line::from(vec![
            style::muted("service ", palette),
            style::colored(trace.service_name.clone(), palette.accent),
            style::muted("   duration ", palette),
            style::plain(super::format::duration(trace.duration_ms), palette),
            style::muted("   spans ", palette),
            style::plain(trace.span_count.to_string(), palette),
            style::muted("   errors ", palette),
            if trace.error_count > 0 {
                style::colored(trace.error_count.to_string(), palette.error)
            } else {
                style::plain("0", palette)
            },
            style::muted("   trace ", palette),
            style::muted(trace.trace_id.clone(), palette),
        ]),
        Line::raw(""),
    ]
}

/// A centered hint drawn inside an empty panel.
pub(crate) fn render_empty(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    hint: &str,
    palette: Palette,
) {
    let inner = area.inner(ratatui::layout::Margin::new(2, 1));
    if inner.height < 4 {
        return;
    }
    let top = inner.y + inner.height / 2 - 1;
    frame.render_widget(
        Paragraph::new(vec![
            Line::from(style::strong(title.to_string(), palette)).centered(),
            Line::from(style::muted(hint.to_string(), palette)).centered(),
        ])
        .wrap(Wrap { trim: true }),
        Rect::new(inner.x, top, inner.width, 3),
    );
}

pub(crate) fn trace_tree_rows<'a>(
    spans: &'a [SpanDetail],
    collapsed_span_ids: &HashSet<String>,
) -> Vec<TraceTreeRow<'a>> {
    let by_id: HashMap<_, _> = spans
        .iter()
        .enumerate()
        .map(|(index, span)| (span.span_id.as_str(), index))
        .collect();
    let mut children = vec![Vec::new(); spans.len()];
    let mut roots = Vec::new();
    for (index, span) in spans.iter().enumerate() {
        if !span.parent_span_id.is_empty()
            && let Some(&parent) = by_id.get(span.parent_span_id.as_str())
        {
            children[parent].push(index);
        } else {
            roots.push(index);
        }
    }
    sort_span_indexes(&mut roots, spans);
    for siblings in &mut children {
        sort_span_indexes(siblings, spans);
    }

    // Keep the full preorder for critical-path scoring, even below collapsed rows.
    // An explicit stack also handles deeply nested traces without recursion.
    let mut order = Vec::with_capacity(spans.len());
    let mut pending: Vec<_> = roots.iter().rev().map(|&i| (i, 0)).collect();
    while let Some((index, depth)) = pending.pop() {
        order.push((index, depth));
        pending.extend(children[index].iter().rev().map(|&i| (i, depth + 1)));
    }
    let critical = critical_path(&roots, spans, &children, &order);

    let mut rows = Vec::with_capacity(order.len());
    let mut collapsed_depth = None;
    for (index, depth) in order {
        if collapsed_depth.is_some_and(|parent| depth > parent) {
            continue;
        }
        let span = &spans[index];
        let has_children = !children[index].is_empty();
        let is_collapsed = has_children && collapsed_span_ids.contains(&span.span_id);
        collapsed_depth = is_collapsed.then_some(depth);
        rows.push(TraceTreeRow {
            depth,
            has_children,
            is_collapsed,
            is_critical: critical[index],
            span,
        });
    }
    rows
}

pub fn visible_trace_tree_len(snapshot: &DashboardSnapshot, state: &UiState) -> usize {
    trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans).len()
}

pub fn selected_trace_tree_span(
    snapshot: &DashboardSnapshot,
    state: &UiState,
) -> Option<(String, bool)> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    rows.get(state.selected_trace_span)
        .map(|row| (row.span.span_id.clone(), row.has_children))
}

pub(crate) fn selected_trace_span_detail<'a>(
    snapshot: &'a DashboardSnapshot,
    state: &UiState,
) -> Option<&'a SpanDetail> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    rows.get(state.selected_trace_span).map(|row| row.span)
}

pub fn previous_error_trace_index(snapshot: &DashboardSnapshot, state: &UiState) -> Option<usize> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let current = state.selected_trace_span.min(rows.len().saturating_sub(1));
    (0..current)
        .rev()
        .find(|index| rows[*index].span.status_code == "STATUS_CODE_ERROR")
}

pub fn next_error_trace_index(snapshot: &DashboardSnapshot, state: &UiState) -> Option<usize> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let start = state.selected_trace_span.saturating_add(1);
    (start..rows.len()).find(|index| rows[*index].span.status_code == "STATUS_CODE_ERROR")
}

pub fn parent_trace_index(snapshot: &DashboardSnapshot, state: &UiState) -> Option<usize> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let row = rows.get(state.selected_trace_span)?;
    if row.span.parent_span_id.is_empty() {
        return None;
    }

    rows.iter()
        .position(|candidate| candidate.span.span_id == row.span.parent_span_id)
}

pub fn root_trace_index(snapshot: &DashboardSnapshot, state: &UiState) -> Option<usize> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    rows.get(..=state.selected_trace_span)?
        .iter()
        .rposition(|row| row.depth == 0)
}

pub fn first_llm_trace_index(snapshot: &DashboardSnapshot, state: &UiState) -> Option<usize> {
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    rows.iter().position(|row| row.span.llm.is_some())
}

pub(crate) fn trace_tree_hit(
    snapshot: &DashboardSnapshot,
    state: &UiState,
    area: Rect,
    column: u16,
    row: u16,
) -> Option<(usize, bool)> {
    let content_top = area.y.saturating_add(1);
    let content_bottom = area.y.saturating_add(area.height).saturating_sub(1);
    if row < content_top || row >= content_bottom {
        return None;
    }

    let content_row = usize::from(row - content_top);
    let tree_index = state
        .trace_tree_scroll
        .saturating_add(content_row)
        .saturating_sub(3);
    let rows = trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    let tree_row = rows.get(tree_index)?;
    // One border column plus one column of panel padding precede the tree text.
    let disclosure_end = area
        .x
        .saturating_add(2)
        .saturating_add(u16::try_from(tree_row.depth.saturating_mul(2) + 2).unwrap_or(u16::MAX));
    let clicked_disclosure = tree_row.has_children && column < disclosure_end;
    Some((tree_index, clicked_disclosure))
}

pub(crate) fn trace_tree_selected_line(state: &UiState, tree_rows: &[TraceTreeRow]) -> usize {
    const TREE_HEADER_LINES: usize = 3;
    if tree_rows.is_empty() {
        return 0;
    }
    TREE_HEADER_LINES
        + state
            .selected_trace_span
            .min(tree_rows.len().saturating_sub(1))
}

pub(crate) fn trace_tree_total_lines(tree_rows: &[TraceTreeRow], no_trace_selected: bool) -> usize {
    if no_trace_selected {
        1
    } else {
        3 + tree_rows.len()
    }
}

pub(crate) fn trace_window(spans: &[SpanDetail]) -> TraceWindow {
    let start_unix_nano = spans
        .iter()
        .map(|span| span.start_time_unix_nano)
        .min()
        .unwrap_or_default();
    let end_unix_nano = spans
        .iter()
        .map(|span| span.end_time_unix_nano)
        .max()
        .unwrap_or(start_unix_nano);

    TraceWindow {
        start_unix_nano,
        end_unix_nano,
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TraceWindow {
    start_unix_nano: i64,
    end_unix_nano: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct TraceTreeRow<'a> {
    pub(crate) depth: usize,
    pub(crate) has_children: bool,
    pub(crate) is_collapsed: bool,
    pub(crate) is_critical: bool,
    pub(crate) span: &'a SpanDetail,
}

impl TraceTreeRow<'_> {
    fn disclosure(&self) -> &'static str {
        if self.has_children {
            if self.is_collapsed { "▸ " } else { "▾ " }
        } else {
            "    "
        }
    }
}

pub(crate) fn build_trace_tree_lines(
    rows: &[TraceTreeRow],
    selected_index: usize,
    tree_focused: bool,
    trace_window: TraceWindow,
    line_width: usize,
    palette: Palette,
    matches: &HashSet<&str>,
) -> Vec<Line<'static>> {
    if rows.is_empty() {
        return vec![Line::raw("No spans recorded for this trace.")];
    }

    let timeline_width = (line_width * 3 / 10).clamp(10, 48);
    let duration_width = 8;

    rows.iter()
        .enumerate()
        .map(|(index, row)| {
            let selection_style = if index == selected_index {
                Style::default().bg(if tree_focused {
                    palette.selection
                } else {
                    palette.surface
                })
            } else {
                Style::default()
            };
            let indent = "  ".repeat(row.depth);
            let matched = matches.contains(row.span.span_id.as_str());
            let mut prefix = format!("{indent}{}", row.disclosure());
            if matched {
                if prefix.starts_with(' ') {
                    prefix.replace_range(..1, "•");
                } else {
                    prefix.insert_str(0, "• ");
                }
            }
            let duration = super::format::duration(row.span.duration_ms);
            let display_name = trace_row_display_name(row.span);
            let mut badges = trace_row_badges(row.span);
            if row.is_critical {
                badges.push(TraceRowBadge {
                    label: "hot path".to_string(),
                });
            }
            let selected = index == selected_index;
            let name_style = if is_low_signal_wrapper_span(row.span) {
                let mut style = Style::default().fg(palette.muted).patch(selection_style);
                if row.is_critical {
                    style = style.add_modifier(ratatui::prelude::Modifier::BOLD);
                }
                style
            } else {
                let mut style = Style::default()
                    .fg(palette.foreground)
                    .patch(selection_style);
                if row.is_critical {
                    style = style.add_modifier(ratatui::prelude::Modifier::BOLD);
                }
                style
            };
            let name_style = if selected {
                name_style.add_modifier(ratatui::prelude::Modifier::BOLD)
            } else {
                name_style
            };
            // The name and badges share what the waterfall and duration leave. The name keeps
            // most of it; badges shrink first so the waterfall column never moves.
            let budget = line_width
                .saturating_sub(prefix.chars().count() + timeline_width + duration_width + 2);
            let name_length = display_name.chars().count();
            let wanted_badges = badges
                .iter()
                .map(|badge| badge.label.chars().count() + 3)
                .sum::<usize>();
            let name_width =
                name_length.min(budget.saturating_sub(wanted_badges).max(budget * 3 / 5));
            let badges = fit_badges(badges, budget.saturating_sub(name_width));
            let badge_width = badges
                .iter()
                .map(|badge| badge.label.chars().count() + 3)
                .sum::<usize>();
            let name = truncate(&display_name, name_width);
            let rendered_width = prefix.chars().count()
                + name.chars().count()
                + badge_width
                + timeline_width
                + duration_width
                + 1;
            let spacer = " ".repeat(line_width.saturating_sub(rendered_width));
            let timeline = waterfall_bar(trace_window, row, timeline_width);

            let mut spans = vec![
                Span::styled(
                    prefix,
                    Style::default()
                        .fg(if matched {
                            palette.warning
                        } else {
                            palette.muted
                        })
                        .patch(selection_style),
                ),
                Span::styled(
                    name,
                    if matched {
                        name_style.fg(palette.warning)
                    } else {
                        name_style
                    },
                ),
            ];
            spans.extend(render_badges(&badges, selection_style, palette));
            spans.extend([
                Span::styled(spacer, selection_style),
                Span::styled(
                    timeline.before,
                    Style::default().fg(palette.border).patch(selection_style),
                ),
                Span::styled(
                    timeline.active,
                    Style::default()
                        .fg(if row.span.status_code == "STATUS_CODE_ERROR" {
                            palette.error
                        } else if matched || row.is_critical {
                            palette.warning
                        } else {
                            palette.accent
                        })
                        .patch(selection_style),
                ),
                Span::styled(
                    timeline.after,
                    Style::default().fg(palette.border).patch(selection_style),
                ),
                Span::raw(" "),
                Span::styled(
                    format!("{duration:>duration_width$}"),
                    Style::default()
                        .fg(palette.foreground)
                        .patch(selection_style),
                ),
            ]);
            Line::from(spans)
        })
        .collect()
}

#[derive(Debug, Clone)]
pub(crate) struct TraceRowBadge {
    pub(crate) label: String,
}

/// Keeps badges in order within `width` columns, truncating the first that does not fit and
/// dropping the rest.
fn fit_badges(badges: Vec<TraceRowBadge>, width: usize) -> Vec<TraceRowBadge> {
    let mut remaining = width;
    let mut fitted = Vec::new();
    for badge in badges {
        let needed = badge.label.chars().count() + 3;
        if needed <= remaining {
            remaining -= needed;
            fitted.push(badge);
        } else {
            if remaining >= 8 {
                fitted.push(TraceRowBadge {
                    label: truncate(&badge.label, remaining - 3),
                });
            }
            break;
        }
    }
    fitted
}

fn render_badges(
    badges: &[TraceRowBadge],
    selection_style: Style,
    palette: Palette,
) -> Vec<Span<'static>> {
    badges
        .iter()
        .map(|badge| {
            let color = match badge.label.as_str() {
                "ERR" => palette.error,
                "hot path" => palette.warning,
                label if label.starts_with("LLM") => palette.accent,
                _ => palette.success,
            };
            Span::styled(
                format!(" [{}]", badge.label),
                Style::default().fg(color).patch(selection_style),
            )
        })
        .collect()
}

pub(crate) fn trace_row_display_name(span: &SpanDetail) -> String {
    if let Some(tool_name) = span_tool_name(span)
        && is_generic_tool_wrapper_name(&span.span_name)
    {
        return tool_name;
    }

    simplify_wrapper_name(&span.span_name)
}

pub(crate) fn trace_row_badges(span: &SpanDetail) -> Vec<TraceRowBadge> {
    let mut badges = Vec::new();

    if span.status_code == "STATUS_CODE_ERROR" {
        badges.push(TraceRowBadge {
            label: "ERR".to_string(),
        });
    }

    if let Some(tool_name) = span_tool_name(span) {
        badges.push(TraceRowBadge {
            label: format!("tool {tool_name}"),
        });
    }

    if let Some(llm) = &span.llm {
        if let Some(model) = llm.model.as_deref().filter(|model| !model.is_empty()) {
            badges.push(TraceRowBadge {
                // Proxy routes like `litellm_proxy/vllm/<model>` keep only the model; the span
                // detail shows the full ID.
                label: format!("LLM {}", model.rsplit('/').next().unwrap_or(model)),
            });
        } else if !is_low_signal_wrapper_span(span) {
            badges.push(TraceRowBadge {
                label: "LLM".to_string(),
            });
        }
    }

    badges
}

fn span_tool_name(span: &SpanDetail) -> Option<String> {
    span.attributes
        .get("tool.name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            span.llm
                .as_ref()
                .and_then(|llm| llm.tool_name.as_deref())
                .filter(|name| !name.is_empty())
                .map(ToString::to_string)
        })
}

fn is_generic_tool_wrapper_name(name: &str) -> bool {
    let normalized = name.to_ascii_lowercase();
    normalized.contains("running tool")
        || normalized.contains("running tools")
        || normalized == "tool"
        || normalized.contains("tool call")
}

fn simplify_wrapper_name(name: &str) -> String {
    if let Some(prefix) = name.strip_suffix(" {name}") {
        return prefix.to_string();
    }
    if let Some(prefix) = name.strip_suffix(" {task}") {
        return prefix.to_string();
    }
    if let Some(prefix) = name.strip_prefix("case: {")
        && prefix.ends_with('}')
    {
        return "case".to_string();
    }
    if let Some(prefix) = name.strip_prefix("evaluator: {")
        && prefix.ends_with('}')
    {
        return "evaluator".to_string();
    }
    if let Some(prefix) = name.strip_prefix("Prompt: ") {
        return prefix.to_string();
    }

    name.to_string()
}

fn is_low_signal_wrapper_span(span: &SpanDetail) -> bool {
    let normalized = simplify_wrapper_name(&span.span_name).to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "evaluate" | "case" | "execute" | "agent run" | "running output function" | "evaluator"
    ) || span.span_name.starts_with("Prompt: ")
}

fn critical_path(
    roots: &[usize],
    spans: &[SpanDetail],
    children: &[Vec<usize>],
    order: &[(usize, usize)],
) -> Vec<bool> {
    // In reverse preorder each child's cost is known before its parent's.
    let mut costs = vec![0_i64; spans.len()];
    for &(index, _) in order.iter().rev() {
        let child_cost = children[index].iter().map(|&i| costs[i]).max().unwrap_or(0);
        costs[index] =
            exclusive_span_nanos(index, spans, &children[index]).saturating_add(child_cost);
    }

    let mut path = vec![false; spans.len()];
    let mut candidates = roots;
    while let Some(&index) = candidates.iter().max_by(|&&a, &&b| {
        let (left, right) = (&spans[a], &spans[b]);
        costs[a]
            .cmp(&costs[b])
            .then(left.end_time_unix_nano.cmp(&right.end_time_unix_nano))
            .then(left.duration_ms.total_cmp(&right.duration_ms))
            .then(right.start_time_unix_nano.cmp(&left.start_time_unix_nano))
            .then(left.span_name.cmp(&right.span_name))
    }) {
        path[index] = true;
        candidates = &children[index];
    }
    path
}

fn exclusive_span_nanos(span_index: usize, spans: &[SpanDetail], children: &[usize]) -> i64 {
    let span = &spans[span_index];
    let span_start = span.start_time_unix_nano;
    let span_end = span.end_time_unix_nano.max(span_start);
    let span_duration = span_end.saturating_sub(span_start);

    let mut covered = 0_i64;
    let mut current_start = None;
    let mut current_end = 0_i64;

    for child_index in children {
        let child = &spans[*child_index];
        let child_start = child.start_time_unix_nano.max(span_start);
        let child_end = child.end_time_unix_nano.min(span_end);
        if child_end <= child_start {
            continue;
        }

        match current_start {
            None => {
                current_start = Some(child_start);
                current_end = child_end;
            }
            Some(start) if child_start > current_end => {
                covered = covered.saturating_add(current_end.saturating_sub(start));
                current_start = Some(child_start);
                current_end = child_end;
            }
            Some(_) => {
                current_end = current_end.max(child_end);
            }
        }
    }

    if let Some(start) = current_start {
        covered = covered.saturating_add(current_end.saturating_sub(start));
    }

    span_duration.saturating_sub(covered)
}

fn sort_span_indexes(indexes: &mut [usize], spans: &[SpanDetail]) {
    indexes.sort_by(|left, right| {
        let left_span = &spans[*left];
        let right_span = &spans[*right];
        left_span
            .start_time_unix_nano
            .cmp(&right_span.start_time_unix_nano)
            .then(
                left_span
                    .end_time_unix_nano
                    .cmp(&right_span.end_time_unix_nano),
            )
            .then(left_span.span_name.cmp(&right_span.span_name))
    });
}

pub(crate) struct WaterfallBar {
    pub(crate) before: String,
    pub(crate) active: String,
    pub(crate) after: String,
}

pub(crate) fn waterfall_bar(
    trace_window: TraceWindow,
    row: &TraceTreeRow,
    width: usize,
) -> WaterfallBar {
    if width == 0 {
        return WaterfallBar {
            before: String::new(),
            active: String::new(),
            after: String::new(),
        };
    }

    let total = (trace_window.end_unix_nano - trace_window.start_unix_nano).max(1) as f64;
    let start = (row.span.start_time_unix_nano - trace_window.start_unix_nano).max(0) as f64;
    let end = (row.span.end_time_unix_nano - trace_window.start_unix_nano).max(0) as f64;

    // A zero-duration span at the end still occupies the last cell.
    let left = (((start / total) * width as f64).floor() as usize).min(width - 1);
    let mut right = ((end / total) * width as f64).ceil() as usize;
    right = right.clamp(left.saturating_add(1), width);

    WaterfallBar {
        before: "─".repeat(left),
        active: "━".repeat(right.saturating_sub(left)),
        after: "─".repeat(width.saturating_sub(right)),
    }
}

//! The Overview list and the evidence panel share the same finding and selection.
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Paragraph, Wrap},
};

use super::{Palette, UiState, format, geometry, style};
use crate::{
    domain::truncate,
    findings::{Finding, Findings},
};

pub(crate) struct OverviewAreas {
    pub tiles: Rect,
    pub services: Rect,
    pub attention: Rect,
    pub findings: Rect,
    pub bottom: Rect,
}

pub(crate) fn areas(body: Rect) -> OverviewAreas {
    let [tiles, middle, bottom] = Layout::vertical([
        Constraint::Length(4),
        Constraint::Min(10),
        Constraint::Length((body.height / 3).max(5)),
    ])
    .areas(body);
    let [left, findings] =
        Layout::horizontal([Constraint::Percentage(43), Constraint::Percentage(57)]).areas(middle);
    let [services, attention] =
        Layout::vertical([Constraint::Percentage(50), Constraint::Percentage(50)]).areas(left);
    OverviewAreas {
        tiles,
        services,
        attention,
        findings,
        bottom,
    }
}

struct Window {
    start: usize,
    count: usize,
    header: bool,
    expanded: bool,
}
fn window(area: Rect, view: &Findings) -> Window {
    let expanded = area.height >= 15 && area.width >= 58;
    let header = area.width >= 54 && area.height >= 12;
    let capacity = usize::from(area.height)
        .saturating_sub(2 + usize::from(header) + if expanded { 11 } else { 4 })
        .max(1);
    let count = view.items.len().min(capacity);
    let start = geometry::follow_selected_offset(0, view.items.len(), view.selected, count);
    Window {
        start,
        count,
        header,
        expanded,
    }
}

pub(crate) fn hit(body: Rect, x: u16, y: u16, view: &Findings) -> Option<usize> {
    let area = areas(body).findings;
    if !geometry::contains(area, x, y) || view.items.is_empty() {
        return None;
    }
    let w = window(area, view);
    if y + 2 == area.bottom() {
        return Some(view.selected);
    }
    let row = usize::from(y.checked_sub(area.y + 1 + u16::from(w.header))?);
    (row < w.count).then_some(w.start + row)
}

pub(crate) fn render_list(frame: &mut Frame<'_>, area: Rect, view: &Findings, p: Palette) {
    let Some(f) = view.current() else { return };
    let w = window(area, view);
    let width = geometry::detail_viewport_width(area);
    let tag_width = if width >= 62 { 10 } else { 0 };
    let time_width = if width >= 75 { 10 } else { 0 };
    let name_width = width.saturating_sub(22).min(19);
    let op_width = width.saturating_sub(name_width + 16 + tag_width + time_width);
    let tag_header = if tag_width > 0 { "rule      " } else { "" };
    let time_header = if time_width > 0 { "      time" } else { "" };
    let mut lines = vec![];
    if w.header {
        lines.push(Line::styled(
            format!(
                "  {tag_header}{:<name_width$} {:<op_width$} {:>12}{time_header}",
                "finding", "operation", "observed"
            ),
            style::header_row(p),
        ));
    }
    for index in w.start..w.start + w.count {
        let item = &view.items[index];
        let selected = view.selected == index;
        let color = if item.tag == "CHILD" {
            p.error
        } else {
            p.warning
        };
        let mut row = vec![style::colored(if selected { "▸ " } else { "  " }, p.accent)];
        if tag_width > 0 {
            row.push(style::badge(item.tag, color, p));
            row.push(style::plain(" ".repeat(tag_width - item.tag.len() - 2), p));
        }
        row.extend([
            style::plain(
                format!("{:<name_width$} ", truncate(item.title, name_width)),
                p,
            ),
            style::colored(
                format!("{:<op_width$} ", truncate(&item.operation, op_width)),
                p.accent,
            ),
            style::colored(format!("{:>12}", truncate(&item.observed, 12)), color),
        ]);
        if time_width > 0 {
            row.push(style::muted(
                format!("  {}", format::clock(item.started)),
                p,
            ));
        }
        lines.push(Line::from(row).style(style::row(selected, p)));
    }
    if w.expanded {
        lines.push(Line::from(style::colored("─".repeat(width), p.border)));
    }
    lines.push(Line::from(vec![
        style::strong(truncate(&f.service, 20), p),
        style::muted(" · ", p),
        style::plain(truncate(&f.operation, width.saturating_sub(23)), p),
    ]));
    if w.expanded {
        lines.push(Line::raw(""));
        lines.push(style::field(
            "Observed",
            style::strong(&f.observed, p),
            9,
            p,
        ));
    }
    for (label, text) in [("Threshold", &f.threshold), ("Evidence", &f.evidence)] {
        lines.push(style::field(
            label,
            style::plain(truncate(text, width.saturating_sub(11)), p),
            9,
            p,
        ));
    }
    if w.expanded {
        lines.push(Line::raw(""));
        lines.push(Line::from(vec![
            style::colored("Hypothesis  ", p.accent),
            style::plain(f.hypothesis, p),
        ]));
    }
    let context = format!("{}/{} · recent traces", view.selected + 1, view.items.len());
    let panel = style::panel_with_context("Findings", &[context], true, p);
    let mut inner = panel.inner(area);
    frame.render_widget(panel, area);
    if inner.height == 0 {
        return;
    }
    inner.height -= 1;
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), inner);
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            style::colored("↵ Inspect spans", p.accent),
            style::muted(
                format!("  ·  {}", truncate(&f.trace_id, width.saturating_sub(21))),
                p,
            ),
        ])),
        Rect::new(inner.x, inner.bottom(), inner.width, 1),
    );
}

pub(crate) fn trace_areas(body: Rect, state: &UiState) -> (Rect, Option<Rect>) {
    if state.findings.opened().is_none() || body.width < 110 {
        return (body, None);
    }
    let [trace, side] = Layout::horizontal([
        Constraint::Min(70),
        Constraint::Length((body.width / 3).clamp(39, 55)),
    ])
    .areas(body);
    (trace, Some(side))
}

pub(crate) fn render_evidence(frame: &mut Frame<'_>, area: Rect, f: &Finding, p: Palette) {
    let mut lines = vec![
        Line::from(style::badge(f.title, p.warning, p)),
        Line::from(style::strong(f.operation.clone(), p)),
        Line::from(style::muted(f.service.clone(), p)),
    ];
    for (label, value) in [
        ("Observed", f.observed.as_str()),
        ("Threshold", &f.threshold),
        ("Evidence", &f.evidence),
        ("Hypothesis", f.hypothesis),
    ] {
        lines.extend([
            Line::raw(""),
            style::section(label, p),
            Line::raw(value.to_string()),
        ]);
    }
    lines.extend([
        Line::raw(""),
        Line::from(style::muted("n/N  next/previous match", p)),
        Line::from(style::muted("Esc  back to Overview", p)),
    ]);
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: true })
            .block(style::panel("Finding", false, p)),
        area,
    );
}

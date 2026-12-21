use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Cell, Paragraph, Row, Table, Wrap},
};

use super::{ComparisonView, Palette, format, geometry, style};
use crate::compare::{Change, Group, Measurement, Report, Request, Row as Diff, Summary};

// The same geometry drives both the rendered actions and their mouse targets.
fn sections(body: Rect, view: &ComparisonView) -> [Rect; 3] {
    let [_, area, _] = Layout::horizontal([
        Constraint::Fill(1),
        Constraint::Max(100),
        Constraint::Fill(1),
    ])
    .areas(body);
    let extra = view
        .report()
        .and_then(|r| r.b.as_ref().map(|b| (r, b)))
        .map_or(0, |(r, b)| {
            u16::from(r.a.incomplete.is_some())
                + u16::from(b.incomplete.is_some())
                + u16::from(r.a.service != b.service || r.a.operation != b.operation)
        });
    let [bar, info, mut list] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(7 + extra),
        Constraint::Min(4),
    ])
    .areas(area);
    if !view.revealed {
        let rows = u16::try_from(selection(view).1).unwrap_or(u16::MAX);
        list.height = list.height.min(rows.saturating_add(2).max(4));
    }
    [bar, info, list]
}

fn selection(view: &ComparisonView) -> (usize, usize) {
    match (view.call, view.current_group()) {
        (Some(i), Some(group)) => (i, group.rows.len()),
        _ => (view.group, view.report().map_or(0, |r| r.groups.len())),
    }
}

fn offset(area: Rect, view: &ComparisonView) -> usize {
    let height = geometry::detail_viewport_height(area);
    let (index, len) = selection(view);
    index
        .saturating_sub(height / 2)
        .min(len.saturating_sub(height))
}

pub(crate) fn click(view: &mut ComparisonView, body: Rect, x: u16, y: u16) -> bool {
    let [bar, _, list] = sections(body, view);
    if geometry::contains(bar, x, y) && x < bar.x + 8 {
        return !view.back();
    }
    if !view.revealed && geometry::contains(list, x, y) && y > list.y && y + 1 < list.bottom() {
        let i = offset(list, view) + usize::from(y - list.y - 1);
        if i < selection(view).1 {
            view.select(i);
            // Never expose recorded values by just selecting a row.
            if x >= list.right().saturating_sub(16) && x < list.right().saturating_sub(2) {
                view.expand();
            }
        }
    }
    false
}

pub(crate) fn navigate(view: &mut ComparisonView, delta: isize) {
    if view.revealed {
        view.scroll = view.scroll.saturating_add_signed(delta as i16);
    } else {
        let (i, len) = selection(view);
        view.select(i.saturating_add_signed(delta).min(len.saturating_sub(1)));
    }
}

pub(crate) fn sync_scroll(view: &mut ComparisonView, body: Rect, palette: Palette) {
    if view.revealed
        && let Some(row) = view.current_row()
    {
        let [_, _, area] = sections(body, view);
        let height = Paragraph::new(detail(row, palette))
            .wrap(Wrap { trim: false })
            .line_count(geometry::detail_viewport_width(area) as u16);
        view.scroll =
            geometry::clamp_scroll(view.scroll, height, geometry::detail_viewport_height(area));
    }
}

pub(crate) fn render(frame: &mut Frame<'_>, body: Rect, view: &ComparisonView, p: Palette) {
    let [bar, summary, list] = sections(body, view);
    let mode = match view.request {
        Request::Previous(_) => "Compared with the previous matching request",
        Request::Follow(_) => "Following new requests against your pin",
        Request::Pair { .. } => "Compared with your pinned request",
    };
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            style::badge("‹ Back", p.accent, p),
            style::muted(format!("   {mode}"), p),
        ])),
        bar,
    );
    let report = match view.result.as_deref() {
        Some(Ok(report)) => report,
        other => {
            let message = match other {
                Some(Err(e)) => e.as_str(),
                _ => "Finding a matching request…",
            };
            frame.render_widget(
                Paragraph::new(style::plain(message, p))
                    .wrap(Wrap { trim: false })
                    .block(style::panel("Compare requests", false, p)),
                summary,
            );
            return;
        }
    };
    let a = &report.a;
    let Some(b) = &report.b else {
        frame.render_widget(
            Paragraph::new(vec![
                style::section(&format!("Waiting for another {}", a.operation), p),
                Line::raw(""),
                Line::from(style::plain(
                    format!(
                        "Run the request again in {}. The comparison will appear here.",
                        a.service
                    ),
                    p,
                )),
                Line::from(style::muted(
                    "Or go back and click Compare on another row.",
                    p,
                )),
            ])
            .wrap(Wrap { trim: false })
            .block(style::panel("Pinned request", false, p)),
            summary,
        );
        return;
    };
    render_summary(frame, summary, a, b, p);
    if report.groups.is_empty() {
        frame.render_widget(
            Paragraph::new(style::plain(
                "No recorded differences between these requests.",
                p,
            ))
            .block(style::panel("What changed", false, p)),
            list,
        );
        return;
    }
    if view.revealed
        && let Some(row) = view.current_row()
    {
        frame.render_widget(
            Paragraph::new(detail(row, p))
                .wrap(Wrap { trim: false })
                .scroll((view.scroll, 0))
                .block(style::panel(&row.operation, true, p)),
            list,
        );
        return;
    }

    let (selected, len) = selection(view);
    let group = &report.groups[view.group];
    let title = if view.call.is_some() {
        format!(
            "{}  ·  Repeated calls may be paired differently",
            report.rows[group.rows.start].operation
        )
    } else {
        "What changed".into()
    };
    let rows = (offset(list, view)..len)
        .take(geometry::detail_viewport_height(list))
        .map(|i| {
            let (row, group) = if view.call.is_some() {
                (&report.rows[group.rows.start + i], None)
            } else {
                let g = &report.groups[i];
                (&report.rows[g.rows.start], Some(g))
            };
            let name = if group.is_none() {
                format!("Call {}", row.occurrence)
            } else {
                row.operation.clone()
            };
            let (description, color) = describe(report, row, group, p);
            let action = if group.is_some_and(|g| g.rows.len() > 1) {
                "Show calls"
            } else if row.fields.is_empty() {
                "Details"
            } else {
                "Show values"
            };
            let active = selected == i;
            Row::new(vec![
                Cell::from(style::strong(format!("  {name}"), p)),
                Cell::from(style::colored(description, color)),
                Cell::from(
                    Line::from(style::badge(
                        &format!("{action:^12}"),
                        if active { p.accent } else { p.muted },
                        p,
                    ))
                    .right_aligned(),
                ),
            ])
            .style(style::row(active, p))
        });
    let context = if len > geometry::detail_viewport_height(list) {
        vec![format!("{} of {len}", selected + 1)]
    } else {
        vec![]
    };
    let table = Table::new(
        rows,
        [
            Constraint::Percentage(32),
            Constraint::Fill(1),
            Constraint::Length(14),
        ],
    )
    .block(style::panel_with_context(&title, &context, true, p));
    frame.render_widget(table, list);
}

fn time(ms: f64) -> String {
    if (1.0..1000.0).contains(&ms) {
        format!("{} ms", format::number(ms))
    } else {
        format::duration(ms)
    }
}

fn timing(before: Option<f64>, after: Option<f64>) -> String {
    match (before, after) {
        (Some(a), Some(b)) if a != b => format!(
            "{} {}",
            time((b - a).abs()),
            if b > a { "slower" } else { "faster" }
        ),
        (Some(_), Some(_)) => "Same duration".into(),
        _ => "Timing missing".into(),
    }
}

fn describe(
    report: &Report,
    row: &Diff,
    group: Option<&Group>,
    p: Palette,
) -> (String, ratatui::style::Color) {
    if let Some(g) = group
        && g.rows.len() > 1
    {
        let (a, b) = (g.before, g.after);
        let change = if a == b {
            let changed = report.rows[g.rows.clone()]
                .iter()
                .filter(|r| r.change == Change::Changed)
                .count();
            format!("{changed} changed · uncertain pairing")
        } else {
            let n = a.abs_diff(b);
            let unit = if n == 1 { "call" } else { "calls" };
            let direction = if b > a { "extra" } else { "fewer" };
            format!("{n} {direction} {unit}")
        };
        return (format!("{change}   ({a} → {b})"), p.warning);
    }
    let failed = row
        .fields
        .iter()
        .any(|f| f.name == "Status" && f.b.as_deref().is_some_and(|s| s.ends_with("ERROR")));
    let duration = row.after.or(row.before).map(time).unwrap_or_default();
    match row.change {
        Change::Added if failed => (format!("New call failed · {duration}"), p.error),
        Change::Added => (format!("New call · {duration}"), p.success),
        Change::Removed => (format!("Removed · was {duration}"), p.muted),
        Change::Same => ("Unchanged · uncertain pairing".into(), p.muted),
        Change::Changed if failed => ("Now failing".into(), p.error),
        Change::Changed => {
            let mut changes = vec![];
            if row.before != row.after {
                changes.push(timing(row.before, row.after));
            }
            if !row.fields.is_empty() {
                changes.push(if row.fields.len() == 1 {
                    "1 field changed".into()
                } else {
                    format!("{} fields changed", row.fields.len())
                });
            }
            (changes.join(" · "), p.foreground)
        }
    }
}

fn measured<T>(m: &Measurement<T>, calls: usize, value: String) -> String {
    if m.reported == 0 {
        "missing".into()
    } else if m.reported < calls {
        format!("{value} partial")
    } else {
        value
    }
}

fn render_summary(frame: &mut Frame<'_>, area: Rect, a: &Summary, b: &Summary, p: Palette) {
    let title = format!("{}   ·   {}", b.operation, b.service);
    let mut headline = vec![style::strong(timing(a.elapsed, b.elapsed), p)];
    if a.errors != b.errors {
        let n = a.errors.abs_diff(b.errors);
        let direction = if b.errors > a.errors { "more" } else { "fewer" };
        let unit = if n == 1 { "error" } else { "errors" };
        headline.push(style::colored(
            format!("    {n} {direction} {unit}"),
            if b.errors > a.errors {
                p.error
            } else {
                p.success
            },
        ));
    }
    let mut lines = vec![
        Line::from(headline),
        Line::raw(""),
        Line::from(style::muted(
            format!(
                "{:<8}{:<11}{:>11}{:>8}{:>8}{:>13}{:>17}",
                "", "Time", "Duration", "Calls", "Errors", "Tokens", "Reported cost"
            ),
            p,
        )),
    ];
    for (label, s) in [("Before", a), ("After", b)] {
        let elapsed = s.elapsed.map_or_else(|| "missing".into(), time);
        let tokens = measured(&s.tokens, s.llm_calls, s.tokens.total.to_string());
        let cost = measured(&s.cost, s.llm_calls, format::cost(Some(s.cost.total)));
        lines.push(Line::from(vec![
            style::strong(format!("{label:<8}"), p),
            style::muted(format!("{:<11}", format::clock(s.start)), p),
            style::plain(
                format!(
                    "{elapsed:>11}{:>8}{:>8}{tokens:>13}{cost:>17}",
                    s.calls, s.errors
                ),
                p,
            ),
        ]));
    }
    if a.service != b.service || a.operation != b.operation {
        lines.push(Line::from(style::muted(
            format!("Before was {} in {}", a.operation, a.service),
            p,
        )));
    }
    for (label, s) in [("Before", a), ("After", b)] {
        if let Some(reason) = s.incomplete {
            lines.push(Line::from(style::colored(
                format!("{label} is incomplete · {reason}"),
                p.warning,
            )));
        }
    }
    frame.render_widget(
        Paragraph::new(lines).block(style::panel(title, false, p)),
        area,
    );
}

fn detail(row: &Diff, p: Palette) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(style::colored(&row.service, p.accent))];
    if let Some(parent) = &row.parent {
        lines.push(style::field("Called by", style::plain(parent, p), 9, p));
    }
    if row.ambiguous {
        lines.push(Line::from(style::colored(
            "These calls look alike. The pairing is uncertain.",
            p.warning,
        )));
    }
    for (side, duration) in [("Before", row.before), ("After", row.after)] {
        lines.push(style::field(
            side,
            style::plain(duration.map_or_else(|| "No call".into(), time), p),
            9,
            p,
        ));
    }
    for field in &row.fields {
        lines.push(Line::raw(""));
        lines.push(style::section(&field.name, p));
        for (side, value) in [("Before", &field.a), ("After", &field.b)] {
            for (i, line) in value
                .as_deref()
                .unwrap_or("Not recorded")
                .split('\n')
                .enumerate()
            {
                lines.push(style::field(
                    if i == 0 { side } else { "" },
                    style::plain(line, p),
                    7,
                    p,
                ));
            }
        }
    }
    lines
}

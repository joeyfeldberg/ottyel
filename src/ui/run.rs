use super::{Palette, UiState, format, style};
use crate::domain::{
    run::{self, Change, Kind, Run, Step},
    truncate,
};
use crossterm::event::KeyCode;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Paragraph, Wrap},
};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Pin {
    trace: String,
    data: Arc<Run>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct View {
    pub trace: String,
    pub pair: Option<String>,
    pin: Option<Pin>,
    pub result: Option<Result<Arc<Run>, String>>,
    pub selected: usize,
    pub revealed: bool,
    scroll: u16,
    changes: Arc<Vec<Change>>,
    baseline: bool,
    pub help: bool,
}

impl View {
    pub fn new(trace: String) -> Self {
        Self {
            trace,
            pair: None,
            pin: None,
            result: None,
            selected: 0,
            revealed: false,
            scroll: 0,
            changes: Arc::default(),
            baseline: false,
            help: false,
        }
    }
    pub fn load(&mut self, result: Result<Run, String>, pin: Option<&Pin>) {
        if let (Some(pin), Ok(run)) = (pin, &result) {
            self.changes = Arc::new(run::compare(&pin.data, run));
        }
        self.pin = pin.cloned();
        self.result = Some(result.map(Arc::new));
    }
    pub fn fetch(&mut self, query: &crate::query::QueryService, pin: Option<Pin>) {
        let baseline = if let Some(id) = &self.pair {
            match query.agent_run(id) {
                Ok(run) => Some(Pin {
                    trace: id.clone(),
                    data: Arc::new(run),
                }),
                Err(e) => {
                    self.result = Some(Err(e.to_string()));
                    return;
                }
            }
        } else {
            pin
        };
        self.load(
            query.agent_run(&self.trace).map_err(|e| e.to_string()),
            baseline.as_ref(),
        );
    }
    fn select(&mut self, index: usize) {
        self.selected = index;
        self.revealed = false;
        self.scroll = 0;
    }
    fn change_index(&self) -> Option<usize> {
        self.changes
            .iter()
            .position(|c| if self.baseline { c.before } else { c.after } == Some(self.selected))
    }
    fn jump(&mut self, index: usize) {
        let c = &self.changes[index];
        self.baseline = c.after.is_none();
        self.select(c.after.or(c.before).unwrap());
    }
    fn current(&self) -> Option<&Run> {
        if self.baseline {
            Some(&self.pin.as_ref()?.data)
        } else {
            self.result.as_ref()?.as_ref().ok().map(Arc::as_ref)
        }
    }
}

pub(crate) fn key(state: &mut UiState, code: KeyCode, root: Rect) {
    let view = state.run.as_mut().unwrap();
    if view.help || code == KeyCode::Char('?') {
        view.help = !view.help;
        return;
    }
    if code == KeyCode::Esc {
        state.run = None;
        return;
    }
    let pin = view.pin.as_ref();
    let Some(run) = view.current() else {
        return;
    };
    let steps = &run.steps;
    let count = steps.len();
    if count == 0 {
        if !view.changes.is_empty() && matches!(code, KeyCode::Char('d' | 'D')) {
            view.jump(0);
        }
        return;
    }
    match code {
        KeyCode::Char('b') => {
            if let Some(Ok(data)) = &view.result {
                state.run_pin = Some(Pin {
                    trace: view.trace.clone(),
                    data: data.clone(),
                });
                view.changes = Arc::default();
                view.baseline = false;
                state.run = None;
            }
        }
        KeyCode::Char('u') => {
            if view.pair.is_none() {
                state.run_pin = None;
            }
            view.pin = None;
            view.changes = Arc::default();
            view.baseline = false;
            view.select(0);
        }
        KeyCode::Char('j') | KeyCode::Down => view.select((view.selected + 1).min(count - 1)),
        KeyCode::Char('k') | KeyCode::Up => view.select(view.selected.saturating_sub(1)),
        KeyCode::Home => view.select(0),
        KeyCode::End => view.select(count - 1),
        KeyCode::Char(ch @ ('f' | 'r' | 'm' | 'n' | 'N')) => {
            for delta in 1..=count {
                let i = (view.selected + if ch == 'N' { count - delta } else { delta }) % count;
                let s = &steps[i];
                if match ch {
                    'f' => s.failed,
                    'r' => s.retry.is_some(),
                    'm' => s.fallback.is_some(),
                    _ => s.failed || s.retry.is_some() || s.fallback.is_some(),
                } {
                    view.select(i);
                    break;
                }
            }
        }
        KeyCode::Char('d' | 'D') if !view.changes.is_empty() => {
            let len = view.changes.len();
            let idx = if code == KeyCode::Char('d') {
                view.change_index().map_or(0, |i| (i + 1) % len)
            } else {
                view.change_index()
                    .unwrap_or(0)
                    .checked_sub(1)
                    .unwrap_or(len - 1)
            };
            view.jump(idx);
        }
        KeyCode::Left | KeyCode::Right => {
            if let Some(i) = view.change_index() {
                let c = &view.changes[i];
                let before = code == KeyCode::Left;
                if let Some(index) = if before { c.before } else { c.after } {
                    view.baseline = before;
                    view.select(index);
                }
            }
        }
        KeyCode::Enter | KeyCode::Char(' ') => {
            view.revealed = !view.revealed;
            view.scroll = 0;
        }
        KeyCode::PageDown | KeyCode::PageUp | KeyCode::Char('J' | 'K') => {
            let area = sections(super::geometry::body_area(root), pin.is_some())[2];
            let page = area.height.saturating_sub(3).max(1);
            let max = detail(
                &steps[view.selected],
                view.revealed,
                Palette::from_theme(state.theme),
            )
            .line_count(area.width)
            .saturating_sub(area.height as usize)
            .min(u16::MAX as usize) as u16;
            view.scroll = match code {
                KeyCode::PageDown => view.scroll.saturating_add(page),
                KeyCode::PageUp => view.scroll.saturating_sub(page),
                KeyCode::Char('J') => view.scroll.saturating_add(1),
                _ => view.scroll.saturating_sub(1),
            }
            .min(max);
        }
        _ => {}
    }
}

fn sections(area: Rect, pinned: bool) -> [Rect; 3] {
    let [top, body] = Layout::vertical([
        Constraint::Length(if pinned { 6 } else { 4 }),
        Constraint::Min(6),
    ])
    .areas(area);
    let [list, detail] =
        Layout::horizontal([Constraint::Percentage(45), Constraint::Percentage(55)]).areas(body);
    [top, list, detail]
}

fn detail(s: &Step, reveal: bool, p: Palette) -> Paragraph<'static> {
    let mut lines = vec![style::section(
        &format!("{} · {}", s.kind.label(), s.label),
        p,
    )];
    let field = |k: &str, v: String| style::field(k, v, 11, p);
    lines.push(field("Operation", format!("{} · {}", s.service, s.name)));
    lines.push(field(
        "Status",
        format!("{} · {}", s.status, format::duration(s.duration_ms)),
    ));
    if let Some(tag) = s.retry {
        lines.push(field("Attempt", tag.into()));
    }
    if let Some(tag) = s.fallback {
        lines.push(field("Route", tag.into()));
    }
    if s.kind == Kind::Model || s.kind == Kind::Prompt {
        lines.push(field(
            "Prompt",
            format!(
                "{} · version {}",
                s.prompt.as_deref().unwrap_or("unavailable"),
                s.version.as_deref().unwrap_or("unavailable")
            ),
        ));
    }
    for (k, v) in &s.fields {
        lines.push(field(k, v.clone()));
    }
    if s.truncated {
        lines.push(Line::from(style::colored("Truncated by source", p.warning)));
    }
    for (title, messages) in [("Input", &s.input), ("Output", &s.output)] {
        lines.push(style::section(title, p));
        if messages.is_empty() {
            lines.push(Line::from(style::muted("unavailable", p)));
        }
        for (role, text) in messages {
            let value =
                if !reveal && !matches!(text.as_str(), "unavailable" | "unavailable (redacted)") {
                    "hidden · Enter to reveal".into()
                } else if text.chars().count() > 4096 {
                    format!("{} [truncated in view]", truncate(text, 4096))
                } else {
                    text.clone()
                };
            let mut parts = value.lines();
            lines.push(field(role, parts.next().unwrap_or_default().into()));
            lines.extend(parts.map(|line| Line::raw(line.to_string())));
        }
    }
    lines.push(field("Trace", s.trace.clone()));
    lines.push(field("Span", s.span.clone()));
    Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .block(style::panel("Step · J/K scroll", false, p))
        .style(ratatui::style::Style::default().fg(p.foreground))
}

fn link(side: &str, run: &Run, index: Option<usize>) -> String {
    index.map_or_else(
        || format!("{side} absent"),
        |i| {
            format!(
                "{side} #{} v{}",
                i + 1,
                run.steps[i].version.as_deref().unwrap_or("unavailable")
            )
        },
    )
}

pub(crate) fn render(frame: &mut Frame<'_>, area: Rect, state: &UiState, p: Palette) {
    let view = state.run.as_ref().unwrap();
    let pin = view.pin.as_ref();
    let notice = |s: String| {
        Paragraph::new(s)
            .wrap(Wrap { trim: false })
            .block(style::panel("Agent run · recorded playback", true, p))
    };
    if view.help {
        frame.render_widget(
            notice(
                "j/k or ↓/↑    step through recorded operations · Home/End first/last
n/N           next/previous failure, retry or fallback
f / r / m     next failure / retry / fallback · inferred matches are marked
Enter         reveal or hide captured bodies on this step
J/K           scroll details · PgDn/PgUp move a page
b             pin this run as A and return · open another run as B
d/D           next/previous prompt change · ← A / → B opens the exact step
u             unpin A · Esc return to source

Prompts pair by service, kind, prompt name (or span name) and occurrence.
Playback reads recorded spans only. No tools or models are invoked.

Press any key to return."
                    .into(),
            ),
            area,
        );
        return;
    }
    let Some(run) = view.current() else {
        frame.render_widget(
            notice(match &view.result {
                Some(Err(e)) => e.clone(),
                _ => "Loading recorded steps…".into(),
            }),
            area,
        );
        return;
    };
    let Some(selected) = run.steps.get(view.selected) else {
        frame.render_widget(
            notice(if view.changes.is_empty() {
                "No AI operations recorded for this trace. Esc to return.".into()
            } else {
                format!(
                    "No AI operations in B. {} removed prompts · d inspect A · Esc back",
                    view.changes.len()
                )
            }),
            area,
        );
        return;
    };
    let [top, list, details] = sections(area, pin.is_some());
    let noun = |n: usize, name: &str| format!("{n} {name}{}", if n == 1 { "" } else { "s" });
    let mut info = vec![
        Line::from(format!(
            "{} · {} · {} · {} elapsed (derived){}",
            noun(run.steps.len(), "step"),
            noun(run.calls, "model call"),
            noun(run.trace_count, "trace"),
            format::duration(run.elapsed_ms),
            if run.partial {
                " · incomplete trace"
            } else {
                ""
            }
        )),
        Line::from(format!(
            "Tokens {} · Reported cost {}",
            run.tokens, run.cost
        )),
    ];
    if let Some(pin) = pin {
        info.push(Line::from(format!("A {}  B {}", pin.trace, view.trace)));
        let count = view.changes.len();
        let text = if let Some(i) = view.change_index() {
            let c = &view.changes[i];
            let b = view.result.as_ref().unwrap().as_ref().unwrap();
            format!(
                "Δ {}/{} {} · {} → {} · ←/→ inspect",
                i + 1,
                count,
                c.reason,
                link("A", &pin.data, c.before),
                link("B", b, c.after)
            )
        } else {
            format!("{count} recorded prompt changes · d/D jump · u unpin")
        };
        info.push(Line::from(style::colored(text, p.accent)));
    }
    frame.render_widget(
        Paragraph::new(info).block(style::panel("Agent run · read only", false, p)),
        top,
    );
    let height = list.height.saturating_sub(2) as usize;
    let start = view
        .selected
        .saturating_sub(height / 2)
        .min(run.steps.len().saturating_sub(height));
    let rows = run
        .steps
        .iter()
        .enumerate()
        .skip(start)
        .take(height)
        .map(|(i, s)| {
            let mut tags = vec![];
            if s.failed {
                tags.push("FAIL");
            }
            tags.extend(s.retry);
            tags.extend(s.fallback);
            let color = if s.failed {
                p.error
            } else if !tags.is_empty() {
                p.warning
            } else {
                p.accent
            };
            Line::from(vec![
                style::muted(
                    format!("{:>3} {:>7} ", i + 1, format::duration(s.offset_ms)),
                    p,
                ),
                style::colored(format!("{} ", s.kind.label()), color),
                style::colored(
                    if tags.is_empty() {
                        String::new()
                    } else {
                        format!("{} ", tags.join(" "))
                    },
                    color,
                ),
                style::plain(s.label.clone(), p),
            ])
            .style(style::row(i == view.selected, p))
        })
        .collect::<Vec<_>>();
    let side = if pin.is_none() {
        ""
    } else if view.baseline {
        "A · "
    } else {
        "B · "
    };
    frame.render_widget(
        Paragraph::new(rows).block(style::panel(
            format!(
                "{side}Execution · {}/{}",
                view.selected + 1,
                run.steps.len()
            ),
            true,
            p,
        )),
        list,
    );
    let widget = detail(selected, view.revealed, p);
    let max = widget
        .line_count(details.width)
        .saturating_sub(details.height as usize);
    frame.render_widget(
        widget.scroll(((view.scroll as usize).min(max) as u16, 0)),
        details,
    );
}

use ratatui::{Terminal, backend::TestBackend, buffer::Buffer, layout::Rect};
use std::{env, fs, path::Path};

use crate::{config::Theme, testing};

use super::{
    LlmFocus, RenderCache, Tab, TraceFocus, TraceViewMode, UiState, render, sync_detail_scroll,
    sync_render_cache, sync_trace_tree_scroll,
};

#[test]
fn snapshot_overview_120x40() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Overview.index(),
        ..UiState::default()
    };

    assert_screen_snapshot("overview_120x40", &rendered_screen(120, 40, state));
}

#[test]
fn snapshot_trace_list_120x40() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Traces.index(),
        trace_view_mode: TraceViewMode::List,
        ..UiState::default()
    };

    assert_screen_snapshot("trace_list_120x40", &rendered_screen(120, 40, state));
}

#[test]
fn snapshot_trace_detail_120x40() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Traces.index(),
        trace_view_mode: TraceViewMode::Detail,
        trace_focus: TraceFocus::TraceDetail,
        selected_trace_span: 4,
        ..UiState::default()
    };

    assert_screen_snapshot("trace_detail_120x40", &rendered_screen(120, 40, state));
}

#[test]
fn snapshot_llm_inspector_160x45() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Llm.index(),
        llm_focus: LlmFocus::Detail,
        ..UiState::default()
    };

    assert_screen_snapshot("llm_inspector_160x45", &rendered_screen(160, 45, state));
}

#[test]
fn snapshot_logs_120x40() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Logs.index(),
        selected_log: 1,
        ..UiState::default()
    };

    assert_screen_snapshot("logs_120x40", &rendered_screen(120, 40, state));
}

#[test]
fn snapshot_metrics_120x40() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Metrics.index(),
        selected_metric: 2,
        ..UiState::default()
    };

    assert_screen_snapshot("metrics_120x40", &rendered_screen(120, 40, state));
}

#[test]
fn snapshot_help_overlay_80x24() {
    let state = UiState {
        theme: Theme::Ember,
        active_tab: Tab::Traces.index(),
        trace_view_mode: TraceViewMode::Detail,
        trace_focus: TraceFocus::TraceTree,
        show_help: true,
        ..UiState::default()
    };

    assert_screen_snapshot("help_overlay_80x24", &rendered_screen(80, 24, state));
}

#[test]
fn snapshot_command_palette_80x24() {
    let state = UiState {
        theme: Theme::Ember,
        show_command_palette: true,
        command_query: "trace".to_string(),
        ..UiState::default()
    };

    assert_screen_snapshot("command_palette_80x24", &rendered_screen(80, 24, state));
}

fn assert_screen_snapshot(name: &str, actual: &str) {
    let path = snapshot_path(name);
    if env::var_os("OTTYEL_UPDATE_SNAPSHOTS").is_some() {
        fs::create_dir_all(path.parent().expect("snapshot path should have a parent"))
            .expect("snapshot directory should be writable");
        fs::write(&path, actual).expect("snapshot should be writable");
        return;
    }

    let expected = fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!(
            "failed to read snapshot {}: {error}. Re-run with OTTYEL_UPDATE_SNAPSHOTS=1",
            path.display()
        )
    });
    assert_eq!(
        expected,
        actual,
        "UI snapshot changed: {}. Re-run with OTTYEL_UPDATE_SNAPSHOTS=1 if intentional.",
        path.display()
    );
}

fn snapshot_path(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/ui/snapshots")
        .join(format!("{name}.snap"))
}

fn rendered_buffer(width: u16, height: u16, mut state: UiState) -> Buffer {
    draw(
        width,
        height,
        &testing::dashboard_snapshot(),
        &mut state,
        &mut RenderCache::default(),
    )
}

fn draw(
    width: u16,
    height: u16,
    snapshot: &crate::domain::DashboardSnapshot,
    state: &mut UiState,
    cache: &mut RenderCache,
) -> Buffer {
    let root = Rect::new(0, 0, width, height);
    sync_trace_tree_scroll(root, snapshot, state);
    sync_render_cache(snapshot, state, cache);
    sync_detail_scroll(root, snapshot, state, cache);

    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).expect("test terminal should initialize");
    terminal
        .draw(|frame| render(frame, snapshot, state, cache))
        .expect("test terminal should render");

    terminal.backend().buffer().clone()
}

#[test]
fn detail_theme_change_matches_a_fresh_render() {
    let snapshot = testing::dashboard_snapshot();
    for tab in [Tab::Traces, Tab::Logs, Tab::Metrics, Tab::Llm] {
        let mut cache = RenderCache::default();
        let mut state = UiState {
            theme: Theme::Ember,
            active_tab: tab.index(),
            trace_view_mode: TraceViewMode::Detail,
            ..UiState::default()
        };
        sync_render_cache(&snapshot, &state, &mut cache);
        state.theme = Theme::Paper;
        let refreshed = draw(120, 40, &snapshot, &mut state, &mut cache);
        assert_eq!(refreshed, rendered_buffer(120, 40, state), "{tab:?}");
    }
}

#[test]
fn detail_refresh_shows_changed_attributes_with_the_same_count() {
    let mut snapshot = testing::dashboard_snapshot();
    let mut cache = RenderCache::default();
    let mut state = UiState {
        active_tab: Tab::Traces.index(),
        trace_view_mode: TraceViewMode::Detail,
        ..UiState::default()
    };
    sync_render_cache(&snapshot, &state, &mut cache);
    snapshot.selected_trace[0]
        .attributes
        .insert("http.route".into(), "/orders".into());
    let refreshed = draw(120, 60, &snapshot, &mut state, &mut cache);
    assert!(buffer_text(&refreshed).contains("/orders"));
}

#[test]
fn detail_scroll_reaches_the_end_of_a_wrapped_log() {
    let mut snapshot = testing::dashboard_snapshot();
    snapshot.logs[0].body = format!("{}\nEND-MARKER", "long message ".repeat(100));
    snapshot.logs[0].attributes.clear();
    snapshot.logs[0].resource_attributes.clear();
    let mut state = UiState {
        active_tab: Tab::Logs.index(),
        log_detail_scroll: u16::MAX,
        ..UiState::default()
    };
    let screen = draw(80, 24, &snapshot, &mut state, &mut RenderCache::default());
    assert!(buffer_text(&screen).contains("END-MARKER"));
}

fn rendered_screen(width: u16, height: u16, state: UiState) -> String {
    buffer_text(&rendered_buffer(width, height, state))
}

/// Writes every snapshot screen as colored HTML to `target/ui-preview` for visual review:
/// `cargo test ui::snapshot_tests::write_color_previews -- --ignored`.
#[test]
#[ignore = "writes review artifacts; run explicitly"]
fn write_color_previews() {
    let screens = [
        ("overview", Tab::Overview, 120, 40, UiState::default()),
        ("traces", Tab::Traces, 120, 40, UiState::default()),
        (
            "trace_detail",
            Tab::Traces,
            120,
            40,
            UiState {
                trace_view_mode: TraceViewMode::Detail,
                trace_focus: TraceFocus::TraceTree,
                selected_trace_span: 1,
                ..UiState::default()
            },
        ),
        (
            "logs",
            Tab::Logs,
            120,
            40,
            UiState {
                selected_log: 1,
                ..UiState::default()
            },
        ),
        ("metrics", Tab::Metrics, 120, 40, UiState::default()),
        (
            "llm",
            Tab::Llm,
            160,
            45,
            UiState {
                llm_focus: LlmFocus::Detail,
                ..UiState::default()
            },
        ),
    ];
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/ui-preview");
    fs::create_dir_all(&directory).unwrap();
    let mut index =
        String::from("<html><body style='background:#111;color:#ccc;font-family:sans-serif'>");
    for (name, tab, width, height, state) in screens {
        let buffer = rendered_buffer(
            width,
            height,
            UiState {
                active_tab: tab.index(),
                theme: Theme::Ember,
                ..state
            },
        );
        let screen = buffer_html(&buffer);
        fs::write(
            directory.join(format!("{name}.html")),
            format!("<html><body style='margin:0;background:#100c0a'>{screen}</body></html>"),
        )
        .unwrap();
        index.push_str(&format!("<h3>{name}</h3>{screen}"));
    }
    index.push_str("</body></html>");
    fs::write(directory.join("index.html"), index).unwrap();
}

pub(super) fn buffer_html(buffer: &Buffer) -> String {
    use ratatui::style::{Color, Modifier};
    let css = |color: Color, fallback: &str| match color {
        Color::Rgb(r, g, b) => format!("#{r:02x}{g:02x}{b:02x}"),
        _ => fallback.to_string(),
    };
    let mut html = String::from(
        "<pre style='font-family:Menlo,monospace;font-size:13px;line-height:1.25;display:inline-block;margin:0'>",
    );
    for row in buffer.content.chunks(buffer.area.width as usize) {
        for cell in row {
            let bold = if cell.modifier.contains(Modifier::BOLD) {
                "font-weight:bold;"
            } else {
                ""
            };
            let symbol = match cell.symbol() {
                "<" => "&lt;",
                ">" => "&gt;",
                "&" => "&amp;",
                other => other,
            };
            html.push_str(&format!(
                "<span style='color:{};background:{};{bold}'>{symbol}</span>",
                css(cell.fg, "#ddd"),
                css(cell.bg, "#100c0a")
            ));
        }
        html.push('\n');
    }
    html.push_str("</pre>");
    html
}

pub(super) fn buffer_text(buffer: &Buffer) -> String {
    let mut text = buffer
        .content
        .chunks(buffer.area.width as usize)
        .map(|cells| cells.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    text.push('\n');
    text
}

#[test]
fn snapshot_agent_run_and_prompt_change_navigation() {
    use super::run::{View, key};
    use crate::domain::run::project;
    use crossterm::event::KeyCode;
    use serde_json::json;

    let root = Rect::new(0, 0, 120, 32);
    let mut spans = testing::dashboard_snapshot().selected_trace;
    for (span, kind) in spans
        .iter_mut()
        .zip(["AGENT", "RETRIEVER", "TOOL", "LLM", "TOOL"])
    {
        span.attributes
            .insert("openinference.span.kind".into(), json!(kind));
    }
    spans[2]
        .attributes
        .insert("tool.arguments".into(), json!("private-input"));
    spans[2].status_code = "ERROR".into();
    spans[3].attributes.extend([
        ("llm.prompt_template.name".into(), json!("offers")),
        ("llm.prompt_template.version".into(), json!("2")),
        ("llm.input_messages.10.message.role".into(), json!("user")),
        (
            "llm.input_messages.10.message.content".into(),
            json!("Recommend an add-on"),
        ),
        ("llm.input_messages.2.message.role".into(), json!("system")),
        (
            "llm.input_messages.2.message.content".into(),
            json!("You are a sales assistant"),
        ),
        ("llm.model_name".into(), json!("gpt-4.1-mini")),
        ("gen_ai.usage.total_tokens".into(), json!(1008)),
        ("llm.cost.currency".into(), json!("USD")),
    ]);
    let mut older = spans.clone();
    older.remove(1);
    older[2]
        .attributes
        .insert("llm.prompt_template.version".into(), json!("1"));
    let mut state = UiState {
        active_tab: Tab::Llm.index(),
        ..UiState::default()
    };
    let mut a = View::new("trace-A".into());
    a.load(Ok(project(older)), None);
    state.run = Some(a);
    key(&mut state, KeyCode::Char('b'), root);
    let mut b = View::new("trace-B".into());
    b.load(Ok(project(spans)), state.run_pin.as_ref());
    state.run = Some(b);
    key(&mut state, KeyCode::Char('f'), root);
    assert_eq!(state.run.as_ref().unwrap().selected, 2);
    assert!(!rendered_screen(80, 24, state.clone()).contains("private-input"));
    key(&mut state, KeyCode::Enter, root);
    assert!(rendered_screen(80, 24, state.clone()).contains("private-input"));
    key(&mut state, KeyCode::Char('d'), root);
    assert!(!state.run.as_ref().unwrap().revealed);
    key(&mut state, KeyCode::Left, root);
    assert_eq!(state.run.as_ref().unwrap().selected, 2);
    key(&mut state, KeyCode::Right, root);
    assert_eq!(state.run.as_ref().unwrap().selected, 3);
    key(&mut state, KeyCode::Enter, root);
    assert_screen_snapshot("agent_run_120x32", &rendered_screen(120, 32, state));
}

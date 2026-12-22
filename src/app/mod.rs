mod ingest_health;
mod input;
mod terminal;
mod trace_paging;

use std::{
    cmp::Ordering,
    io,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result};
use crossterm::event::{Event, EventStream, KeyEventKind};
use futures::StreamExt;
use ratatui::{Terminal, backend::CrosstermBackend};
use tokio::{
    sync::{mpsc, watch},
    task,
    time::{MissedTickBehavior, interval},
};

use crate::{
    config::{Cli, Command, DoctorArgs, McpArgs, ServeArgs},
    domain::{DashboardSnapshot, LlmTimelineItem, SpanDetail, TraceSummary},
    ingest::stats::IngestProbe,
    preferences::UserPreferences,
    query::{QueryFilters, QueryService},
    store::Store,
    ui::{LlmSortMode, RenderCache, Tab, TraceViewMode, UiState},
};
use ingest_health::IngestHealthTracker;
use input::InputOutcome;
use terminal::TerminalGuard;
use trace_paging::{TraceListPager, TracePageRefreshResult};

const RENDER_FRAME_MS: u64 = 16;
const MIN_SNAPSHOT_REFRESH_MS: u64 = 3_000;
const INGEST_HEALTH_SAMPLE_MS: u64 = 1_000;

#[derive(Debug, Default)]
struct TraceDetailCache {
    key: Option<TraceDetailCacheKey>,
    spans: Vec<SpanDetail>,
}

#[derive(Debug, Clone, PartialEq)]
struct TraceDetailCacheKey {
    trace: TraceSummary,
    filters: QueryFilters,
}

#[derive(Debug)]
struct SnapshotRefreshResult {
    request_id: u64,
    filters: QueryFilters,
    snapshot: Result<(DashboardSnapshot, Vec<crate::findings::Finding>)>,
}

#[derive(Debug, Default)]
struct LlmTimelineCache {
    key: Option<LlmTimelineCacheKey>,
    items: Vec<LlmTimelineItem>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct LlmTimelineCacheKey {
    trace_id: String,
    span_id: String,
}

#[derive(Debug, Default)]
struct LlmTimelineRefreshState {
    in_flight: Option<LlmTimelineCacheKey>,
    desired: Option<LlmTimelineCacheKey>,
}

#[derive(Debug)]
struct LlmTimelineRefreshResult {
    trace_id: String,
    span_id: String,
    timeline: Result<Vec<LlmTimelineItem>>,
}

struct TerminalEventContext<'a> {
    query: &'a QueryService,
    state: &'a mut UiState,
    snapshot: &'a mut DashboardSnapshot,
    trace_detail_cache: &'a mut TraceDetailCache,
    llm_timeline_cache: &'a LlmTimelineCache,
    trace_paging: &'a mut TraceListPager,
    trace_page_tx: &'a mpsc::UnboundedSender<TracePageRefreshResult>,
}

#[derive(Debug, Default)]
struct TerminalEventUpdate {
    quit: bool,
    needs_redraw: bool,
    render_ready: bool,
    persist_preferences: bool,
}

pub async fn run(cli: Cli) -> Result<()> {
    match cli
        .command
        .unwrap_or_else(|| Command::Serve(Box::default()))
    {
        Command::Serve(args) => serve(*args).await,
        Command::Doctor(args) => doctor(args),
        Command::Mcp(args) => mcp(args),
    }
}

async fn serve(args: ServeArgs) -> Result<()> {
    let rules = crate::findings::Rules::load(args.finding_rules.as_deref())?;
    let ingest_limits = crate::ingest::IngestLimits::try_from_args(&args)?;
    let writer_limits =
        crate::store::WriterLimits::new(args.max_otlp_writer_records, args.max_otlp_writer_bytes);
    // Opening can run migrations, so it stays off the async runtime's worker threads.
    let (db_path, retention_hours, max_spans) =
        (args.db_path.clone(), args.retention_hours, args.max_spans);
    let store = task::spawn_blocking(move || {
        Store::open_with_writer_limits(&db_path, retention_hours, max_spans, writer_limits)
    })
    .await
    .context("store open task failed")??;
    let query = QueryService::new(store.clone(), args.page_size);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let receiver = crate::ingest::Receiver::new(store, ingest_limits);
    let ingest_probe = receiver.probe();
    // Bind before entering the TUI so a port conflict is reported on a normal terminal.
    let receiver = receiver.bind(&args.http_bind, &args.grpc_bind).await?;
    let server = tokio::spawn(receiver.serve(shutdown_rx));

    let ui_result = run_terminal(&query, &ingest_probe, &args, rules).await;
    let _ = shutdown_tx.send(true);
    let report = server.await.context("ingest task join failure")??;
    if !report.is_clean() {
        eprintln!("ottyel: {}", shutdown_summary(&report));
    }
    ui_result
}

fn shutdown_summary(report: &crate::ingest::ShutdownReport) -> String {
    let mut parts = Vec::new();
    if report.requests_abandoned {
        parts.push("in-flight OTLP requests were cut off at the shutdown deadline".to_string());
    }
    if let Some(writer) = report.writer.filter(|writer| !writer.completed) {
        parts.push(format!(
            "{} admitted OTLP records were not acknowledged before the deadline",
            writer.unacknowledged_records
        ));
    }
    parts.join("; ")
}

fn doctor(args: DoctorArgs) -> Result<()> {
    let store = Store::open_read_only(&args.db_path)?;
    let (traces, errors, logs, metrics, llm) = store.counts(None)?;
    println!("db: {}", args.db_path.display());
    println!("traces: {traces}");
    println!("error_spans: {errors}");
    println!("logs: {logs}");
    println!("metrics: {metrics}");
    println!("llm_spans: {llm}");
    Ok(())
}

fn mcp(args: McpArgs) -> Result<()> {
    let store = Store::open_read_only(&args.db_path)?;
    let query = QueryService::new(store, args.page_size);
    crate::mcp::serve_stdio(query)
}

async fn run_terminal(
    query: &QueryService,
    ingest_probe: &IngestProbe,
    args: &ServeArgs,
    rules: crate::findings::Rules,
) -> Result<()> {
    let _guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    terminal.clear()?;
    terminal_loop(&mut terminal, query, ingest_probe, args, rules).await
}

async fn terminal_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    query: &QueryService,
    ingest_probe: &IngestProbe,
    args: &ServeArgs,
    rules: crate::findings::Rules,
) -> Result<()> {
    let mut events = EventStream::new();
    let mut ingest_health_tick = interval(Duration::from_millis(INGEST_HEALTH_SAMPLE_MS));
    ingest_health_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut ingest_health = IngestHealthTracker::default();
    let mut render_tick = interval(Duration::from_millis(RENDER_FRAME_MS));
    render_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut snapshot_tick = interval(Duration::from_millis(snapshot_refresh_interval_ms(
        args.tick_rate_ms,
    )));
    snapshot_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut state = UiState::default();
    if let Some(preferences) = UserPreferences::load() {
        preferences.apply_to_state(&mut state);
    }
    if let Some(theme) = args.theme {
        state.theme = theme;
    }
    let initial_rules = rules.clone();
    let initial_query = query.clone();
    let initial_filters = input::filters(&state, &[]);
    let (mut snapshot, findings) = task::spawn_blocking(move || {
        initial_query.terminal_snapshot(&initial_filters, &initial_rules)
    })
    .await
    .context("initial snapshot task failed")??;
    state.findings.replace(findings);
    let mut render_cache = RenderCache::default();
    let mut trace_detail_cache = TraceDetailCache::default();
    let mut trace_paging = TraceListPager::default();
    let mut llm_timeline_cache = LlmTimelineCache::default();
    let mut llm_timeline_refresh = LlmTimelineRefreshState::default();
    let mut saved_preferences = UserPreferences::from_state(&state);
    refresh_detail_state(
        query,
        &mut state,
        &mut snapshot,
        &mut trace_detail_cache,
        &llm_timeline_cache,
    )?;
    let (refresh_tx, mut refresh_rx) = mpsc::unbounded_channel();
    let (trace_page_tx, mut trace_page_rx) = mpsc::unbounded_channel();
    let (llm_refresh_tx, mut llm_refresh_rx) = mpsc::unbounded_channel();
    let (comparison_tx, mut comparison_rx) = mpsc::unbounded_channel();
    let (run_tx, mut run_rx) = mpsc::unbounded_channel();
    let mut run_pending = false;
    let mut comparison_pending = false;
    let mut refresh_comparison = false;
    let mut refresh_in_flight = false;
    let mut next_refresh_request_id = 0_u64;
    let mut needs_redraw = true;
    let mut render_ready = true;
    trace_paging::sync_first_page(
        query,
        &mut state,
        &mut snapshot,
        &mut trace_paging,
        &trace_page_tx,
    )?;
    loop {
        if needs_redraw && render_ready {
            input::sync_selection(&mut state, &snapshot);
            let size = terminal.size()?;
            crate::ui::sync_trace_tree_scroll(
                ratatui::layout::Rect::new(0, 0, size.width, size.height),
                &snapshot,
                &mut state,
            );
            crate::ui::sync_render_cache(&snapshot, &state, &mut render_cache);
            crate::ui::sync_detail_scroll(
                ratatui::layout::Rect::new(0, 0, size.width, size.height),
                &snapshot,
                &mut state,
                &render_cache,
            );
            drive_llm_timeline_refresh(
                query,
                &state,
                &mut snapshot,
                &mut llm_timeline_cache,
                &mut llm_timeline_refresh,
                &llm_refresh_tx,
            );
            terminal.draw(|frame| crate::ui::render(frame, &snapshot, &state, &render_cache))?;
            needs_redraw = false;
            render_ready = false;
        }
        trace_paging::ensure_prefetch(query, &state, &snapshot, &mut trace_paging, &trace_page_tx);

        // Keep the UI responsive for large traces. Only one comparison can run at
        // once, and a late response must never replace a new manual selection.
        if !comparison_pending
            && state.active_tab == Tab::Traces.index()
            && let Some(view) = &state.comparison
            && (view.result.is_none() || refresh_comparison)
        {
            comparison_pending = true;
            refresh_comparison = false;
            let request = view.request.clone();
            let tx = comparison_tx.clone();
            let query = query.clone();
            task::spawn_blocking(move || {
                let result = query.comparison(&request).map_err(|err| err.to_string());
                let _ = tx.send((request, result));
            });
        }
        if !run_pending
            && let Some(view) = &state.run
            && view.result.is_none()
        {
            run_pending = true;
            let tx = run_tx.clone();
            let query = query.clone();
            let mut request = view.clone();
            let pin = state.run_pin.clone();
            task::spawn_blocking(move || {
                request.fetch(&query, pin);
                let _ = tx.send(request);
            });
        }
        tokio::select! {
            Some(result) = run_rx.recv() => {
                run_pending = false;
                if let Some(view) = &mut state.run
                    && view.trace == result.trace && view.pair == result.pair {
                    let help = view.help;
                    *view = result;
                    view.help = help;
                    needs_redraw = true;
                }
            }
            Some((request, result)) = comparison_rx.recv() => {
                comparison_pending = false;
                if let Some(view) = &mut state.comparison && view.request == request {
                    view.update(result);
                    needs_redraw = true;
                }
            }
            _ = render_tick.tick() => render_ready = true,
            _ = ingest_health_tick.tick() => {
                let view = ingest_health.update(ingest_probe.sample(), SystemTime::now());
                if state.ingest_health.as_ref() != Some(&view) {
                    state.ingest_health = Some(view);
                    needs_redraw = true;
                }
            }
            _ = snapshot_tick.tick(), if !refresh_in_flight => {
                refresh_comparison = true;
                refresh_in_flight = true;
                next_refresh_request_id = next_refresh_request_id.saturating_add(1);
                spawn_snapshot_refresh(
                    query.clone(),
                    input::filters(&state, &snapshot.services),
                    rules.clone(),
                    next_refresh_request_id,
                    refresh_tx.clone(),
                );
            }
            Some(result) = refresh_rx.recv() => {
                if result.request_id == next_refresh_request_id {
                    refresh_in_flight = false;
                    let current_filters = input::filters(&state, &snapshot.services);
                    let result_filters = result.filters.clone();
                    if current_filters == result_filters {
                        let trace_anchor = trace_paging::TraceListAnchor::capture(&snapshot, &state);
                        let selected_llm_span_id = selected_llm_span_id(&snapshot, &state);
                        let selected_span = state.findings.opened().and_then(|_| {
                            crate::ui::selected_trace_span_detail(&snapshot, &state).map(|s| s.span_id)
                        });
                        let (next, findings) = result.snapshot?;
                        snapshot = next;
                        state.findings.replace(findings);
                        restore_selected_llm_span(&snapshot, &mut state, selected_llm_span_id);
                        trace_paging::sync_first_page_for_filters(
                            query,
                            &mut state,
                            &mut snapshot,
                            &mut trace_paging,
                            &trace_page_tx,
                            result_filters,
                            trace_anchor,
                        )?;
                        refresh_detail_state(
                            query,
                            &mut state,
                            &mut snapshot,
                            &mut trace_detail_cache,
                            &llm_timeline_cache,
                        )?;
                        if let Some(id) = selected_span && state.findings.inspecting {
                            focus_span(&mut state, &snapshot, &id);
                        }
                        needs_redraw = true;
                    }
                }
            }
            Some(result) = trace_page_rx.recv() => {
                if trace_paging::apply_page_result(
                    result,
                    &mut state,
                    &mut snapshot,
                    &mut trace_paging,
                ) {
                    needs_redraw = true;
                }
            }
            Some(result) = llm_refresh_rx.recv() => {
                apply_llm_timeline_refresh_result(
                    result,
                    &state,
                    &mut snapshot,
                    &mut llm_timeline_cache,
                    &mut llm_timeline_refresh,
                    query,
                    &llm_refresh_tx,
                );
                needs_redraw = true;
            }
            maybe_event = events.next() => {
                match maybe_event.transpose()? {
                    Some(event) => {
                        let size = terminal.size()?;
                        let filters_before = input::filters(&state, &snapshot.services);
                        let update = handle_terminal_event(
                            event,
                            ratatui::layout::Rect::new(0, 0, size.width, size.height),
                            &mut TerminalEventContext {
                                query,
                                state: &mut state,
                                snapshot: &mut snapshot,
                                trace_detail_cache: &mut trace_detail_cache,
                                llm_timeline_cache: &llm_timeline_cache,
                                trace_paging: &mut trace_paging,
                                trace_page_tx: &trace_page_tx,
                            },
                        )?;
                        if input::filters(&state, &snapshot.services) != filters_before {
                            state.findings = Default::default();
                            snapshot_tick.reset_immediately();
                        }
                        if update.quit {
                            break;
                        }
                        needs_redraw |= update.needs_redraw;
                        render_ready |= update.render_ready;
                        if update.persist_preferences {
                            persist_preferences_if_changed(&state, &mut saved_preferences);
                        }
                    }
                    None => break,
                }
            }
        }
    }

    Ok(())
}

fn handle_terminal_event(
    event: Event,
    root: ratatui::layout::Rect,
    context: &mut TerminalEventContext<'_>,
) -> Result<TerminalEventUpdate> {
    match event {
        Event::Key(key) if key.kind == KeyEventKind::Press => {
            let before = context.state.clone();
            let outcome = input::handle_key(
                key.code,
                key.modifiers,
                root,
                context.state,
                context.snapshot,
            );
            if matches!(outcome, InputOutcome::Quit) {
                return Ok(TerminalEventUpdate {
                    quit: true,
                    ..TerminalEventUpdate::default()
                });
            }
            let changed = context.apply_input_outcome(outcome)? || before != *context.state;
            if changed {
                return Ok(TerminalEventUpdate {
                    needs_redraw: true,
                    render_ready: true,
                    persist_preferences: true,
                    ..TerminalEventUpdate::default()
                });
            }
        }
        Event::Mouse(mouse) => {
            let is_wheel = matches!(
                mouse.kind,
                crossterm::event::MouseEventKind::ScrollDown
                    | crossterm::event::MouseEventKind::ScrollUp
            );
            let before = context.state.clone();
            let outcome = input::handle_mouse(mouse, root, context.state, context.snapshot);
            let refresh_changed = if matches!(outcome, InputOutcome::None) {
                false
            } else {
                context.apply_input_outcome(outcome)?
            };
            let changed = refresh_changed || before != *context.state;
            if changed {
                return Ok(TerminalEventUpdate {
                    needs_redraw: true,
                    render_ready: !is_wheel,
                    persist_preferences: true,
                    ..TerminalEventUpdate::default()
                });
            }
        }
        Event::Resize(_, _) => {
            return Ok(TerminalEventUpdate {
                needs_redraw: true,
                render_ready: true,
                ..TerminalEventUpdate::default()
            });
        }
        _ => {}
    }

    Ok(TerminalEventUpdate::default())
}

fn persist_preferences_if_changed(state: &UiState, saved_preferences: &mut UserPreferences) {
    let next = UserPreferences::from_state(state);
    if next != *saved_preferences && next.save().is_ok() {
        *saved_preferences = next;
    }
}

impl TerminalEventContext<'_> {
    fn apply_input_outcome(&mut self, outcome: InputOutcome) -> Result<bool> {
        match outcome {
            InputOutcome::None => Ok(false),
            InputOutcome::RefreshDetails => {
                refresh_detail_state(
                    self.query,
                    self.state,
                    self.snapshot,
                    self.trace_detail_cache,
                    self.llm_timeline_cache,
                )?;
                if let Some(id) = self
                    .state
                    .findings
                    .opened()
                    .and_then(|f| f.spans.first())
                    .cloned()
                {
                    focus_span(self.state, self.snapshot, &id);
                }
                Ok(true)
            }
            InputOutcome::RefreshSnapshot => {
                let filters = input::filters(self.state, &self.snapshot.services);
                let trace_anchor =
                    trace_paging::TraceListAnchor::capture(self.snapshot, self.state);
                let selected_llm_span_id = selected_llm_span_id(self.snapshot, self.state);
                *self.snapshot = self.query.snapshot(&filters)?;
                restore_selected_llm_span(self.snapshot, self.state, selected_llm_span_id);
                trace_paging::sync_first_page_for_filters(
                    self.query,
                    self.state,
                    self.snapshot,
                    self.trace_paging,
                    self.trace_page_tx,
                    filters,
                    trace_anchor,
                )?;
                refresh_detail_state(
                    self.query,
                    self.state,
                    self.snapshot,
                    self.trace_detail_cache,
                    self.llm_timeline_cache,
                )?;
                Ok(true)
            }
            InputOutcome::Quit => Ok(false),
        }
    }
}

fn focus_span(state: &mut UiState, snapshot: &DashboardSnapshot, id: &str) {
    let rows = crate::ui::trace_tree_rows(&snapshot.selected_trace, &state.collapsed_trace_spans);
    if let Some(index) = rows.iter().position(|row| row.span.span_id == id) {
        state.selected_trace_span = index;
    }
}

fn selected_llm_span_id(snapshot: &DashboardSnapshot, state: &UiState) -> Option<(String, String)> {
    snapshot
        .llm
        .get(state.selected_llm)
        .map(|item| (item.trace_id.clone(), item.span_id.clone()))
}

fn restore_selected_llm_span(
    snapshot: &DashboardSnapshot,
    state: &mut UiState,
    selected_span_id: Option<(String, String)>,
) {
    if let Some((trace_id, span_id)) = selected_span_id
        && let Some(index) = snapshot
            .llm
            .iter()
            .position(|item| item.trace_id == trace_id && item.span_id == span_id)
    {
        state.selected_llm = index;
    } else {
        state.selected_llm = state.selected_llm.min(snapshot.llm.len().saturating_sub(1));
    }
}

fn refresh_detail_state(
    query: &QueryService,
    state: &mut UiState,
    snapshot: &mut DashboardSnapshot,
    trace_detail_cache: &mut TraceDetailCache,
    llm_timeline_cache: &LlmTimelineCache,
) -> Result<()> {
    sort_llm_rows(state, snapshot);

    if Tab::ALL[state.active_tab] == Tab::Traces && state.trace_view_mode == TraceViewMode::Detail {
        let filters = input::filters(state, &snapshot.services);
        if let Some(trace) = snapshot.traces.get(state.selected_trace) {
            let next_key = TraceDetailCacheKey {
                trace: trace.clone(),
                filters,
            };
            if trace_detail_cache.key.as_ref() != Some(&next_key) {
                trace_detail_cache.spans = query.trace_detail(&trace.trace_id)?;
                trace_detail_cache.key = Some(next_key);
            }
            snapshot.selected_trace = trace_detail_cache.spans.clone();
        } else {
            snapshot.selected_trace.clear();
        }
    } else {
        snapshot.selected_trace.clear();
    }
    sync_llm_timeline_from_cache(state, snapshot, llm_timeline_cache);
    Ok(())
}

fn sort_llm_rows(state: &mut UiState, snapshot: &mut DashboardSnapshot) {
    if snapshot.llm.is_empty() {
        state.selected_llm = 0;
        state.llm_feed_scroll = 0;
        return;
    }

    let selected = selected_llm_span_id(snapshot, state);
    snapshot
        .llm
        .sort_by(|left, right| compare_llm_summary(left, right, state.llm_sort_mode));
    restore_selected_llm_span(snapshot, state, selected);
}

fn compare_llm_summary(
    left: &crate::domain::LlmSummary,
    right: &crate::domain::LlmSummary,
    mode: LlmSortMode,
) -> Ordering {
    let primary = match mode {
        LlmSortMode::Time => right.started_at_unix_nano.cmp(&left.started_at_unix_nano),
        LlmSortMode::Tokens => right
            .total_tokens
            .unwrap_or_default()
            .cmp(&left.total_tokens.unwrap_or_default()),
        LlmSortMode::Cost => right
            .cost
            .unwrap_or(-1.0)
            .partial_cmp(&left.cost.unwrap_or(-1.0))
            .unwrap_or(Ordering::Equal),
        LlmSortMode::Latency => right
            .latency_ms
            .unwrap_or(-1.0)
            .partial_cmp(&left.latency_ms.unwrap_or(-1.0))
            .unwrap_or(Ordering::Equal),
    };

    primary
        .then_with(|| right.started_at_unix_nano.cmp(&left.started_at_unix_nano))
        .then_with(|| right.span_id.cmp(&left.span_id))
}

fn sync_llm_timeline_from_cache(
    state: &UiState,
    snapshot: &mut DashboardSnapshot,
    llm_timeline_cache: &LlmTimelineCache,
) {
    if Tab::ALL[state.active_tab] != Tab::Llm {
        snapshot.selected_llm_timeline.clear();
        return;
    }

    let Some(llm) = snapshot.llm.get(state.selected_llm) else {
        snapshot.selected_llm_timeline.clear();
        return;
    };

    let key = LlmTimelineCacheKey {
        trace_id: llm.trace_id.clone(),
        span_id: llm.span_id.clone(),
    };
    if llm_timeline_cache.key.as_ref() == Some(&key) {
        snapshot.selected_llm_timeline = llm_timeline_cache.items.clone();
    } else {
        snapshot.selected_llm_timeline.clear();
    }
}

fn selected_llm_timeline_key(
    state: &UiState,
    snapshot: &DashboardSnapshot,
) -> Option<LlmTimelineCacheKey> {
    if Tab::ALL[state.active_tab] != Tab::Llm {
        return None;
    }

    snapshot
        .llm
        .get(state.selected_llm)
        .map(|llm| LlmTimelineCacheKey {
            trace_id: llm.trace_id.clone(),
            span_id: llm.span_id.clone(),
        })
}

fn drive_llm_timeline_refresh(
    query: &QueryService,
    state: &UiState,
    snapshot: &mut DashboardSnapshot,
    llm_timeline_cache: &mut LlmTimelineCache,
    llm_timeline_refresh: &mut LlmTimelineRefreshState,
    llm_refresh_tx: &mpsc::UnboundedSender<LlmTimelineRefreshResult>,
) {
    let desired = selected_llm_timeline_key(state, snapshot);
    llm_timeline_refresh.desired = desired.clone();
    sync_llm_timeline_from_cache(state, snapshot, llm_timeline_cache);

    let Some(desired) = desired else {
        return;
    };

    if llm_timeline_cache.key.as_ref() == Some(&desired)
        || llm_timeline_refresh.in_flight.as_ref() == Some(&desired)
    {
        return;
    }

    if llm_timeline_refresh.in_flight.is_some() {
        return;
    }

    llm_timeline_refresh.in_flight = Some(desired.clone());
    spawn_llm_timeline_refresh(query.clone(), desired, llm_refresh_tx.clone());
}

fn apply_llm_timeline_refresh_result(
    result: LlmTimelineRefreshResult,
    state: &UiState,
    snapshot: &mut DashboardSnapshot,
    llm_timeline_cache: &mut LlmTimelineCache,
    llm_timeline_refresh: &mut LlmTimelineRefreshState,
    query: &QueryService,
    llm_refresh_tx: &mpsc::UnboundedSender<LlmTimelineRefreshResult>,
) {
    let key = LlmTimelineCacheKey {
        trace_id: result.trace_id,
        span_id: result.span_id,
    };

    if llm_timeline_refresh.in_flight.as_ref() == Some(&key) {
        llm_timeline_refresh.in_flight = None;
    }

    if llm_timeline_refresh.desired.as_ref() == Some(&key)
        && let Ok(timeline) = result.timeline
    {
        llm_timeline_cache.key = Some(key.clone());
        llm_timeline_cache.items = timeline;
    }

    sync_llm_timeline_from_cache(state, snapshot, llm_timeline_cache);
    drive_llm_timeline_refresh(
        query,
        state,
        snapshot,
        llm_timeline_cache,
        llm_timeline_refresh,
        llm_refresh_tx,
    );
}

fn snapshot_refresh_interval_ms(tick_rate_ms: u64) -> u64 {
    (tick_rate_ms.saturating_mul(4)).max(MIN_SNAPSHOT_REFRESH_MS)
}

fn spawn_snapshot_refresh(
    query: QueryService,
    filters: QueryFilters,
    rules: crate::findings::Rules,
    request_id: u64,
    refresh_tx: mpsc::UnboundedSender<SnapshotRefreshResult>,
) {
    task::spawn_blocking(move || {
        let snapshot = query.terminal_snapshot(&filters, &rules);
        let _ = refresh_tx.send(SnapshotRefreshResult {
            request_id,
            filters,
            snapshot,
        });
    });
}

fn spawn_llm_timeline_refresh(
    query: QueryService,
    key: LlmTimelineCacheKey,
    refresh_tx: mpsc::UnboundedSender<LlmTimelineRefreshResult>,
) {
    task::spawn_blocking(move || {
        let timeline = query.llm_timeline(&key.trace_id, &key.span_id);
        let _ = refresh_tx.send(LlmTimelineRefreshResult {
            trace_id: key.trace_id,
            span_id: key.span_id,
            timeline,
        });
    });
}

#[cfg(test)]
mod tests {
    use super::{
        MIN_SNAPSHOT_REFRESH_MS, TraceDetailCacheKey, snapshot_refresh_interval_ms, sort_llm_rows,
    };
    use crate::{
        domain::{DashboardSnapshot, LlmSummary, OverviewStats, TraceSummary},
        query::{LogFilters, QueryFilters, TimeWindow},
        ui::{LlmSortMode, UiState},
    };

    fn trace_summary(span_count: i64) -> TraceSummary {
        TraceSummary {
            trace_id: "trace-1".to_string(),
            service_name: "api".to_string(),
            root_name: "request".to_string(),
            span_count,
            error_count: 0,
            duration_ms: 10.0,
            started_at_unix_nano: 1,
        }
    }

    fn filters(search_query: Option<&str>) -> QueryFilters {
        QueryFilters {
            service: Some("api".to_string()),
            errors_only: false,
            time_window: TimeWindow::OneHour,
            search_query: search_query.map(str::to_string),
            log_filters: LogFilters::default(),
        }
    }

    #[test]
    fn trace_detail_cache_key_changes_when_filters_change() {
        let first = TraceDetailCacheKey {
            trace: trace_summary(2),
            filters: filters(None),
        };
        let second = TraceDetailCacheKey {
            trace: trace_summary(2),
            filters: filters(Some("timeout")),
        };

        assert_ne!(first, second);
    }

    #[test]
    fn trace_detail_cache_key_changes_when_trace_summary_changes() {
        let first = TraceDetailCacheKey {
            trace: trace_summary(2),
            filters: filters(None),
        };
        let second = TraceDetailCacheKey {
            trace: trace_summary(3),
            filters: filters(None),
        };

        assert_ne!(first, second);
    }

    #[test]
    fn snapshot_refresh_interval_is_slower_than_render_tick() {
        assert_eq!(snapshot_refresh_interval_ms(750), MIN_SNAPSHOT_REFRESH_MS);
        assert_eq!(snapshot_refresh_interval_ms(1_000), 4_000);
    }

    #[test]
    fn llm_sort_rows_orders_by_tokens_desc() {
        let mut state = UiState {
            llm_sort_mode: LlmSortMode::Tokens,
            ..UiState::default()
        };
        let mut snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: vec![
                llm_summary("span-a", 10, 1.0, 10),
                llm_summary("span-b", 200, 0.5, 12),
                llm_summary("span-c", 50, 2.0, 11),
            ],
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        sort_llm_rows(&mut state, &mut snapshot);

        let ordered = snapshot
            .llm
            .iter()
            .map(|item| item.span_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ordered, vec!["span-b", "span-c", "span-a"]);
    }

    #[test]
    fn llm_sort_rows_preserves_selected_span_across_reorder() {
        let mut state = UiState {
            llm_sort_mode: LlmSortMode::Latency,
            selected_llm: 2,
            ..UiState::default()
        };
        let mut snapshot = DashboardSnapshot {
            services: Vec::new(),
            overview: empty_overview(),
            traces: Vec::new(),
            selected_trace: Vec::new(),
            logs: Vec::new(),
            metrics: Vec::new(),
            llm: vec![
                llm_summary("span-a", 10, 100.0, 10),
                llm_summary("span-b", 20, 900.0, 11),
                llm_summary("span-c", 30, 300.0, 12),
            ],
            llm_rollups: Vec::new(),
            llm_sessions: Vec::new(),
            llm_model_comparisons: Vec::new(),
            llm_top_calls: Vec::new(),
            selected_llm_timeline: Vec::new(),
        };

        let selected_before = snapshot.llm[state.selected_llm].span_id.clone();
        sort_llm_rows(&mut state, &mut snapshot);

        assert_eq!(snapshot.llm[state.selected_llm].span_id, selected_before);
    }

    fn llm_summary(
        span_id: &str,
        tokens: u64,
        latency_ms: f64,
        started_at_unix_nano: i64,
    ) -> LlmSummary {
        LlmSummary {
            trace_id: "trace-1".to_string(),
            span_id: span_id.to_string(),
            started_at_unix_nano,
            service_name: "api".to_string(),
            span_name: format!("Prompt: {span_id}"),
            provider: "openai".to_string(),
            model: "gpt-4.1-mini".to_string(),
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
            total_tokens: Some(tokens),
            cost: None,
            latency_ms: Some(latency_ms),
            status: "STATUS_CODE_OK".to_string(),
            raw_json: serde_json::json!({}),
        }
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
}

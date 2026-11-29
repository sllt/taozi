#![forbid(unsafe_code)]

//! Ratatui terminal TUI dashboard (`O1.1`) for [`taozi::ActorSystem`].
//!
//! Renders:
//! - Tier A (`Shared`) pool summary and per-core Tier B (`Pinned`) shard load & mailbox watermarks
//! - Live scrollable hierarchical supervision tree across both tiers (`TableState`)
//! - Real-time synchronous wait-cycle deadlock alerts
//! - Non-blocking cross-mode serial-boundary JSON actor state inspector
//!
//! [`render_observer_frame`] is completely decoupled from terminal I/O so it can
//! be deterministically rendered and verified under `ratatui::backend::TestBackend`.

use std::io;
use std::time::{Duration, Instant};

use crossterm::cursor::Show;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState, Wrap};
use ratatui::{Frame, Terminal};
use taozi::{ActorInspectReport, ActorSystem, DeadlockCycle, InspectError, SystemStatsSnapshot};
use thiserror::Error;
use tokio::sync::mpsc;

use crate::model::{DeadlockCycleDto, TreeRow, build_supervision_tree};

/// Errors returned by [`run_tui`].
#[derive(Debug, Error)]
pub enum TuiError {
    /// Terminal I/O error.
    #[error("terminal I/O error: {0}")]
    Io(#[from] io::Error),
}

/// View model rendered by [`render_observer_frame`].
#[derive(Clone, Debug)]
pub struct ObserverViewState {
    /// Latest lock-separated `ActorSystem` snapshot.
    pub snapshot: SystemStatsSnapshot,
    /// Currently detected synchronous call wait cycles.
    pub deadlocks: Vec<DeadlockCycle>,
    /// Flattened supervision tree rows derived from `snapshot.actors`.
    pub tree_rows: Vec<TreeRow>,
    /// Currently highlighted row index inside `tree_rows`.
    pub selected_row: usize,
    /// Most recent serial-boundary inspection result.
    pub inspected: Option<ActorInspectReport>,
    /// Optional status/error message from the latest inspect request.
    pub inspect_error: Option<String>,
    /// True while a background serial-boundary inspect request is in flight.
    pub inspect_pending: bool,
}

impl ObserverViewState {
    /// Captures a fresh [`ObserverViewState`] from `system`.
    pub fn capture(system: &ActorSystem) -> Self {
        let snapshot = system.stats_snapshot();
        let deadlocks = system.detect_deadlock_cycles();
        let tree_rows = build_supervision_tree(&snapshot.actors);
        Self {
            snapshot,
            deadlocks,
            tree_rows,
            selected_row: 0,
            inspected: None,
            inspect_error: None,
            inspect_pending: false,
        }
    }

    /// Refreshes `snapshot`, `deadlocks`, and `tree_rows` while clamping selection bounds.
    pub fn refresh(&mut self, system: &ActorSystem) {
        self.snapshot = system.stats_snapshot();
        self.deadlocks = system.detect_deadlock_cycles();
        self.tree_rows = build_supervision_tree(&self.snapshot.actors);
        if self.tree_rows.is_empty() {
            self.selected_row = 0;
        } else if self.selected_row >= self.tree_rows.len() {
            self.selected_row = self.tree_rows.len() - 1;
        }
    }

    /// Moves selection down by one row (wrapping around).
    pub fn select_next(&mut self) {
        if !self.tree_rows.is_empty() {
            self.selected_row = (self.selected_row + 1) % self.tree_rows.len();
        }
    }

    /// Moves selection up by one row (wrapping around).
    pub fn select_prev(&mut self) {
        if !self.tree_rows.is_empty() {
            self.selected_row = if self.selected_row == 0 {
                self.tree_rows.len() - 1
            } else {
                self.selected_row - 1
            };
        }
    }

    /// Returns the local actor `id` of the currently selected supervision tree row.
    pub fn selected_actor_id(&self) -> Option<u64> {
        self.tree_rows.get(self.selected_row).map(|r| r.id)
    }
}

/// Pure Ratatui renderer drawing the complete Taozi Observer dashboard into `frame`.
#[allow(clippy::too_many_lines)]
pub fn render_observer_frame(frame: &mut Frame<'_>, state: &ObserverViewState) {
    let root_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(8),
            Constraint::Min(8),
            Constraint::Length(1),
        ])
        .split(frame.area());

    // 1. Header summary bar
    let timing_label = if state.snapshot.timing_enabled {
        Span::styled(
            " TIMING: ON ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(" TIMING: OFF ", Style::default().fg(Color::DarkGray))
    };

    let dl_count = state.deadlocks.len();
    let dl_badge = if dl_count > 0 {
        Span::styled(
            format!(" DEADLOCKS: {dl_count} "),
            Style::default()
                .fg(Color::White)
                .bg(Color::Red)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            " DEADLOCKS: 0 ",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        )
    };

    let header_line = Line::from(vec![
        Span::styled(
            format!(" Taozi Observer | node={} ", state.snapshot.node_name),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            "| live={} (shared={}, pinned={}) | msgs={} | restarts={} | ",
            state.snapshot.total_live_actors,
            state.snapshot.shared_actor_count,
            state.snapshot.pinned_actor_count,
            state.snapshot.total_messages_processed,
            state.snapshot.total_restarts,
        )),
        timing_label,
        Span::raw(" "),
        dl_badge,
    ]);
    let header = Paragraph::new(header_line).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Runtime Overview"),
    );
    frame.render_widget(header, root_chunks[0]);

    // 2. Upper split: Shard load/watermarks (left) + Deadlock cycles (right)
    let upper = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(root_chunks[1]);

    let mut shard_lines = Vec::with_capacity(state.snapshot.pinned_shards.len() + 1);
    shard_lines.push(Line::from(vec![
        Span::styled(
            "Tier A Shared : ",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            "workers={} actors={} spawns={} stops={}",
            state.snapshot.shared_worker_count,
            state.snapshot.shared_actor_count,
            state.snapshot.total_spawns,
            state.snapshot.total_stops,
        )),
    ]));
    for sh in &state.snapshot.pinned_shards {
        let bar = render_ascii_bar(sh.max_watermark_pct, 12);
        let pct_color = if sh.max_watermark_pct >= 80 {
            Color::Red
        } else if sh.max_watermark_pct >= 50 {
            Color::Yellow
        } else {
            Color::Green
        };
        shard_lines.push(Line::from(vec![
            Span::styled(
                format!("Tier B Pinned#{:<2}: ", sh.shard.0),
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("[{bar}] {:>3}% ", sh.max_watermark_pct),
                Style::default().fg(pct_color),
            ),
            Span::raw(format!(
                "actors={} q={}/{} wakes={} fast={}",
                sh.actor_count,
                sh.total_mailbox_len,
                sh.total_mailbox_capacity,
                sh.remote_wakeups,
                sh.local_fast_enqueues,
            )),
        ]));
    }
    let shards_widget = Paragraph::new(shard_lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title("Shared & Pinned Core Watermarks"),
        )
        .wrap(Wrap { trim: true });
    frame.render_widget(shards_widget, upper[0]);

    let dl_lines: Vec<Line<'_>> = if state.deadlocks.is_empty() {
        vec![Line::from(Span::styled(
            "No synchronous wait-cycle deadlocks detected.",
            Style::default().fg(Color::Green),
        ))]
    } else {
        state
            .deadlocks
            .iter()
            .enumerate()
            .map(|(i, cycle)| {
                let dto = DeadlockCycleDto::from(cycle);
                let max_wait = cycle
                    .hops
                    .iter()
                    .map(|h| h.waiting_millis)
                    .max()
                    .unwrap_or(0);
                Line::from(Span::styled(
                    format!("#{} {} ({max_wait}ms)", i + 1, dto.summary),
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                ))
            })
            .collect()
    };
    let dl_border = if state.deadlocks.is_empty() {
        Style::default()
    } else {
        Style::default().fg(Color::Red)
    };
    let dl_widget = Paragraph::new(dl_lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(dl_border)
                .title("Deadlock Wait Cycles"),
        )
        .wrap(Wrap { trim: true });
    frame.render_widget(dl_widget, upper[1]);

    // 3. Lower split: Scrollable supervision tree table (left) + Serial-boundary Inspector (right)
    let lower = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(root_chunks[2]);

    let rows: Vec<Row<'_>> = state
        .tree_rows
        .iter()
        .map(|r| {
            let tier = match r.shard {
                Some(s) => format!("pinned#{s}"),
                None => String::from("shared"),
            };
            Row::new(vec![
                Cell::from(format!("{}{}", r.prefix, r.label)),
                Cell::from(tier),
                Cell::from(format!("{}/{}", r.mailbox_len, r.mailbox_capacity)),
                Cell::from(r.messages_processed.to_string()),
                Cell::from(r.restarts.to_string()),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Min(20),
            Constraint::Length(9),
            Constraint::Length(9),
            Constraint::Length(9),
            Constraint::Length(4),
        ],
    )
    .header(
        Row::new(vec!["Actor", "Tier", "Mailbox", "Msgs", "Rst"])
            .style(Style::default().add_modifier(Modifier::BOLD)),
    )
    .row_highlight_style(
        Style::default()
            .fg(Color::Black)
            .bg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Supervision Tree"),
    );

    let mut table_state = TableState::default();
    if !state.tree_rows.is_empty() {
        table_state.select(Some(state.selected_row.min(state.tree_rows.len() - 1)));
    }
    frame.render_stateful_widget(table, lower[0], &mut table_state);

    let inspect_text = if state.inspect_pending {
        String::from("Inspecting actor across Shared/Pinned serial boundary...")
    } else if let Some(ref err) = state.inspect_error {
        format!("Inspect error: {err}")
    } else if let Some(ref report) = state.inspected {
        let pretty_state = report.state_json.as_deref().map_or_else(
            || String::from("<Actor::inspect not implemented>"),
            |raw| {
                serde_json::from_str::<serde_json::Value>(raw)
                    .and_then(|v| serde_json::to_string_pretty(&v))
                    .unwrap_or_else(|_| raw.to_owned())
            },
        );
        format!(
            "pid: {}\npath: {}\nmode: {:?}\nmsgs: {} | mbx: {}/{}\n---\n{}",
            report.stats.pid,
            report.stats.path.as_deref().unwrap_or("-"),
            report.stats.mode,
            report.stats.messages_processed,
            report.stats.mailbox_len,
            report.stats.mailbox_capacity,
            pretty_state
        )
    } else {
        String::from("Press [Enter] to inspect selected actor across Shared/Pinned serial boundary.")
    };
    let inspect_widget = Paragraph::new(inspect_text)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title("Serial Inspector"),
        )
        .wrap(Wrap { trim: false });
    frame.render_widget(inspect_widget, lower[1]);

    // 4. Footer keybindings
    let footer = Paragraph::new(Line::from(Span::styled(
        " [q/Esc/Ctrl+C] Quit  [j/k/Up/Down] Select  [Enter] Inspect  [t] Toggle Timing ",
        Style::default().fg(Color::DarkGray),
    )));
    frame.render_widget(footer, root_chunks[3]);
}

fn render_ascii_bar(pct: u8, width: usize) -> String {
    let filled = (usize::from(pct.min(100)) * width) / 100;
    let empty = width.saturating_sub(filled);
    format!("{}{}", "#".repeat(filled), "-".repeat(empty))
}

struct TerminalCleanupGuard {
    alt_screen: bool,
}

impl Drop for TerminalCleanupGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let mut stdout = io::stdout();
        if self.alt_screen {
            let _ = execute!(stdout, LeaveAlternateScreen, Show);
        } else {
            let _ = execute!(stdout, Show);
        }
    }
}

/// Runs the interactive Ratatui terminal TUI until the user presses `q`, `Esc`, or `Ctrl+C`.
///
/// # Errors
///
/// Returns [`TuiError::Io`] on terminal initialization, event polling, or rendering error.
pub async fn run_tui(system: ActorSystem, refresh_interval: Duration) -> Result<(), TuiError> {
    enable_raw_mode()?;
    // Arm cleanup guard IMMEDIATELY after `enable_raw_mode` so any error in
    // `EnterAlternateScreen` still restores cooked mode and visible cursor!
    let mut cleanup = TerminalCleanupGuard { alt_screen: false };
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    cleanup.alt_screen = true;

    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    let mut state = ObserverViewState::capture(&system);
    let tick = refresh_interval.max(Duration::from_millis(50));
    let mut last_refresh = Instant::now();

    // Non-blocking background inspection channel so inspecting a deadlocked actor
    // never freezes `q`/`Esc`/`Ctrl+C` or periodic dashboard redraws.
    let (inspect_tx, mut inspect_rx) =
        mpsc::unbounded_channel::<Result<ActorInspectReport, InspectError>>();

    loop {
        while let Ok(res) = inspect_rx.try_recv() {
            state.inspect_pending = false;
            match res {
                Ok(rep) => {
                    state.inspected = Some(rep);
                    state.inspect_error = None;
                }
                Err(err) => {
                    state.inspect_error = Some(err.to_string());
                }
            }
        }

        terminal.draw(|frame| render_observer_frame(frame, &state))?;

        // Poll + read in ONE bounded blocking call (<= 100ms) so cancellation never hangs shutdown.
        let poll_wait = tick
            .saturating_sub(last_refresh.elapsed())
            .min(Duration::from_millis(100));
        let maybe_event = tokio::task::spawn_blocking(move || -> io::Result<Option<Event>> {
            if event::poll(poll_wait)? {
                Ok(Some(event::read()?))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(io::Error::other)??;

        if let Some(Event::Key(key)) = maybe_event
            && key.kind == KeyEventKind::Press
        {
            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => break,
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
                KeyCode::Down | KeyCode::Char('j') => state.select_next(),
                KeyCode::Up | KeyCode::Char('k') => state.select_prev(),
                KeyCode::Char('t') => {
                    let next = !system.diagnostics_timing_enabled();
                    system.set_diagnostics_timing(next);
                    state.refresh(&system);
                }
                KeyCode::Enter | KeyCode::Char('i') => {
                    if let Some(id) = state.selected_actor_id() {
                        state.inspect_pending = true;
                        state.inspect_error = None;
                        let sys = system.clone();
                        let tx = inspect_tx.clone();
                        tokio::spawn(async move {
                            let res = sys.inspect_actor_by_id(id, Duration::from_secs(2)).await;
                            let _ = tx.send(res);
                        });
                    }
                }
                _ => {}
            }
        }

        if last_refresh.elapsed() >= tick {
            state.refresh(&system);
            last_refresh = Instant::now();
        }
    }

    Ok(())
}

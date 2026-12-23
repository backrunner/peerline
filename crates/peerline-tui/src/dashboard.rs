use self::{
    format::{file_count, format_bytes},
    logs::{
        ActivityScrollCommand, LogEntry, LogKind, activity_content_width, activity_scroll_command,
        activity_visible_rows, log_level_kind, log_view_start, max_log_start, render_log_lines,
        stage_kind,
    },
};
use super::{RecvView, SendView, stage_label};
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use peerline_core::{PeerlineEvent, TransferId, TransferStage};
use ratatui::{Terminal, backend::CrosstermBackend, layout::Rect, text::Line};
use std::{
    collections::VecDeque,
    io,
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc::UnboundedReceiver, watch},
    time,
};

mod format;
mod logs;
mod view;

#[cfg(test)]
mod tests;

const MAX_LOGS: usize = 64;
const MAX_TRANSFERS: usize = 32;
const LOG_COALESCE_LOOKBACK: usize = 24;

pub(super) async fn run_recv(
    view: RecvView,
    events: UnboundedReceiver<PeerlineEvent>,
    quit_signal: Option<watch::Sender<bool>>,
    destination: Option<String>,
) -> anyhow::Result<()> {
    let mut dashboard = Dashboard::new_recv(view);
    dashboard.location = destination;
    run_dashboard(dashboard, events, quit_signal, None).await
}

pub async fn run_send(
    view: SendView,
    events: UnboundedReceiver<PeerlineEvent>,
    quit_signal: Option<watch::Sender<bool>>,
    retry_signal: Option<tokio::sync::mpsc::UnboundedSender<()>>,
) -> anyhow::Result<()> {
    run_dashboard(
        Dashboard::new_send(view, retry_signal.is_some()),
        events,
        quit_signal,
        retry_signal,
    )
    .await
}

struct Dashboard {
    kind: DashboardKind,
    stage: TransferStage,
    status: String,
    route: String,
    location: Option<String>,
    show_code: bool,
    help: bool,
    verbose: bool,
    history: bool,
    history_offset: usize,
    progress: Option<(u64, u64)>,
    active_transfer: Option<TransferId>,
    transfers: Vec<TransferRow>,
    logs: VecDeque<LogEntry>,
    log_scroll_top: Option<usize>,
    started_at: Instant,
    retry_enabled: bool,
}

enum DashboardKind {
    Recv {
        name: String,
        code: String,
        bind: String,
    },
    Send {
        target_label: String,
        target: String,
        code: String,
    },
}

#[derive(Clone)]
struct TransferRow {
    id: TransferId,
    peer: String,
    files: usize,
    bytes: u64,
    progress: Option<(u64, u64)>,
    stage: TransferStage,
    resume_offset: u64,
    started_at: Instant,
}

impl Dashboard {
    fn new_recv(view: RecvView) -> Self {
        Self::new(
            DashboardKind::Recv {
                name: view.name.to_string(),
                code: view.code.to_string(),
                bind: view.bind,
            },
            view.stage,
            view.route_status,
            view.progress,
            false,
        )
    }

    fn new_send(view: SendView, retry_enabled: bool) -> Self {
        Self::new(
            DashboardKind::Send {
                target_label: view.target_label,
                target: view.target,
                code: view.code.to_string(),
            },
            view.stage,
            view.route_status,
            view.progress,
            retry_enabled,
        )
    }

    fn new(
        kind: DashboardKind,
        stage: TransferStage,
        route: String,
        progress: Option<(u64, u64)>,
        retry_enabled: bool,
    ) -> Self {
        Self {
            show_code: matches!(kind, DashboardKind::Recv { .. }),
            kind,
            stage,
            route,
            progress,
            retry_enabled,
            location: None,
            status: String::new(),
            help: false,
            verbose: false,
            history: false,
            history_offset: 0,
            active_transfer: None,
            transfers: Vec::new(),
            logs: VecDeque::new(),
            log_scroll_top: None,
            started_at: Instant::now(),
        }
    }

    fn apply_event(&mut self, event: PeerlineEvent) -> bool {
        let now = Instant::now();
        match event {
            PeerlineEvent::Shutdown => true,
            PeerlineEvent::StageChanged(next) => {
                let should_exit = self.should_exit_after_stage(&next);
                if matches!(
                    next,
                    TransferStage::Discovering | TransferStage::Connecting(_)
                ) && self.active_transfer.is_none()
                {
                    self.progress = None;
                }
                if matches!(next, TransferStage::Complete) {
                    self.progress = self.progress.map(|(_, bytes)| (bytes, bytes));
                }
                self.status.clear();
                self.stage = next.clone();
                let peer = self
                    .active_transfer
                    .and_then(|id| self.transfer_mut(id))
                    .map(|row| {
                        row.stage = next.clone();
                        if matches!(next, TransferStage::Complete) {
                            row.progress = Some((row.bytes, row.bytes));
                        }
                        row.peer.clone()
                    });
                if matches!(next, TransferStage::Complete | TransferStage::Failed(_)) {
                    self.active_transfer = None;
                }
                let kind = if self.waiting() && !matches!(next, TransferStage::Failed(_)) {
                    LogKind::Trace
                } else {
                    stage_kind(&next)
                };
                self.push_log(kind, stage_label(&next), peer);
                should_exit
            }
            PeerlineEvent::TransferStarted {
                id,
                peer,
                files,
                bytes,
                resume_offset,
            } => {
                self.active_transfer = Some(id);
                self.status.clear();
                self.progress = Some((resume_offset, bytes));
                // Send attempts can reuse a transfer ID on another route.
                self.transfers.retain(|row| row.id != id);
                self.transfers.push(TransferRow {
                    id,
                    peer: peer.clone(),
                    files,
                    bytes,
                    progress: self.progress,
                    stage: self.stage.clone(),
                    resume_offset,
                    started_at: now,
                });
                if self.transfers.len() > MAX_TRANSFERS {
                    self.transfers.remove(0);
                }
                let direction = if self.receiving() { "from" } else { "to" };
                let files = file_count(files);
                let size = format_bytes(bytes);
                let message = if resume_offset > 0 {
                    format!(
                        "Resuming {files} {direction} {peer} at {} of {size} archive",
                        format_bytes(resume_offset)
                    )
                } else {
                    format!("Starting {files} {direction} {peer} ({size} archive)")
                };
                self.push_log(LogKind::Info, message, None);
                false
            }
            PeerlineEvent::Progress {
                id,
                bytes_done,
                bytes_total,
            } => {
                let progress = Some((bytes_done, bytes_total));
                let active = self.active_transfer == Some(id);
                if let Some(row) = self.transfer_mut(id) {
                    row.bytes = bytes_total;
                    row.progress = progress;
                    // Receivers can go straight from reading the manifest to byte events.
                    if matches!(row.stage, TransferStage::ReceivingManifest) {
                        row.stage = TransferStage::Transferring;
                    }
                }
                if active || (self.active_transfer.is_none() && self.transfers.is_empty()) {
                    if matches!(self.stage, TransferStage::ReceivingManifest) {
                        self.stage = TransferStage::Transferring;
                    }
                    self.progress = progress;
                }
                false
            }
            PeerlineEvent::Message(message) => {
                self.push_log(LogKind::Info, message.clone(), None);
                self.status = message;
                false
            }
            PeerlineEvent::Log {
                level,
                target,
                message,
            } => {
                self.push_log(log_level_kind(&level), message, Some(target));
                false
            }
        }
    }

    fn receiving(&self) -> bool {
        matches!(self.kind, DashboardKind::Recv { .. })
    }

    fn waiting(&self) -> bool {
        self.receiving()
            && self.active_transfer.is_none()
            && matches!(
                self.stage,
                TransferStage::Discovering
                    | TransferStage::Connecting(_)
                    | TransferStage::Failed(_)
            )
    }

    fn active_transfer_count(&self) -> usize {
        self.transfers
            .iter()
            .filter(|row| {
                !matches!(
                    row.stage,
                    TransferStage::Complete | TransferStage::Failed(_)
                )
            })
            .count()
    }

    fn complete_transfer_count(&self) -> usize {
        self.transfers
            .iter()
            .filter(|row| matches!(row.stage, TransferStage::Complete))
            .count()
    }

    fn failed_transfer_count(&self) -> usize {
        self.transfers
            .iter()
            .filter(|row| matches!(row.stage, TransferStage::Failed(_)))
            .count()
    }

    fn retry_available(&self) -> bool {
        self.retry_enabled
            && matches!(self.kind, DashboardKind::Send { .. })
            && matches!(self.stage, TransferStage::Failed(_))
    }

    fn should_exit_after_stage(&self, stage: &TransferStage) -> bool {
        match self.kind {
            DashboardKind::Recv { .. } => false,
            DashboardKind::Send { .. } => matches!(stage, TransferStage::Complete),
        }
    }

    fn push_log(&mut self, kind: LogKind, text: impl Into<String>, source: Option<String>) {
        let text = text.into();
        let elapsed = self.started_at.elapsed();
        if let Some(index) = self.repeated_log_index(kind, source.as_deref(), &text)
            && let Some(mut entry) = self.logs.remove(index)
        {
            entry.elapsed = elapsed;
            entry.repeat_count = entry.repeat_count.saturating_add(1);
            self.logs.push_back(entry);
            return;
        }

        self.logs.push_back(LogEntry {
            elapsed,
            kind,
            source,
            text,
            repeat_count: 1,
        });
        while self.logs.len() > MAX_LOGS {
            self.logs.pop_front();
        }
    }

    fn repeated_log_index(&self, kind: LogKind, source: Option<&str>, text: &str) -> Option<usize> {
        self.logs
            .iter()
            .enumerate()
            .rev()
            .take(LOG_COALESCE_LOOKBACK)
            .find_map(|(index, entry)| {
                (entry.kind == kind && entry.source.as_deref() == source && entry.text == text)
                    .then_some(index)
            })
    }

    fn activity_lines(&self, width: usize) -> impl DoubleEndedIterator<Item = Line<'static>> {
        self.logs
            .iter()
            .filter(|entry| self.verbose || entry.kind != LogKind::Trace)
            .flat_map(move |entry| render_log_lines(entry, width, self.verbose))
    }

    fn visible_activity_lines(&self, area: Rect) -> Vec<Line<'static>> {
        let visible_rows = activity_visible_rows(area);
        let lines = self.activity_lines(activity_content_width(area));
        if let Some(top) = self.log_scroll_top {
            let lines: Vec<_> = lines.collect();
            let start = log_view_start(lines.len(), visible_rows, Some(top));
            return lines.into_iter().skip(start).take(visible_rows).collect();
        }
        let mut newest: Vec<_> = lines.rev().take(visible_rows).collect();
        newest.reverse();
        newest
    }

    fn handle_activity_scroll_key(&mut self, key: crossterm::event::KeyEvent, area: Rect) -> bool {
        let Some(command) = activity_scroll_command(key) else {
            return false;
        };
        let visible_rows = activity_visible_rows(area);
        let content_width = activity_content_width(area);
        let total_rows = if self.history {
            self.transfers.len()
        } else {
            self.activity_lines(content_width).count()
        };
        let max_start = max_log_start(total_rows, visible_rows);
        let current = if self.history {
            self.history_offset.min(max_start)
        } else {
            log_view_start(total_rows, visible_rows, self.log_scroll_top)
        };
        let page = visible_rows.saturating_sub(1).max(1);
        let next = match command {
            ActivityScrollCommand::Up => current.saturating_sub(1),
            ActivityScrollCommand::Down => current + 1,
            ActivityScrollCommand::PageUp => current.saturating_sub(page),
            ActivityScrollCommand::PageDown => current + page,
            ActivityScrollCommand::Top => 0,
            ActivityScrollCommand::Bottom => max_start,
        }
        .min(max_start);
        if self.history {
            self.history_offset = next;
        } else {
            self.log_scroll_top = (next < max_start).then_some(next);
        }
        true
    }

    fn transfer_mut(&mut self, id: TransferId) -> Option<&mut TransferRow> {
        self.transfers.iter_mut().find(|row| row.id == id)
    }

    fn transfer(&self, id: TransferId) -> Option<&TransferRow> {
        self.transfers.iter().find(|row| row.id == id)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Quit,
    Retry,
    Redraw,
    Ignore,
}

impl Dashboard {
    fn handle_key(&mut self, key: KeyEvent, area: Rect) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::Ignore;
        }
        match key.code {
            KeyCode::Char('?') | KeyCode::F(1) => self.help = !self.help,
            KeyCode::Esc if self.help => self.help = false,
            _ if is_quit_key(key) => return Action::Quit,
            _ if self.help => return Action::Ignore,
            KeyCode::Char('r' | 'R') if self.retry_available() && key.modifiers.is_empty() => {
                self.stage = TransferStage::Discovering;
                self.progress = None;
                self.status = "Retrying send…".into();
                self.history = false;
                self.log_scroll_top = None;
                return Action::Retry;
            }
            KeyCode::Char('c') => self.show_code = !self.show_code,
            KeyCode::Tab | KeyCode::BackTab => self.history = !self.history,
            KeyCode::Char('v') if !self.history => {
                self.verbose = !self.verbose;
                self.log_scroll_top = None;
            }
            _ if self.handle_activity_scroll_key(key, self.layout(area).body) => {}
            _ => return Action::Ignore,
        }
        Action::Redraw
    }
}

async fn run_dashboard(
    mut dashboard: Dashboard,
    mut events: UnboundedReceiver<PeerlineEvent>,
    quit_signal: Option<watch::Sender<bool>>,
    retry_signal: Option<tokio::sync::mpsc::UnboundedSender<()>>,
) -> anyhow::Result<()> {
    crossterm::terminal::enable_raw_mode()?;
    let _cleanup = TerminalCleanup;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, crossterm::terminal::EnterAlternateScreen)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout))?;
    terminal.clear()?;
    let mut tick = time::interval(Duration::from_millis(50));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut dirty = true;
    let mut last_second = 0;
    loop {
        tokio::select! {
            event = events.recv() => {
                if event.is_none_or(|event| dashboard.apply_event(event)) {
                    terminal.draw(|frame| dashboard.draw(frame))?;
                    break;
                }
                // Coalesce bursts of network events into a single frame.
                dirty = true;
            }
            _ = tick.tick() => {
                while event::poll(Duration::ZERO)? {
                    match event::read()? {
                        Event::Key(key) => {
                            let size = terminal.size()?;
                            match dashboard.handle_key(key, Rect::new(0, 0, size.width, size.height)) {
                                Action::Quit => {
                                    if let Some(signal) = &quit_signal {
                                        let _ = signal.send(true);
                                    }
                                    return Ok(());
                                }
                                Action::Retry => {
                                    if let Some(signal) = &retry_signal {
                                        let _ = signal.send(());
                                    }
                                    dirty = true;
                                }
                                Action::Redraw => dirty = true,
                                Action::Ignore => {}
                            }
                        }
                        Event::Resize(_, _) => dirty = true,
                        _ => {}
                    }
                }
                let second = dashboard.started_at.elapsed().as_secs();
                if dirty || second != last_second {
                    terminal.draw(|frame| dashboard.draw(frame))?;
                    last_second = second;
                    dirty = false;
                }
            }
        }
    }
    Ok(())
}

fn is_quit_key(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::Char('q') | KeyCode::Esc)
        || key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL)
}

struct TerminalCleanup;

impl Drop for TerminalCleanup {
    fn drop(&mut self) {
        let mut stdout = io::stdout();
        let _ = crossterm::execute!(
            stdout,
            crossterm::terminal::LeaveAlternateScreen,
            crossterm::cursor::Show
        );
        let _ = crossterm::terminal::disable_raw_mode();
    }
}

use super::format::clock;
use crate::ui::{cells, fit, wrap};
use peerline_core::{PeerlineLogLevel, TransferStage};
use ratatui::{
    layout::Rect,
    style::{Color, Stylize},
    text::{Line, Span},
};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LogKind {
    Info,
    Trace,
    Success,
    Warn,
    Error,
    Status,
}

#[derive(Clone)]
pub(super) struct LogEntry {
    pub(super) elapsed: Duration,
    pub(super) kind: LogKind,
    pub(super) source: Option<String>,
    pub(super) text: String,
    pub(super) repeat_count: usize,
}

pub(super) fn stage_kind(stage: &TransferStage) -> LogKind {
    match stage {
        TransferStage::Complete => LogKind::Success,
        TransferStage::Failed(_) => LogKind::Error,
        _ => LogKind::Status,
    }
}

pub(super) fn log_level_kind(level: &PeerlineLogLevel) -> LogKind {
    match level {
        PeerlineLogLevel::Error => LogKind::Error,
        PeerlineLogLevel::Warn => LogKind::Warn,
        _ => LogKind::Trace,
    }
}

#[derive(Clone, Copy)]
pub(super) enum ActivityScrollCommand {
    Up,
    Down,
    PageUp,
    PageDown,
    Top,
    Bottom,
}

pub(super) fn activity_scroll_command(
    key: crossterm::event::KeyEvent,
) -> Option<ActivityScrollCommand> {
    match key.code {
        crossterm::event::KeyCode::Up | crossterm::event::KeyCode::Char('k') => {
            Some(ActivityScrollCommand::Up)
        }
        crossterm::event::KeyCode::Down | crossterm::event::KeyCode::Char('j') => {
            Some(ActivityScrollCommand::Down)
        }
        crossterm::event::KeyCode::PageUp => Some(ActivityScrollCommand::PageUp),
        crossterm::event::KeyCode::PageDown => Some(ActivityScrollCommand::PageDown),
        crossterm::event::KeyCode::Home => Some(ActivityScrollCommand::Top),
        crossterm::event::KeyCode::End => Some(ActivityScrollCommand::Bottom),
        _ => None,
    }
}

pub(super) fn activity_visible_rows(area: Rect) -> usize {
    area.height.saturating_sub(2) as usize
}

pub(super) fn activity_content_width(area: Rect) -> usize {
    area.width.saturating_sub(4) as usize
}

pub(super) fn log_view_start(
    total_rows: usize,
    visible_rows: usize,
    scroll_top: Option<usize>,
) -> usize {
    let max_start = max_log_start(total_rows, visible_rows);
    scroll_top.unwrap_or(max_start).min(max_start)
}

pub(super) fn max_log_start(total_rows: usize, visible_rows: usize) -> usize {
    total_rows.saturating_sub(visible_rows)
}

pub(super) fn render_log_lines(
    entry: &LogEntry,
    width: usize,
    verbose: bool,
) -> Vec<Line<'static>> {
    let width = width.max(1);
    let (label, color) = match entry.kind {
        LogKind::Info => ("info", Color::Reset),
        LogKind::Trace => ("log", Color::Reset),
        LogKind::Status => ("step", Color::Cyan),
        LogKind::Success => ("done", Color::Green),
        LogKind::Warn => ("warn", Color::Yellow),
        LogKind::Error => ("error", Color::Red),
    };
    let mut prefix = Line::default();
    let elapsed = clock(entry.elapsed);
    if width >= cells(&elapsed) + 39 {
        prefix.push_span(format!("{elapsed}  ").dim());
    }
    if width >= 16 {
        prefix.push_span(format!("{label:<7}").fg(color).bold());
    }
    if verbose && let Some(source) = &entry.source {
        let source = format!("[{}] ", log_source_label(source));
        if width >= 56 && prefix.width() + cells(&source) + 32 <= width {
            prefix.push_span(source.dim());
        }
    }
    let indent = prefix.width();
    let text = if entry.repeat_count > 1 {
        format!("{} (x{})", entry.text, entry.repeat_count)
    } else {
        entry.text.clone()
    };
    let available = width.saturating_sub(indent);
    // A long network identifier should not consume the whole live pane.
    let rows = if !verbose && (width < 48 || entry.kind == LogKind::Warn) {
        vec![fit(&text.replace(['\n', '\r'], " "), available)]
    } else {
        wrap(&text, available)
    };
    rows.into_iter()
        .enumerate()
        .map(|(index, text)| {
            let mut line = if index == 0 {
                std::mem::take(&mut prefix)
            } else {
                Line::from(" ".repeat(indent))
            };
            line.push_span(
                if matches!(
                    entry.kind,
                    LogKind::Error | LogKind::Warn | LogKind::Success
                ) {
                    Span::styled(text, color)
                } else {
                    Span::raw(text)
                },
            );
            line
        })
        .collect()
}

pub(super) fn log_source_label(source: &str) -> &str {
    source
        .strip_prefix("peerline_")
        .or_else(|| source.strip_prefix("peerline::"))
        .unwrap_or(source)
}

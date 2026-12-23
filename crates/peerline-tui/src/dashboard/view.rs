use super::{
    Dashboard, DashboardKind, TransferRow,
    format::{clock, estimated_rate, file_count, format_bytes, percent},
    logs::activity_visible_rows,
};
use crate::{
    connection_route_label,
    ui::{cells, fit, header, help, panel, shortcuts, wrap},
};
use peerline_core::TransferStage;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Stylize},
    text::{Line, Span},
    widgets::Paragraph,
};

pub(super) struct DashboardLayout {
    title: Rect,
    overview: Rect,
    pub(super) body: Rect,
    footer: Rect,
    lines: Vec<Line<'static>>,
    framed: bool,
}

fn phase(stage: &TransferStage, receiving: bool) -> (&'static str, Color) {
    match stage {
        TransferStage::Discovering => ("Finding receiver", Color::Cyan),
        TransferStage::Connecting(_) => ("Connecting", Color::Cyan),
        TransferStage::Authenticating => ("Authenticating", Color::Yellow),
        TransferStage::ReceivingManifest => ("Reading manifest", Color::Cyan),
        TransferStage::Transferring if receiving => ("Receiving", Color::Green),
        TransferStage::Transferring => ("Sending", Color::Green),
        TransferStage::Verifying => ("Verifying", Color::Yellow),
        TransferStage::Complete => ("Complete", Color::Green),
        TransferStage::Failed(_) => ("Failed", Color::Red),
    }
}

impl Dashboard {
    pub(super) fn layout(&self, area: Rect) -> DashboardLayout {
        let framed = area.height >= 10 && area.width >= 24;
        let width = usize::from(area.width.saturating_sub(if framed { 4 } else { 0 }));
        let lines = self.overview_lines(width, area.height);
        let overview_height =
            (lines.len() as u16 + if framed { 2 } else { 0 }).min(area.height.saturating_sub(2));
        let [title, overview, body, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(overview_height),
            Constraint::Min(0),
            Constraint::Length(1),
        ])
        .areas(area);
        DashboardLayout {
            title,
            overview,
            body,
            footer,
            lines,
            framed,
        }
    }

    pub(super) fn draw(&self, frame: &mut Frame<'_>) {
        let area = frame.area();
        let layout = self.layout(area);
        let (state, accent) = if !self.receiving()
            && matches!(self.stage, TransferStage::Transferring)
            && self.progress.is_some_and(|(done, total)| done >= total)
        {
            ("Awaiting confirmation", Color::Yellow)
        } else if self.waiting() {
            ("Waiting for sender", Color::Green)
        } else {
            phase(&self.stage, self.receiving())
        };
        let section = if self.receiving() { "Receive" } else { "Send" };
        frame.render_widget(
            header(
                section,
                state,
                accent,
                &clock(self.started_at.elapsed()),
                area.width,
            ),
            layout.title,
        );
        let mut overview = Paragraph::new(layout.lines);
        if layout.framed {
            let (title, note) = match &self.kind {
                DashboardKind::Recv { bind, .. } => ("Pairing", format!("Listen  {bind}")),
                DashboardKind::Send { .. } => ("Destination", String::new()),
            };
            overview = overview.block(panel(title, &note, area.width));
        }
        frame.render_widget(overview, layout.overview);
        if layout.body.height >= 3 {
            if self.history {
                self.draw_history(frame, layout.body);
            } else {
                self.draw_activity(frame, layout.body);
            }
        }
        self.draw_footer(frame, layout.footer);
        if self.help {
            let mut keys = vec![
                ("Tab", "Activity / transfers"),
                ("c", "Show / hide code"),
                ("↑ ↓  ·  k j", "Scroll one line"),
                ("PgUp PgDn", "Scroll one page"),
                ("Home End", "First / last line (live)"),
                ("v", "Full activity / network"),
            ];
            if self.retry_enabled {
                keys.push(("r", "Retry a failed send"));
            }
            keys.extend([("?  F1", "Toggle shortcuts"), ("q  Ctrl+C", "Quit")]);
            help(frame, &keys);
        }
    }

    fn overview_lines(&self, width: usize, height: u16) -> Vec<Line<'static>> {
        let mut lines = Vec::new();
        let (label, target, code) = match &self.kind {
            DashboardKind::Recv { name, code, .. } => ("Name", name, code),
            DashboardKind::Send {
                target_label,
                target,
                code,
            } => (
                match target_label.as_str() {
                    "endpoint" => "Endpoint",
                    "ip" => "IP",
                    "peer" => "Peer",
                    label => label,
                },
                target,
                code,
            ),
        };
        let indent = if width < 36 { 6 } else { 10 };
        let value_width = width.saturating_sub(indent);
        let label = if cells(label) >= indent { "To" } else { label };
        for (key, value, color) in [
            (label, target.as_str(), Color::Cyan),
            (
                "Code",
                if self.show_code {
                    code.as_str()
                } else {
                    "••••••••"
                },
                Color::Yellow,
            ),
        ] {
            for (index, part) in wrap(value, value_width.max(1)).into_iter().enumerate() {
                let key = if index == 0 { key } else { "" };
                lines.push(Line::from(vec![
                    format!("{key:<indent$}").dim(),
                    part.fg(color).bold(),
                ]));
            }
        }

        if let Some(destination) = &self.location
            && height >= 16
        {
            lines.push(Line::from(vec![
                format!("{:<indent$}", if indent == 6 { "Save" } else { "Save to" }).dim(),
                fit(destination, value_width).into(),
            ]));
        }

        if let TransferStage::Failed(error) = &self.stage {
            let error = format!("Failed · {error}");
            let rows = wrap(&error, width);
            let limit = if height >= 16 { 3 } else { 2 };
            for line in rows.into_iter().take(limit) {
                lines.push(Line::from(line.red().bold()));
            }
            if self.retry_available() && height >= 12 {
                lines.push(Line::from(vec![
                    "r ".cyan().bold(),
                    "Retry this send".into(),
                    "    q ".cyan().bold(),
                    "Quit".into(),
                ]));
            }
        } else if let Some((done, total)) = self.progress {
            let row = self.active_transfer.and_then(|id| self.transfer(id));
            let rate = row.and_then(|row| {
                estimated_rate(row.started_at.elapsed(), row.resume_offset, done, total)
            });
            let mut stats = format!("{} / {}", format_bytes(done), format_bytes(total));
            if width >= 60 {
                stats = format!("Archive   {stats}");
            }
            if let Some((speed, eta)) = rate {
                for part in [speed, eta] {
                    if cells(&stats) + cells(&part) + 3 <= width {
                        stats.push_str("   ");
                        stats.push_str(&part);
                    }
                }
            }
            if let Some(row) = row
                && height >= 13
            {
                let direction = if self.receiving() { "From" } else { "To" };
                let files = file_count(row.files);
                let mut info = format!("{files}   {direction} {}", row.peer);
                if row.resume_offset > 0 {
                    info = format!("Resumed at {}   {info}", format_bytes(row.resume_offset));
                }
                lines.push(Line::from(fit(&info, width)));
            }
            let pct = percent(done, total);
            let bar_width = width.saturating_sub(6);
            let filled = bar_width * pct as usize / 100;
            lines.push(Line::from(vec![
                "━".repeat(filled).green(),
                "─".repeat(bar_width - filled).dark_gray(),
                format!("  {pct:>3}%").green().bold(),
            ]));
            lines.push(Line::from(stats.bold()));
        } else if !self.receiving() {
            if let TransferStage::Connecting(route) = &self.stage {
                lines.push(Line::from(format!(
                    "Route     {}",
                    connection_route_label(route)
                )));
            }
            if !self.status.is_empty() {
                lines.push(Line::from(fit(&self.status, width)));
            } else if matches!(self.stage, TransferStage::Discovering) {
                lines.push(Line::from(fit(&self.route, width)));
            }
        }

        if self.waiting() && height >= 11 {
            let command = format!("peerline send {target} {code} ./file.txt");
            if self.show_code && cells(&command) <= width {
                if height >= 19 {
                    lines.push(Line::default());
                }
                lines.push(Line::from("On sender · replace ./file.txt".dim()));
                lines.push(Line::from(command.bold()));
            } else if self.show_code {
                lines.push(Line::from(
                    fit("Share the name and code privately.", width).dim(),
                ));
            } else {
                lines.push(Line::from("Press c to show the code.".dim()));
            }
            if height >= 17 {
                lines.push(Line::from(vec![
                    "Routes    ".dim(),
                    fit(&self.route, width.saturating_sub(10)).into(),
                ]));
            }
            if let Some(row) = self.transfers.last()
                && matches!(row.stage, TransferStage::Complete)
            {
                let mut summary = format!("Received {}", file_count(row.files));
                for part in [
                    format!(" · {} archive", format_bytes(row.bytes)),
                    format!(" from {}", row.peer),
                ] {
                    if cells(&summary) + cells(&part) <= width {
                        summary.push_str(&part);
                    }
                }
                lines.push(Line::from(fit(&summary, width).green()));
            }
        }
        lines
    }

    fn draw_activity(&self, frame: &mut Frame<'_>, area: Rect) {
        let note = if self.log_scroll_top.is_some() {
            "History · End live"
        } else if !self.verbose && area.width < 80 {
            "Live · v Details"
        } else {
            "Live"
        };
        let title = if self.verbose {
            "Activity + network"
        } else {
            "Activity"
        };
        let mut lines = self.visible_activity_lines(area);
        if lines.is_empty() {
            lines.push(Line::from("Session events will appear here.".dim()));
        }
        frame.render_widget(
            Paragraph::new(lines).block(panel(title, note, area.width)),
            area,
        );
    }

    fn draw_history(&self, frame: &mut Frame<'_>, area: Rect) {
        let summary = format!(
            "{} active   {} done   {} failed",
            self.active_transfer_count(),
            self.complete_transfer_count(),
            self.failed_transfer_count()
        );
        let block = panel(
            &format!("Transfers · {}", self.transfers.len()),
            &summary,
            area.width,
        );
        let visible = activity_visible_rows(area);
        let offset = self
            .history_offset
            .min(self.transfers.len().saturating_sub(visible));
        let mut lines = self
            .transfers
            .iter()
            .rev()
            .skip(offset)
            .take(visible)
            .map(|row| history_line(row, self.receiving(), area.width.saturating_sub(4) as usize))
            .collect::<Vec<_>>();
        if lines.is_empty() {
            lines.push(Line::from("No transfers started yet.".dim()));
        }
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }

    fn draw_footer(&self, frame: &mut Frame<'_>, area: Rect) {
        let mut keys = Vec::new();
        if self.retry_available() {
            keys.push(("r", "Retry"));
        }
        keys.extend([("q", "Quit"), ("?", "Help")]);
        if self.log_scroll_top.is_some() && !self.history {
            keys.push(("End", "Live"));
        }
        let transfers = if area.width < 50 {
            format!("List ({})", self.transfers.len())
        } else {
            format!("Transfers ({})", self.transfers.len())
        };
        keys.push(("Tab", if self.history { "Activity" } else { &transfers }));
        keys.push((
            "c",
            if area.width < 50 {
                "Code"
            } else if self.show_code {
                "Hide code"
            } else {
                "Show code"
            },
        ));
        keys.push(("↑↓", "Scroll"));
        if !self.history {
            keys.push(("v", if self.verbose { "Less" } else { "Details" }));
        }
        frame.render_widget(shortcuts(area.width, &keys), area);
    }
}

fn history_line(row: &TransferRow, receiving: bool, width: usize) -> Line<'static> {
    let (stage, color) = phase(&row.stage, receiving);
    let progress = row.progress.map_or(0, |(done, total)| percent(done, total));
    let stage_width = if width < 48 { 10 } else { 18 };
    let mut line = Line::from(vec![
        format!("{:<stage_width$}", fit(stage, stage_width - 1))
            .fg(color)
            .bold(),
        format!("{progress:>3}%  ").into(),
    ]);
    if width >= 72 {
        line.push_span(format!(
            "{:<10} {:>10} archive   ",
            file_count(row.files),
            format_bytes(row.bytes)
        ));
    }
    if (48..72).contains(&width) {
        line.push_span(format!("{:<10} ", file_count(row.files)));
    }
    line.push_span(Span::raw(fit(
        &row.peer,
        width.saturating_sub(line.width()),
    )));
    line
}

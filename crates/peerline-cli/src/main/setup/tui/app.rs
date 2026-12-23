use crate::doctor::{DependencyReport, DependencyStatus, DoctorReport, InstallPlan};
use peerline_tui::ui::{cells, fit, header, help, panel, shortcuts, wrap};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Stylize},
    text::Line,
    widgets::Paragraph,
};
use std::collections::VecDeque;

const MAX_LOGS: usize = 32;

pub(super) struct SetupApp {
    report: DoctorReport,
    selected: usize,
    detail_top: usize,
    logs: VecDeque<String>,
    pub(super) help: bool,
}

impl SetupApp {
    pub(super) fn new(report: DoctorReport) -> Self {
        let selected = report
            .dependencies
            .iter()
            .position(DependencyReport::needs_action)
            .unwrap_or(0);
        Self {
            report,
            selected,
            detail_top: 0,
            logs: VecDeque::new(),
            help: false,
        }
    }

    pub(super) fn selected_dependency(&self) -> Option<&DependencyReport> {
        self.report.dependencies.get(self.selected)
    }

    pub(super) fn installable_action_indices(&self) -> Vec<usize> {
        self.report
            .dependencies
            .iter()
            .enumerate()
            .filter(|(_, item)| item.needs_action() && item.install.is_some())
            .map(|(index, _)| index)
            .collect()
    }

    pub(super) fn set_selected(&mut self, selected: usize) {
        self.selected = selected.min(self.report.dependencies.len().saturating_sub(1));
        self.detail_top = 0;
    }

    pub(super) fn move_selection(&mut self, delta: isize) {
        self.set_selected(self.selected.saturating_add_signed(delta));
    }

    pub(super) fn scroll_details(&mut self, area: Rect, down: bool) {
        let details = setup_layout(area, self.report.dependencies.len()).details;
        let page = usize::from(details.height.saturating_sub(3).max(1));
        if down {
            let count = self
                .detail_lines(details.width.saturating_sub(4) as usize)
                .len();
            let max_top = count.saturating_sub(usize::from(details.height.saturating_sub(2)));
            self.detail_top = self.detail_top.saturating_add(page).min(max_top);
        } else {
            self.detail_top = self.detail_top.saturating_sub(page);
        }
    }

    pub(super) fn push_log(&mut self, message: impl Into<String>) {
        self.logs.push_back(message.into());
        while self.logs.len() > MAX_LOGS {
            self.logs.pop_front();
        }
    }

    pub(super) fn refresh_report(&mut self, report: DoctorReport) {
        let key = self.selected_dependency().map(|dependency| &dependency.key);
        let next = report
            .dependencies
            .iter()
            .position(|item| Some(&item.key) == key)
            .unwrap_or(0);
        self.report = report;
        self.set_selected(next);
    }

    pub(super) fn draw(&mut self, frame: &mut Frame<'_>) {
        let area = frame.area();
        let layout = setup_layout(area, self.report.dependencies.len());
        let count = self.report.actionable_dependencies().len();
        let (status, color) = if self.report.dependencies.is_empty() {
            ("No checks".into(), Color::Yellow)
        } else if count == 0 {
            ("All checks passed".into(), Color::Green)
        } else {
            (format!("{count} to review"), Color::Yellow)
        };
        let manager = self
            .report
            .package_manager
            .as_ref()
            .map_or("No package manager", |m| m.label());
        let platform = &self.report.platform;
        let extra = format!("{} {} · {manager}", platform.os.label(), platform.arch);
        frame.render_widget(
            header("Setup", &status, color, &extra, area.width),
            layout.title,
        );
        self.draw_checks(frame, layout.checks);
        self.draw_details(frame, layout.details);
        self.draw_activity(frame, layout.activity);
        self.draw_footer(frame, layout.footer);
        if self.help {
            help(
                frame,
                &[
                    ("↑ ↓  ·  k j", "Select a check"),
                    ("Home End", "First / last check"),
                    ("PgUp PgDn", "Scroll instructions"),
                    ("Enter", "Review selected steps"),
                    ("a", "Review all steps"),
                    ("r", "Run checks again"),
                    ("?  F1", "Toggle shortcuts"),
                    ("q  Ctrl+C", "Quit"),
                ],
            );
        }
    }

    fn draw_checks(&self, frame: &mut Frame<'_>, area: Rect) {
        let framed = area.height >= 3;
        let visible = usize::from(if framed { area.height - 2 } else { area.height });
        let width = usize::from(area.width.saturating_sub(if framed { 4 } else { 0 }));
        let total = self.report.dependencies.len();
        let start = self
            .selected
            .saturating_sub(visible / 2)
            .min(total.saturating_sub(visible));
        let mut rows = Vec::new();
        for (index, item) in self
            .report
            .dependencies
            .iter()
            .enumerate()
            .skip(start)
            .take(visible)
        {
            let selected = index == self.selected;
            let marker = if selected { "› " } else { "  " };
            let (status, color) = match item.status {
                DependencyStatus::Ok => ("Ready", Color::Green),
                DependencyStatus::Missing => ("Missing", Color::Yellow),
                DependencyStatus::Broken => ("Broken", Color::Red),
            };
            let mut line = Line::from(vec![
                marker.cyan().bold(),
                format!("{status:<10}").fg(color),
                fit(&item.label, width.saturating_sub(12)).into(),
            ]);
            if width >= line.width() + 14
                && let Some(plan) = &item.install
            {
                let kind = plan_action(plan);
                line.push_span(" ".repeat(width - line.width() - kind.len() - 1));
                line.push_span(kind.cyan());
            }
            if selected {
                if width > line.width() {
                    line.push_span(" ".repeat(width - line.width()));
                }
                line = Line::from(line.to_string().black().on_cyan().bold());
            }
            rows.push(line);
        }
        let mut list = Paragraph::new(rows);
        if framed {
            let position = if total > 0 {
                format!("{} / {total}", self.selected + 1)
            } else {
                String::new()
            };
            list = list.block(panel("Checks", &position, area.width));
        }
        frame.render_widget(list, area);
    }

    fn detail_lines(&self, width: usize) -> Vec<Line<'static>> {
        let Some(item) = self.selected_dependency() else {
            return vec![Line::from("Press r to check again.")];
        };
        let mut lines = Vec::new();
        let mut add = |text: &str, color: Color| {
            lines.extend(
                wrap(text, width)
                    .into_iter()
                    .map(|row| Line::from(row.fg(color))),
            );
        };
        add(&item.detail, Color::Reset);
        if let Some(path) = &item.command_path {
            add(&format!("Path     {path}"), Color::Reset);
        }
        if let Some(version) = &item.version {
            add(&format!("Version  {version}"), Color::Reset);
        }
        if let Some(plan) = &item.install {
            add("", Color::Reset);
            add(&plan.summary, Color::Cyan);
            for cmd in &plan.commands {
                let label = if cmd.program.is_some() {
                    "$"
                } else {
                    "Manual ·"
                };
                add(&format!("{label} {}", cmd.display), Color::Yellow);
            }
            for note in &plan.notes {
                add(note, Color::Reset);
            }
        } else if item.needs_action() {
            add(
                "No install steps available. Check your system configuration.",
                Color::Yellow,
            );
        } else {
            add("No action needed.", Color::Green);
        }
        lines
    }

    fn draw_details(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let rows = self.detail_lines(usize::from(area.width.saturating_sub(4)));
        let visible = usize::from(area.height.saturating_sub(2));
        let max_top = rows.len().saturating_sub(visible);
        self.detail_top = self.detail_top.min(max_top);
        let title = self
            .selected_dependency()
            .map_or("Details", |item| item.label.as_str());
        let note = if max_top == 0 {
            String::new()
        } else if usize::from(area.width) < cells(title) + 32 {
            "PgUp/Dn".into()
        } else {
            format!(
                "{}–{} / {}  PgUp PgDn",
                self.detail_top + 1,
                self.detail_top + visible,
                rows.len()
            )
        };
        let title_width = usize::from(area.width).saturating_sub(cells(&note) + 8);
        let block = panel(&fit(title, title_width), &note, area.width);
        let visible_rows = rows
            .into_iter()
            .skip(self.detail_top)
            .take(visible)
            .collect::<Vec<_>>();
        frame.render_widget(Paragraph::new(visible_rows).block(block), area);
    }

    fn draw_activity(&self, frame: &mut Frame<'_>, area: Rect) {
        let framed = area.height >= 3;
        let width = area.width.saturating_sub(if framed { 4 } else { 0 }) as usize;
        let height = area.height.saturating_sub(if framed { 2 } else { 0 }) as usize;
        let mut lines: Vec<_> = self
            .logs
            .iter()
            .rev()
            .flat_map(|entry| wrap(entry, width).into_iter().rev())
            .take(height)
            .map(Line::from)
            .collect();
        lines.reverse();
        if lines.is_empty() {
            let hint = match self.selected_dependency().and_then(|d| d.install.as_ref()) {
                Some(plan) if plan_action(plan) == "Guide" => {
                    "Enter opens manual instructions. Press r to recheck after setup."
                }
                Some(_) => "Enter reviews the steps. Confirm each command before it runs.",
                None => "Press r to check again after making changes.",
            };
            lines.extend(
                wrap(hint, width)
                    .into_iter()
                    .map(|line| Line::from(line.dim())),
            );
            if framed && lines.len() + 3 < height {
                for note in &self.report.notes {
                    let rows = wrap(note, width);
                    if lines.len() + 1 + rows.len() > height {
                        break;
                    }
                    lines.push(Line::default());
                    lines.extend(rows.into_iter().map(Line::from));
                }
            }
        }
        let mut body = Paragraph::new(lines);
        if framed {
            let title = if self.logs.is_empty() {
                "Next steps"
            } else {
                "Activity"
            };
            body = body.block(panel(title, "", area.width));
        }
        frame.render_widget(body, area);
    }

    fn draw_footer(&self, frame: &mut Frame<'_>, area: Rect) {
        let mut keys = vec![("↑↓", if area.width < 48 { "Move" } else { "Select" })];
        if let Some(plan) = self.selected_dependency().and_then(|d| d.install.as_ref()) {
            keys.push(("Enter", plan_action(plan)));
        }
        keys.extend([("q", "Quit"), ("?", "Help"), ("r", "Refresh")]);
        if !self.installable_action_indices().is_empty() {
            keys.push(("a", "All steps"));
        }
        keys.push(("PgUp/Dn", "Details"));
        frame.render_widget(shortcuts(area.width, &keys), area);
    }
}

fn plan_action(plan: &InstallPlan) -> &'static str {
    if plan.commands.iter().any(|cmd| cmd.program.is_some()) {
        "Review"
    } else {
        "Guide"
    }
}

struct SetupLayout {
    title: Rect,
    checks: Rect,
    details: Rect,
    activity: Rect,
    footer: Rect,
}

fn setup_layout(area: Rect, count: usize) -> SetupLayout {
    let wide = area.width >= 100 && area.height >= 14;
    let [title, body, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .areas(area);
    let checks_height = if area.height >= 12 {
        (count as u16).clamp(1, 7) + 2
    } else {
        1
    };
    let (checks, details, activity) = if wide {
        let [left, right] =
            Layout::horizontal([Constraint::Length(42), Constraint::Min(0)]).areas(body);
        let [checks, activity] =
            Layout::vertical([Constraint::Length(checks_height), Constraint::Min(0)]).areas(left);
        (checks, right, activity)
    } else {
        let activity_height = match area.height {
            0..=12 => 0,
            13..=21 => 1,
            _ => 5,
        };
        let [checks, details, activity] = Layout::vertical([
            Constraint::Length(checks_height),
            Constraint::Min(0),
            Constraint::Length(activity_height),
        ])
        .areas(body);
        (checks, details, activity)
    };
    SetupLayout {
        title,
        checks,
        details,
        activity,
        footer,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doctor::model::{ConfigReport, ConfigStatus, InstallCommand, PlatformReport};
    use ratatui::{Terminal, backend::TestBackend};

    fn report() -> DoctorReport {
        let ready = DependencyReport {
            key: "builtin".into(),
            label: "Built in".into(),
            status: DependencyStatus::Ok,
            detail: "Already available".into(),
            command_path: None,
            version: None,
            install: None,
        };
        let missing = DependencyReport {
            key: "tor".into(),
            label: "Tor onion routing".into(),
            status: DependencyStatus::Missing,
            detail: "Not found".into(),
            install: Some(InstallPlan {
                summary: "Install Tor".into(),
                commands: vec![InstallCommand::manual("brew install tor")],
                notes: vec![
                    "Check your configuration. ".repeat(12),
                    "Last instruction".into(),
                ],
            }),
            ..ready.clone()
        };
        DoctorReport {
            platform: PlatformReport::current(),
            package_manager: None,
            config: ConfigReport {
                path: None,
                status: ConfigStatus::Missing,
                saved_name: None,
                node_id_present: false,
                error: None,
            },
            dependencies: vec![ready, missing],
            notes: vec![],
        }
    }

    fn screen(app: &mut SetupApp, width: u16, height: u16) -> String {
        let mut term = Terminal::new(TestBackend::new(width, height)).unwrap();
        term.draw(|frame| app.draw(frame)).unwrap();
        term.backend()
            .buffer()
            .content()
            .chunks(width as usize)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn prioritizes_actionable_check_and_keeps_it_selected_across_refresh() {
        let mut app = SetupApp::new(report());
        assert_eq!(app.selected, 1);
        let wide = screen(&mut app, 110, 22);
        assert!(wide.contains("› Missing"));
        assert!(wide.contains("Enter Guide"));
        assert!(wide.contains("Manual · brew install tor"));
        let mut fresh = report();
        fresh.dependencies.reverse();
        fresh.dependencies[0].install.as_mut().unwrap().commands =
            vec![InstallCommand::executable("brew", ["install", "tor"])];
        app.refresh_report(fresh);
        assert_eq!(app.selected, 0);
        assert!(screen(&mut app, 80, 24).contains("Enter Review"));
        app.move_selection(1);
        let ready = screen(&mut app, 80, 24);
        assert!(!ready.contains("Enter Review"));
        assert!(ready.contains("No action needed"));
    }

    #[test]
    fn small_window_can_page_to_final_instruction_and_resize_without_losing_focus() {
        let mut app = SetupApp::new(report());
        let area = Rect::new(0, 0, 40, 12);
        let top = screen(&mut app, 40, 12);
        for label in ["PgUp/Dn", "? Help", "q Quit", "Enter Guide"] {
            assert!(top.contains(label), "{top}");
        }
        for _ in 0..12 {
            app.scroll_details(area, true);
        }
        assert!(screen(&mut app, 40, 12).contains("Last instruction"));
        assert!(screen(&mut app, 120, 32).contains("Install Tor"));
        assert_eq!(app.detail_top, 0);
        assert_eq!(app.selected_dependency().unwrap().key, "tor");
    }

    #[test]
    fn long_check_list_follows_selection_and_empty_report_is_safe() {
        let mut data = report();
        for index in 0..12 {
            data.dependencies.push(DependencyReport {
                key: index.to_string(),
                label: format!("Check {index}"),
                ..data.dependencies[0].clone()
            });
        }
        let mut app = SetupApp::new(data);
        app.set_selected(usize::MAX);
        assert!(screen(&mut app, 48, 17).contains("› Ready     Check 11"));
        app.report.dependencies.clear();
        app.move_selection(1);
        assert!(screen(&mut app, 48, 17).contains("No checks"));
        for (width, height) in [(1, 1), (12, 4), (26, 9)] {
            screen(&mut app, width, height);
        }
    }
}

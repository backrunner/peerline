use self::app::SetupApp;
use super::install::run_install_plan_in_normal_terminal;
use crate::doctor::{self, DependencyReport, DoctorReport, InstallPlan};
use crossterm::{
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{Terminal, backend::CrosstermBackend, layout::Rect};
use std::{
    io::{self, Write},
    time::Duration,
};
use tokio::time;

mod app;

pub(super) async fn run_setup_tui(report: DoctorReport) -> anyhow::Result<()> {
    enable_raw_mode()?;
    let _cleanup = TerminalCleanup;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let mut app = SetupApp::new(report);
    let mut tick = time::interval(Duration::from_millis(50));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut dirty = true;

    loop {
        if dirty {
            terminal.draw(|frame| app.draw(frame))?;
            dirty = false;
        }
        tick.tick().await;
        while event::poll(Duration::ZERO)? {
            dirty = true;
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Release => {}
                Event::Key(key) if matches!(key.code, KeyCode::Char('?') | KeyCode::F(1)) => {
                    app.help = !app.help;
                }
                Event::Key(key) if app.help && key.code == KeyCode::Esc => app.help = false,
                Event::Key(key) if is_quit_key(key) => return Ok(()),
                Event::Key(_) if app.help => {}
                Event::Key(key) if is_refresh_key(key) => {
                    app.push_log("Checking dependencies…");
                    terminal.draw(|frame| app.draw(frame))?;
                    app.refresh_report(doctor::collect_report().await);
                    app.push_log("Checks refreshed");
                }
                Event::Key(key) if is_install_all_key(key) && key.kind == KeyEventKind::Press => {
                    install_all_actionable(&mut app, &mut terminal).await?;
                }
                Event::Key(key)
                    if key.code == KeyCode::Enter && key.kind == KeyEventKind::Press =>
                {
                    install_selected(&mut app, &mut terminal).await?;
                }
                Event::Key(key) => match key.code {
                    KeyCode::Up | KeyCode::Char('k') => app.move_selection(-1),
                    KeyCode::Down | KeyCode::Char('j') => app.move_selection(1),
                    KeyCode::Home => app.set_selected(0),
                    KeyCode::End => app.set_selected(usize::MAX),
                    KeyCode::PageUp | KeyCode::PageDown => {
                        let size = terminal.size()?;
                        app.scroll_details(
                            Rect::new(0, 0, size.width, size.height),
                            key.code == KeyCode::PageDown,
                        );
                    }
                    _ => {}
                },
                _ => {}
            }
        }
    }
}

async fn install_all_actionable(
    app: &mut SetupApp,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> anyhow::Result<()> {
    let targets = app.installable_action_indices();
    if targets.is_empty() {
        app.push_log("no installable dependencies need action");
        return Ok(());
    }
    for index in targets {
        app.set_selected(index);
        install_selected(app, terminal).await?;
    }
    Ok(())
}

async fn install_selected(
    app: &mut SetupApp,
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
) -> anyhow::Result<()> {
    let Some(dependency) = app.selected_dependency().cloned() else {
        return Ok(());
    };
    let Some(plan) = dependency.install.clone() else {
        app.push_log(format!("{} needs no install action", dependency.label));
        return Ok(());
    };

    app.push_log(format!("Reviewing steps for {}", dependency.label));
    terminal.draw(|frame| app.draw(frame))?;
    terminal.show_cursor()?;
    match run_install_plan_in_shell(&dependency, &plan) {
        Ok(outcome) => app.push_log(outcome),
        Err(error) => {
            app.push_log(format!(
                "{} setup did not complete: {error:#}",
                dependency.label
            ));
            app.push_log("review the terminal output, then retry or install manually");
        }
    }
    terminal.clear()?;
    terminal.draw(|frame| app.draw(frame))?;
    app.refresh_report(doctor::collect_report().await);
    Ok(())
}

fn run_install_plan_in_shell(
    dependency: &DependencyReport,
    plan: &InstallPlan,
) -> anyhow::Result<String> {
    leave_tui()?;
    let result = run_install_plan_in_normal_terminal(dependency, plan);
    let resume = prompt_to_return();
    enter_tui()?;
    resume?;
    result
}

fn prompt_to_return() -> anyhow::Result<()> {
    println!();
    print!("Press Enter to return to peerline setup...");
    let _ = io::stdout().flush();
    let mut line = String::new();
    let _ = io::stdin().read_line(&mut line);
    Ok(())
}

fn enter_tui() -> anyhow::Result<()> {
    enable_raw_mode()?;
    crossterm::execute!(io::stdout(), EnterAlternateScreen)?;
    Ok(())
}

fn leave_tui() -> anyhow::Result<()> {
    crossterm::execute!(io::stdout(), LeaveAlternateScreen)?;
    disable_raw_mode()?;
    Ok(())
}

fn is_quit_key(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::Char('q') | KeyCode::Esc)
        || matches!(
            key.code,
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL)
        )
}

fn is_refresh_key(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::Char('r') | KeyCode::Char('R')) && key.modifiers.is_empty()
}

fn is_install_all_key(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::Char('a') | KeyCode::Char('A')) && key.modifiers.is_empty()
}

struct TerminalCleanup;

impl Drop for TerminalCleanup {
    fn drop(&mut self) {
        let _ = crossterm::execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
        let _ = disable_raw_mode();
    }
}

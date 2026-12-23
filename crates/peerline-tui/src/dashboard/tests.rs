use super::{
    Action, Dashboard,
    format::{estimated_rate, percent},
    logs::{LogEntry, LogKind, log_source_label, render_log_lines},
};
use crate::{RecvView, SendView};
use crossterm::event::{KeyCode, KeyEventKind};
use peerline_core::{
    ConnectionRoute, HumanCode, HumanName, PeerlineEvent, TransferId, TransferStage,
};
use ratatui::{Terminal, backend::TestBackend, layout::Rect, text::Line};
use std::time::Duration;

fn recv_dashboard() -> Dashboard {
    Dashboard::new_recv(RecvView {
        name: HumanName::parse("river-mango-42").unwrap(),
        code: HumanCode::parse("rose-lime-iris-jade-1234").unwrap(),
        bind: "127.0.0.1:43117".into(),
        route_status: "ready".into(),
        stage: TransferStage::Discovering,
        progress: None,
    })
}

fn send_dashboard() -> Dashboard {
    Dashboard::new_send(
        SendView {
            target_label: "peer".into(),
            target: "river-mango-42".into(),
            code: HumanCode::parse("rose-lime-iris-jade-1234").unwrap(),
            route_status: "ready".into(),
            stage: TransferStage::Discovering,
            progress: None,
        },
        true,
    )
}

fn line_text(line: Line<'_>) -> String {
    line.spans
        .into_iter()
        .map(|span| span.content.into_owned())
        .collect()
}

fn key(code: crossterm::event::KeyCode) -> crossterm::event::KeyEvent {
    crossterm::event::KeyEvent::new(code, crossterm::event::KeyModifiers::NONE)
}

fn screen(dashboard: &Dashboard, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| dashboard.draw(frame)).unwrap();
    terminal
        .backend()
        .buffer()
        .content()
        .chunks(width as usize)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn pairing_info_survives_background_discovery_and_code_can_be_concealed() {
    let mut dashboard = recv_dashboard();
    dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Connecting(
        ConnectionRoute::Libp2pQuic,
    )));
    dashboard.location = Some("/tmp/inbox".into());
    let full = screen(&dashboard, 80, 24);
    assert!(full.contains("Save to   /tmp/inbox"));
    assert_eq!(full.matches("PEERLINE").count(), 1);
    assert!(full.contains("Waiting for sender"));
    assert!(full.contains("peerline send river-mango-42 rose-lime-iris-jade-1234 ./file.txt"));
    assert!(full.contains("127.0.0.1:43117"));
    dashboard.handle_key(key(KeyCode::Char('c')), Rect::new(0, 0, 80, 24));
    let hidden = screen(&dashboard, 80, 24);
    assert!(!hidden.contains("rose-lime"));
    assert!(hidden.contains("Show code"));
}

#[test]
fn pairing_code_is_rendered_without_middle_truncation() {
    let dashboard = recv_dashboard();
    let narrow = screen(&dashboard, 20, 12);
    assert!(
        narrow
            .split_whitespace()
            .collect::<String>()
            .contains("rose-lime-iris-jade-1234"),
        "{narrow}"
    );
    assert!(narrow.contains("q Quit"));
    assert!(screen(&dashboard, 40, 12).contains("rose-lime-iris-jade-1234"));
}

#[test]
fn failure_offers_one_retry_without_echoing_the_code_or_quitting_from_help() {
    let mut dashboard = send_dashboard();
    let area = Rect::new(0, 0, 44, 13);
    dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Failed(
        "Connection refused".into(),
    )));
    let failed = screen(&dashboard, 44, 13);
    for label in ["Connection refused", "r Retry", "q Quit", "? Help"] {
        assert!(failed.contains(label), "{failed}");
    }
    assert!(!failed.contains("rose-lime"));
    assert!(!failed.contains("waiting for the first peer"));
    dashboard.handle_key(key(KeyCode::Char('?')), area);
    assert!(screen(&dashboard, 44, 13).contains("Esc close"));
    assert_eq!(
        dashboard.handle_key(key(KeyCode::Char('r')), area),
        Action::Ignore
    );
    assert_eq!(
        dashboard.handle_key(key(KeyCode::Esc), area),
        Action::Redraw
    );
    assert!(!dashboard.help);
    let mut released = key(KeyCode::Char('r'));
    released.kind = KeyEventKind::Release;
    assert_eq!(dashboard.handle_key(released, area), Action::Ignore);
    assert_eq!(
        dashboard.handle_key(key(KeyCode::Char('r')), area),
        Action::Retry
    );
    assert_eq!(
        dashboard.handle_key(key(KeyCode::Char('r')), area),
        Action::Ignore
    );
    assert!(!screen(&dashboard, 44, 13).contains("r Retry"));
    assert_eq!(dashboard.handle_key(key(KeyCode::Esc), area), Action::Quit);
}

#[test]
fn progress_uses_archive_bytes_and_excludes_resumed_work_from_speed() {
    assert_eq!(percent(u64::MAX - 1, u64::MAX), 99);
    assert_eq!(percent(0, 0), 0);
    assert_eq!(percent(110, 100), 100);
    assert_eq!(
        estimated_rate(Duration::from_secs(2), 2048, 4096, 8192),
        Some(("1.0 KiB/s".into(), "ETA 00:04".into()))
    );
    assert_eq!(estimated_rate(Duration::ZERO, 0, 99, 100), None);
    let mut dashboard = recv_dashboard();
    let id = TransferId::random();
    dashboard.apply_event(PeerlineEvent::TransferStarted {
        id,
        peer: "laptop".into(),
        files: 2,
        bytes: 8192,
        resume_offset: 2048,
    });
    dashboard.apply_event(PeerlineEvent::StageChanged(
        TransferStage::ReceivingManifest,
    ));
    dashboard.transfers[0].started_at -= Duration::from_secs(2);
    dashboard.apply_event(PeerlineEvent::Progress {
        id,
        bytes_done: 4096,
        bytes_total: 8192,
    });
    let frame = screen(&dashboard, 80, 24);
    for label in [
        "Receiving",
        "50%",
        "Resumed at 2.0 KiB",
        "4.0 KiB / 8.0 KiB",
        "/s",
        "ETA",
    ] {
        assert!(frame.contains(label), "{frame}");
    }
    dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Complete));
    dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Discovering));
    assert!(dashboard.progress.is_none());
    assert!(screen(&dashboard, 80, 24).contains("Received 2 files"));
}

#[test]
fn history_tracks_reused_ids_and_scrolls_independently_from_activity() {
    let mut dashboard = send_dashboard();
    let area = Rect::new(0, 0, 80, 16);
    for n in 0..16 {
        let id = TransferId::random();
        for peer in [format!("old-{n}"), format!("new-{n}")] {
            dashboard.apply_event(PeerlineEvent::TransferStarted {
                id,
                peer,
                files: 2,
                bytes: 100,
                resume_offset: 0,
            });
        }
        dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Transferring));
        dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Complete));
    }
    assert_eq!(dashboard.transfers.len(), 16);
    dashboard.handle_key(key(KeyCode::Home), area);
    dashboard.handle_key(key(KeyCode::Tab), area);
    let history = screen(&dashboard, 80, 16);
    assert!(history.contains("16 done"));
    assert!(history.contains("new-15"));
    dashboard.handle_key(key(KeyCode::End), area);
    assert!(screen(&dashboard, 80, 16).contains("new-0"));
    dashboard.handle_key(key(KeyCode::Tab), area);
    assert_eq!(dashboard.log_scroll_top, Some(0));
}

#[test]
fn verbose_toggle_preserves_warnings_and_wraps_unicode_in_terminal_cells() {
    let mut dashboard = recv_dashboard();
    let area = Rect::new(0, 0, 60, 24);
    dashboard.push_log(LogKind::Trace, "network detail", None);
    dashboard.push_log(LogKind::Warn, "网络不可用", None);
    let frame = screen(&dashboard, 60, 24);
    assert!(!frame.contains("network detail"));
    assert!(frame.contains("warn"));
    dashboard.handle_key(key(KeyCode::Char('v')), area);
    assert!(screen(&dashboard, 60, 24).contains("network detail"));
    for width in 1..100 {
        let entry = LogEntry {
            elapsed: Duration::from_secs(28880),
            kind: LogKind::Warn,
            source: Some("网络".into()),
            text: "正在接收 测试e\u{301} /路径/文件夹/文件.zip".into(),
            repeat_count: 2,
        };
        assert!(
            render_log_lines(&entry, width, true)
                .iter()
                .all(|row| row.width() <= width),
            "{width}"
        );
    }
}

#[test]
fn tracks_multiple_transfer_rows_with_peer_labels() {
    let mut dashboard = recv_dashboard();
    let first = TransferId::random();
    let second = TransferId::random();

    dashboard.apply_event(PeerlineEvent::TransferStarted {
        id: first,
        peer: "127.0.0.1:50001".into(),
        files: 2,
        bytes: 200,
        resume_offset: 0,
    });
    dashboard.apply_event(PeerlineEvent::Progress {
        id: first,
        bytes_done: 100,
        bytes_total: 200,
    });
    dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Complete));
    dashboard.apply_event(PeerlineEvent::TransferStarted {
        id: second,
        peer: "12D3KooWExamplePeer".into(),
        files: 1,
        bytes: 50,
        resume_offset: 0,
    });
    dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Connecting(
        ConnectionRoute::Libp2pDcutr,
    )));

    assert_eq!(dashboard.transfers.len(), 2);
    assert_eq!(dashboard.transfers[0].peer, "127.0.0.1:50001");
    assert_eq!(dashboard.transfers[1].peer, "12D3KooWExamplePeer");
    assert!(matches!(
        dashboard.transfers[0].stage,
        TransferStage::Complete
    ));
    assert!(matches!(
        dashboard.transfers[1].stage,
        TransferStage::Connecting(ConnectionRoute::Libp2pDcutr)
    ));
    assert!(dashboard.logs.len() >= 4);
}

#[test]
fn receive_dashboard_stays_open_after_completed_transfer() {
    let mut dashboard = recv_dashboard();

    let should_exit = dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Complete));

    assert!(!should_exit);
}

#[test]
fn receive_dashboard_stays_open_after_failed_transfer() {
    let mut dashboard = recv_dashboard();

    let should_exit = dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Failed(
        "connection reset".into(),
    )));

    assert!(!should_exit);
}

#[test]
fn send_dashboard_exits_on_success_but_waits_for_retry_on_failure() {
    let mut dashboard = send_dashboard();

    assert!(
        !dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Failed(
            "dial failed".into()
        ),))
    );
    assert!(dashboard.retry_available());
    assert!(dashboard.apply_event(PeerlineEvent::StageChanged(TransferStage::Complete,)));
}

#[test]
fn shutdown_event_closes_the_dashboard() {
    let mut dashboard = recv_dashboard();

    assert!(dashboard.apply_event(PeerlineEvent::Shutdown));
}

#[test]
fn activity_log_lines_wrap_to_the_available_width() {
    let entry = LogEntry {
        elapsed: Duration::from_millis(1250),
        kind: LogKind::Info,
        source: Some("peerline_cli::very_long_target_name".into()),
        text: "abcdefghijklmnopqrstuvwxyz0123456789\nsecond-line-with-more-text".into(),
        repeat_count: 1,
    };

    let lines = render_log_lines(&entry, 32, true);

    assert!(lines.len() > 2);
    assert!(lines.iter().all(|line| line.width() <= 32));
}

#[test]
fn activity_log_prefix_degrades_for_tiny_widths() {
    let entry = LogEntry {
        elapsed: Duration::from_millis(1250),
        kind: LogKind::Warn,
        source: Some("peerline_cli::very_long_target_name".into()),
        text: "abcdefghijklmnopqrstuvwxyz".into(),
        repeat_count: 1,
    };

    let lines = render_log_lines(&entry, 8, true);

    assert!(lines.len() > 1);
    assert!(lines.iter().all(|line| line.width() <= 8));
}

#[test]
fn activity_log_source_labels_omit_peerline_prefix() {
    assert_eq!(log_source_label("peerline_cli::main"), "cli::main");
    assert_eq!(
        log_source_label("peerline_net::libp2p_transfer::receiver"),
        "net::libp2p_transfer::receiver"
    );
    assert_eq!(
        log_source_label("external_crate::module"),
        "external_crate::module"
    );
}

#[test]
fn activity_log_prefix_never_invents_ellipses() {
    let entry = LogEntry {
        elapsed: Duration::from_millis(1250),
        kind: LogKind::Status,
        source: Some("peerline_net::libp2p_transfer::receiver".into()),
        text: "DHT provider record published".into(),
        repeat_count: 1,
    };

    let narrow = render_log_lines(&entry, 48, true)
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>()
        .join("\n");
    let wide = render_log_lines(&entry, 96, true)
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>()
        .join("\n");

    assert!(!narrow.contains("..."));
    assert!(!wide.contains("..."));
    assert!(wide.contains("[net::libp2p_transfer::receiver]"));
}

#[test]
fn activity_log_coalesces_repeated_infrastructure_messages() {
    let mut dashboard = recv_dashboard();
    let source = Some("peerline_net::libp2p_transfer::receiver".into());

    dashboard.push_log(
        LogKind::Info,
        "DHT descriptor published key=/peerline/descriptor/v1/example",
        source.clone(),
    );
    dashboard.push_log(
        LogKind::Info,
        "DHT provider record published key=/peerline/provider/v1/example",
        source.clone(),
    );
    dashboard.push_log(
        LogKind::Info,
        "DHT descriptor published key=/peerline/descriptor/v1/example",
        source,
    );

    assert_eq!(dashboard.logs.len(), 2);
    assert_eq!(dashboard.logs[1].repeat_count, 2);
    let text = dashboard
        .visible_activity_lines(Rect::new(0, 0, 96, 6))
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("(x2)"));
}

#[test]
fn activity_log_follows_the_bottom_by_default() {
    let mut dashboard = recv_dashboard();
    for index in 0..8 {
        dashboard.push_log(LogKind::Info, format!("log-{index}"), None);
    }

    let lines = dashboard
        .visible_activity_lines(Rect::new(0, 0, 80, 6))
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>();

    assert_eq!(lines.len(), 4);
    assert!(lines[0].contains("log-4"));
    assert!(lines[3].contains("log-7"));
}

#[test]
fn activity_log_scroll_keys_lock_and_release_history_view() {
    let mut dashboard = recv_dashboard();
    let area = Rect::new(0, 0, 80, 6);
    for index in 0..8 {
        dashboard.push_log(LogKind::Info, format!("log-{index}"), None);
    }

    assert!(dashboard.handle_activity_scroll_key(key(crossterm::event::KeyCode::Up), area));
    assert_eq!(dashboard.log_scroll_top, Some(3));

    let lines = dashboard
        .visible_activity_lines(area)
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>();
    assert!(lines[0].contains("log-3"));
    assert!(lines[3].contains("log-6"));

    assert!(dashboard.handle_activity_scroll_key(key(crossterm::event::KeyCode::End), area));
    assert_eq!(dashboard.log_scroll_top, None);
    let lines = dashboard
        .visible_activity_lines(area)
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>();
    assert!(lines[0].contains("log-4"));
    assert!(lines[3].contains("log-7"));
}

#[test]
fn activity_log_history_view_is_not_yanked_by_new_logs() {
    let mut dashboard = recv_dashboard();
    let area = Rect::new(0, 0, 80, 6);
    for index in 0..8 {
        dashboard.push_log(LogKind::Info, format!("log-{index}"), None);
    }

    assert!(dashboard.handle_activity_scroll_key(key(crossterm::event::KeyCode::Home), area));
    assert_eq!(dashboard.log_scroll_top, Some(0));

    dashboard.push_log(LogKind::Info, "log-8", None);
    let lines = dashboard
        .visible_activity_lines(area)
        .into_iter()
        .map(line_text)
        .collect::<Vec<_>>();

    assert!(lines[0].contains("log-0"));
    assert!(lines[3].contains("log-3"));
}

#[test]
fn q_and_escape_are_quit_keys() {
    assert!(super::is_quit_key(crossterm::event::KeyEvent::new(
        crossterm::event::KeyCode::Char('q'),
        crossterm::event::KeyModifiers::NONE,
    )));
    assert!(super::is_quit_key(crossterm::event::KeyEvent::new(
        crossterm::event::KeyCode::Esc,
        crossterm::event::KeyModifiers::NONE,
    )));
    assert!(super::is_quit_key(crossterm::event::KeyEvent::new(
        crossterm::event::KeyCode::Char('c'),
        crossterm::event::KeyModifiers::CONTROL,
    )));
    assert!(!super::is_quit_key(crossterm::event::KeyEvent::new(
        crossterm::event::KeyCode::Char('x'),
        crossterm::event::KeyModifiers::NONE,
    )));
}

#[test]
fn compact_activity_keeps_the_message_and_can_expand_to_show_every_field() {
    let mut dashboard = recv_dashboard();
    let text = format!("Registration failed namespace={}", "a".repeat(64));
    dashboard.push_log(LogKind::Warn, text.clone(), Some("peerline_net".into()));
    let short = screen(&dashboard, 40, 12);
    assert!(short.contains("warn   Registration failed"), "{short}");
    let full = Rect::new(0, 0, 100, 30);
    dashboard.handle_key(key(KeyCode::Char('v')), full);
    assert!(screen(&dashboard, 100, 30).contains(&"a".repeat(64)));
}

#[test]
fn reaching_all_bytes_still_requires_confirmation() {
    let mut dashboard = send_dashboard();
    dashboard.stage = TransferStage::Transferring;
    dashboard.progress = Some((200, 200));
    let full = screen(&dashboard, 80, 24);
    assert!(full.contains("Awaiting confirmation"));
    assert!(full.contains("100%"));
    assert!(!full.contains("Complete"));
}

#[test]
fn very_small_frames_and_maximum_length_identity_do_not_overflow() {
    let mut dashboard = recv_dashboard();
    let code = "a".repeat(96);
    if let super::DashboardKind::Recv {
        name,
        code: current,
        ..
    } = &mut dashboard.kind
    {
        *current = code.clone();
        *name = "b".repeat(64);
    }
    for (width, height) in [(1, 1), (10, 4), (24, 8), (36, 12), (80, 24), (150, 50)] {
        dashboard.help = false;
        let shown = screen(&dashboard, width, height);
        if height >= 24 {
            assert!(shown.replace(['│', ' ', '\n'], "").contains(&code));
        }
        dashboard.help = true;
        screen(&dashboard, width, height);
    }
}

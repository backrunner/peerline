//! Shared terminal components for transfers and dependency setup.
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Style, Stylize},
    text::{Line, Span},
    widgets::{Block, Clear, Padding, Paragraph},
};

pub fn panel(title: &str, note: &str, width: u16) -> Block<'static> {
    let mut block = Block::bordered()
        .border_type(ratatui::widgets::BorderType::Rounded)
        .border_style(Color::DarkGray)
        .padding(Padding::horizontal(1))
        .title(format!(" {title} ").cyan().bold());
    if !note.is_empty() && cells(title) + cells(note) + 8 <= usize::from(width) {
        block = block.title(Line::from(format!(" {note} ").fg(Color::Reset)).right_aligned());
    }
    block
}

pub fn header(section: &str, status: &str, color: Color, extra: &str, width: u16) -> Line<'static> {
    let width = usize::from(width);
    let mut left = Line::from(format!(" {section} ").bold());
    if left.width() + cells(status) + 15 <= width {
        left.spans.insert(0, " PEERLINE ".black().on_cyan().bold());
    }
    let mut right = Line::from(format!("● {status} ").fg(color).bold());
    if !extra.is_empty() && left.width() + right.width() + cells(extra) + 4 <= width {
        right.push_span(format!(" {extra} ").dim());
    }
    if left.width() + right.width() > width {
        return right;
    }
    left.push_span(" ".repeat(width - left.width() - right.width()));
    left.spans.extend(right.spans);
    left
}

/// Keep whole key/action pairs, in priority order, as the terminal narrows.
pub fn shortcuts(width: u16, actions: &[(&str, &str)]) -> Line<'static> {
    let mut line = Line::default();
    for &(key, label) in actions {
        let gap = if line.spans.is_empty() {
            " "
        } else if width < 80 {
            "  "
        } else {
            "   "
        };
        if line.width() + gap.len() + cells(key) + 1 + cells(label) <= usize::from(width) {
            line.push_span(gap);
            line.push_span(key.to_owned().cyan().bold());
            line.push_span(format!(" {label}"));
        }
    }
    line
}

pub fn help(frame: &mut Frame<'_>, entries: &[(&str, &str)]) {
    let area = frame.area();
    let width = area.width.min(58);
    let height = area.height.min(entries.len() as u16 + 4);
    let popup = Rect::new(
        area.x + (area.width - width) / 2,
        area.y + (area.height - height) / 2,
        width,
        height,
    );
    let indent = if width < 50 { 12 } else { 14 };
    let lines = entries
        .iter()
        .map(|(key, action)| {
            Line::from(vec![
                format!("{key:<indent$}").cyan().bold(),
                fit(action, usize::from(width).saturating_sub(indent + 4)).into(),
            ])
        })
        .collect::<Vec<_>>();
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(lines).block(
            panel("Shortcuts", "Esc close", width)
                .border_style(Color::Cyan)
                .padding(Padding::new(
                    1,
                    1,
                    u16::from(height >= entries.len() as u16 + 3),
                    0,
                )),
        ),
        popup,
    );
}

pub fn cells(text: &str) -> usize {
    Span::raw(text).width()
}

/// Fit text to terminal cells without separating combining marks or emoji.
pub fn fit(text: &str, width: usize) -> String {
    if cells(text) <= width {
        return text.to_owned();
    }
    if width == 0 {
        return String::new();
    }
    let mut result = String::new();
    let mut remaining = width - 1;
    for cluster in Span::raw(text).styled_graphemes(Style::new()) {
        let Some(rest) = remaining.checked_sub(cells(cluster.symbol)) else {
            break;
        };
        result.push_str(cluster.symbol);
        remaining = rest;
    }
    result.push('…');
    result
}

/// Wrap at spaces if possible, falling back to grapheme boundaries for long
/// addresses, paths and codes. Scrolling uses these same physical rows.
pub fn wrap(text: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    let mut rows = Vec::new();
    for logical in text.split('\n') {
        let mut row = String::new();
        let mut used = 0;
        for word in logical.split_inclusive(' ') {
            let size = cells(word.trim_end());
            if used > 0 && used + size > width {
                rows.push(row.trim_end().to_owned());
                row.clear();
                used = 0;
            }
            if size <= width {
                row.push_str(word);
                used += cells(word);
                continue;
            }
            for cluster in Span::raw(word).styled_graphemes(Style::new()) {
                let n = cells(cluster.symbol);
                if used + n > width && used > 0 && !cluster.is_whitespace() {
                    rows.push(std::mem::take(&mut row));
                    used = 0;
                }
                row.push_str(if n > width { "�" } else { cluster.symbol });
                used += n.min(width);
            }
        }
        rows.push(row.trim_end().to_owned());
    }
    rows
}

//! Rendering for `fleet top`.

use fleet_core::{EventKind, SandboxState};
use ratatui::Frame;
use ratatui::layout::{Alignment, Constraint, Direction, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Cell, Clear, Gauge, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap,
};

use super::app::{App, SandboxRow, SnapshotRow, Tab};
use super::theme::{self, ACCENT, BAD, CHIP_BG, DIM, FAINT, OK, SELECTED_BG, TEXT, WARN};

/// Below this width the sandbox table drops its inline bars and shows plain numbers.
const BARS_MIN_TABLE_COLS: u16 = 80;
const WIDE_LAYOUT_MIN_COLS: u16 = 110;
const ID_COLUMN: usize = 20;
const BAR_WIDTH: usize = 5;

#[must_use]
pub fn format_duration_ms(ms: u64) -> String {
    let secs = ms / 1000;
    let (d, h, m, s) = (
        secs / 86_400,
        secs % 86_400 / 3_600,
        secs % 3_600 / 60,
        secs % 60,
    );
    if d > 0 {
        format!("{d}d{h:02}h")
    } else if h > 0 {
        format!("{h}h{m:02}m")
    } else if m > 0 {
        format!("{m}m{s:02}s")
    } else {
        format!("{s}s")
    }
}

#[must_use]
pub fn format_kib(kib: u64) -> String {
    let mib = kib as f64 / 1024.0;
    if mib >= 1024.0 {
        format!("{:.1}G", mib / 1024.0)
    } else {
        format!("{mib:.0}M")
    }
}

#[must_use]
pub fn format_bytes(bytes: u64) -> String {
    format_kib(bytes / 1024)
}

fn clip(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let kept: String = text.chars().take(max.saturating_sub(1)).collect();
    format!("{kept}…")
}

/// CPU as a fraction of the VM's vCPU allotment (one vCPU when limits are unknown).
fn cpu_ratio(row: &SandboxRow) -> Option<f64> {
    let pct = row.usage.as_ref()?.cpu_percent?;
    let vcpus = row.limits.as_ref().map_or(1, |l| u32::from(l.vcpus.max(1)));
    Some(f64::from(pct) / (f64::from(vcpus) * 100.0))
}

fn mem_ratio(row: &SandboxRow) -> Option<f64> {
    let usage = row.usage.as_ref()?;
    let limit = row.limits.as_ref()?;
    if limit.memory_mib == 0 {
        return None;
    }
    Some(usage.rss_kib as f64 / 1024.0 / f64::from(limit.memory_mib))
}

fn cpu_cell(row: &SandboxRow, bar_width: usize) -> Cell<'static> {
    let Some(pct) = row.usage.as_ref().and_then(|u| u.cpu_percent) else {
        return Cell::from(Span::styled("-", theme::dim()));
    };
    let mut spans = Vec::new();
    if bar_width > 0 {
        spans.extend(theme::bar_spans(cpu_ratio(row).unwrap_or(0.0), bar_width));
        spans.push(Span::raw(" "));
    }
    spans.push(Span::styled(format!("{pct:>3.0}%"), theme::text()));
    Cell::from(Line::from(spans))
}

fn mem_cell(row: &SandboxRow, bar_width: usize) -> Cell<'static> {
    let Some(usage) = &row.usage else {
        return Cell::from(Span::styled("-", theme::dim()));
    };
    let mut spans = Vec::new();
    if bar_width > 0 {
        spans.extend(theme::bar_spans(mem_ratio(row).unwrap_or(0.0), bar_width));
        spans.push(Span::raw(" "));
    }
    spans.push(Span::styled(format_kib(usage.rss_kib), theme::text()));
    Cell::from(Line::from(spans))
}

fn state_cell(state: SandboxState) -> Cell<'static> {
    let (dot, color) = theme::state_glyph(state);
    let label_style = match state {
        SandboxState::Running => Style::default().fg(OK),
        SandboxState::Failed => Style::default().fg(BAD),
        SandboxState::Stopped | SandboxState::Destroyed => theme::dim(),
        _ => Style::default().fg(WARN),
    };
    Cell::from(Line::from(vec![
        Span::styled(format!("{dot} "), Style::default().fg(color)),
        Span::styled(state.to_string(), label_style),
    ]))
}

pub fn render(app: &App, frame: &mut Frame) {
    let area = frame.area();
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(5),
            Constraint::Length(1),
        ])
        .split(area);
    render_header(app, frame, chunks[0]);
    render_body(app, frame, chunks[1]);
    render_footer(app, frame, chunks[2]);
    if app.show_help {
        render_help(frame, area);
    }
}

/// A small filled badge such as `● 2 running`.
fn badge(
    dot: &'static str,
    count: usize,
    label: &str,
    color: ratatui::style::Color,
) -> Vec<Span<'static>> {
    vec![
        Span::styled(format!("{dot} "), Style::default().fg(color)),
        Span::styled(
            format!("{count} "),
            Style::default().fg(color).add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!("{label}   "), theme::dim()),
    ]
}

fn render_header(app: &App, frame: &mut Frame, area: Rect) {
    let count = |state: SandboxState| app.sandboxes.iter().filter(|s| s.state == state).count();
    let (running, stopped, failed) = (
        count(SandboxState::Running),
        count(SandboxState::Stopped),
        count(SandboxState::Failed),
    );

    let (mut cpu_pct, mut rss_kib) = (0.0f64, 0u64);
    let (mut cpu_capacity, mut mem_capacity_mib) = (0.0f64, 0.0f64);
    for s in app.sandboxes.iter().filter(|s| s.usage.is_some()) {
        if let Some(u) = &s.usage {
            cpu_pct += f64::from(u.cpu_percent.unwrap_or(0.0));
            rss_kib += u.rss_kib;
        }
        let limits = s.limits.as_ref();
        cpu_capacity += limits.map_or(1.0, |l| f64::from(l.vcpus.max(1))) * 100.0;
        mem_capacity_mib += limits.map_or(0.0, |l| f64::from(l.memory_mib));
    }
    let cpu_ratio = if cpu_capacity > 0.0 {
        cpu_pct / cpu_capacity
    } else {
        0.0
    };
    let mem_ratio = if mem_capacity_mib > 0.0 {
        rss_kib as f64 / 1024.0 / mem_capacity_mib
    } else {
        0.0
    };

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .split(area);

    // Row 1: title on the left, refresh state on the right.
    let mut right = vec![Span::styled(
        format!(
            "{}  ·  every {}s",
            app.driver,
            app.interval.as_secs().max(1)
        ),
        theme::dim(),
    )];
    if app.paused {
        right.push(Span::styled(
            "   PAUSED ",
            Style::default()
                .fg(CHIP_BG)
                .bg(WARN)
                .add_modifier(Modifier::BOLD),
        ));
    }
    let right_width: u16 = right.iter().map(|s| s.width() as u16).sum();
    let title_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Min(8),
            Constraint::Length(right_width.min(rows[0].width)),
        ])
        .split(rows[0]);
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(" ◆ ", Style::default().fg(ACCENT)),
            Span::styled("fleet top", theme::accent()),
        ])),
        title_cols[0],
    );
    frame.render_widget(
        Paragraph::new(Line::from(right)).alignment(Alignment::Right),
        title_cols[1],
    );

    // Row 2: state badges, then fleet-wide load bars.
    let mut line = vec![Span::raw(" ")];
    line.extend(badge("●", running, "running", OK));
    line.extend(badge("○", stopped, "stopped", DIM));
    if failed > 0 {
        line.extend(badge("✖", failed, "failed", BAD));
    }
    line.extend(badge(
        "◆",
        app.snapshots.len(),
        if app.snapshots.len() == 1 {
            "snapshot"
        } else {
            "snapshots"
        },
        ACCENT,
    ));
    line.push(Span::styled("cpu ", theme::dim()));
    line.extend(theme::bar_spans(cpu_ratio, 10));
    line.push(Span::styled(
        format!(" {:>3.0}%   ", cpu_pct),
        theme::text(),
    ));
    line.push(Span::styled("mem ", theme::dim()));
    line.extend(theme::bar_spans(mem_ratio, 10));
    line.push(Span::styled(
        format!(" {}", format_kib(rss_kib)),
        theme::text(),
    ));
    frame.render_widget(Paragraph::new(Line::from(line)), rows[1]);

    // Row 3: view tabs.
    let titles: Vec<Line> = Tab::ALL
        .iter()
        .map(|t| Line::from(format!(" {} ", t.title())))
        .collect();
    frame.render_widget(
        Tabs::new(titles)
            .select(app.tab.position())
            .style(theme::dim())
            .highlight_style(
                Style::default()
                    .fg(ACCENT)
                    .add_modifier(Modifier::BOLD | Modifier::UNDERLINED),
            )
            .divider(Span::styled("·", Style::default().fg(FAINT))),
        rows[2],
    );
}

/// A key hint rendered as a chip followed by its label.
fn key_hint(key: &str, label: &str) -> Vec<Span<'static>> {
    vec![
        Span::styled(format!(" {key} "), Style::default().fg(TEXT).bg(CHIP_BG)),
        Span::styled(format!(" {label}   "), theme::dim()),
    ]
}

fn render_footer(app: &App, frame: &mut Frame, area: Rect) {
    let line = match &app.error {
        Some(err) => Line::from(Span::styled(format!(" {err}"), Style::default().fg(BAD))),
        None => {
            let mut spans = vec![Span::raw(" ")];
            for (key, label) in [
                ("q", "quit"),
                ("tab", "view"),
                ("↑↓", "move"),
                ("g/G", "ends"),
                ("p", "pause"),
                ("?", "help"),
            ] {
                spans.extend(key_hint(key, label));
            }
            Line::from(spans)
        }
    };
    frame.render_widget(Paragraph::new(line), area);
}

fn render_body(app: &App, frame: &mut Frame, area: Rect) {
    if app.tab == Tab::Events {
        render_event_table(app, frame, area);
        return;
    }
    let (direction, constraints) = if area.width >= WIDE_LAYOUT_MIN_COLS {
        (
            Direction::Horizontal,
            [Constraint::Percentage(64), Constraint::Percentage(36)],
        )
    } else {
        (
            Direction::Vertical,
            [Constraint::Percentage(55), Constraint::Percentage(45)],
        )
    };
    let parts = Layout::default()
        .direction(direction)
        .constraints(constraints)
        .split(area);
    match app.tab {
        Tab::Sandboxes => {
            render_sandbox_table(app, frame, parts[0]);
            render_sandbox_detail(app, frame, parts[1]);
        }
        Tab::Snapshots => {
            render_snapshot_table(app, frame, parts[0]);
            render_snapshot_detail(app, frame, parts[1]);
        }
        Tab::Events => {}
    }
}

fn header_row<'a>(cells: &[&'a str]) -> Row<'a> {
    Row::new(cells.iter().map(|c| Cell::from(*c)))
        .style(Style::default().fg(DIM).add_modifier(Modifier::BOLD))
}

fn table_state(selected: usize, rows: usize) -> TableState {
    let mut state = TableState::default();
    if rows > 0 {
        state.select(Some(selected));
    }
    state
}

fn selection_style() -> Style {
    Style::default()
        .bg(SELECTED_BG)
        .add_modifier(Modifier::BOLD)
}

fn empty_hint(app: &App, noun: &str) -> Paragraph<'static> {
    let text = if app.loaded {
        format!("no {noun}")
    } else {
        "loading…".to_string()
    };
    Paragraph::new(Span::styled(text, theme::dim())).alignment(Alignment::Center)
}

fn render_sandbox_table(app: &App, frame: &mut Frame, area: Rect) {
    let block = theme::panel("sandboxes");
    if app.sandboxes.is_empty() {
        frame.render_widget(empty_hint(app, "sandboxes").block(block), area);
        return;
    }
    let bar_width = if area.width >= BARS_MIN_TABLE_COLS {
        BAR_WIDTH
    } else {
        0
    };
    let bar_extra = if bar_width > 0 { bar_width + 1 } else { 0 };
    let rows = app.sandboxes.iter().map(|s| {
        Row::new(vec![
            state_cell(s.state),
            Cell::from(Span::styled(clip(&s.id, ID_COLUMN), theme::text())),
            cpu_cell(s, bar_width),
            mem_cell(s, bar_width),
            Cell::from(Span::styled(
                format_duration_ms(app.now_ms.saturating_sub(s.created_at_ms)),
                theme::dim(),
            )),
            Cell::from(Span::styled(
                format_duration_ms(s.ttl_left_ms(app.now_ms)),
                theme::dim(),
            )),
            Cell::from(Span::styled(
                s.idle_left_ms(app.now_ms)
                    .map_or_else(|| "off".into(), format_duration_ms),
                theme::dim(),
            )),
        ])
    });
    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(ID_COLUMN as u16),
            Constraint::Length((4 + bar_extra) as u16),
            Constraint::Length((5 + bar_extra) as u16),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(5),
        ],
    )
    .header(header_row(&[
        "STATE", "SANDBOX", "CPU", "MEM", "AGE", "TTL", "IDLE",
    ]))
    .row_highlight_style(selection_style())
    .highlight_symbol(Span::styled("▌", Style::default().fg(ACCENT)))
    .column_spacing(1)
    .block(block);
    let mut state = table_state(app.selected_index(), app.sandboxes.len());
    frame.render_stateful_widget(table, area, &mut state);
}

fn kv<'a>(key: &'a str, value: String) -> Line<'a> {
    Line::from(vec![
        Span::styled(format!("{key:<10}"), theme::dim()),
        Span::styled(value, theme::text()),
    ])
}

fn render_sandbox_detail(app: &App, frame: &mut Frame, area: Rect) {
    let block = theme::panel("detail");
    let Some(s) = app.selected_sandbox() else {
        frame.render_widget(block, area);
        return;
    };
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let parts = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Min(6),
            Constraint::Length(2),
            Constraint::Length(4),
        ])
        .split(inner);

    let mut lines = vec![
        kv("id", s.id.clone()),
        kv("state", s.state.to_string()),
        kv("owner", s.owner.clone()),
        kv("driver", s.driver.clone()),
        kv(
            "shim pid",
            s.shim_pid.map_or_else(|| "-".into(), |p| p.to_string()),
        ),
    ];
    if let Some(l) = &s.limits {
        lines.push(kv(
            "limits",
            format!(
                "{} vcpu · {} MiB ram · {} MiB disk",
                l.vcpus, l.memory_mib, l.disk_mib
            ),
        ));
    }
    lines.push(kv(
        "ttl left",
        format_duration_ms(s.ttl_left_ms(app.now_ms)),
    ));
    lines.push(kv(
        "idle left",
        s.idle_left_ms(app.now_ms)
            .map_or_else(|| "idle reaping off".into(), format_duration_ms),
    ));
    if let Some(u) = &s.usage {
        lines.push(kv("procs", u.processes.to_string()));
    }
    if let Some(parent) = &s.parent_snapshot {
        lines.push(kv("from snap", parent.clone()));
    }
    if let Some(ws) = &s.workspace_path {
        lines.push(kv("workspace", ws.clone()));
    }
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), parts[0]);

    let (ratio, label) = match (&s.usage, &s.limits) {
        (Some(u), Some(l)) if l.memory_mib > 0 => (
            (u.rss_kib as f64 / 1024.0 / f64::from(l.memory_mib)).clamp(0.0, 1.0),
            format!("{} of {} MiB", format_kib(u.rss_kib), l.memory_mib),
        ),
        (Some(u), _) => (0.0, format_kib(u.rss_kib)),
        _ => (0.0, "not running".into()),
    };
    frame.render_widget(
        Gauge::default()
            .block(
                Block::default()
                    .borders(Borders::TOP)
                    .border_style(Style::default().fg(FAINT))
                    .title(Span::styled("host memory", theme::dim())),
            )
            .gauge_style(Style::default().fg(theme::level_color(ratio)).bg(FAINT))
            .ratio(ratio)
            .label(label),
        parts[1],
    );

    let history: Vec<u64> = s
        .usage
        .as_ref()
        .map(|u| u.cpu_history.iter().copied().collect())
        .unwrap_or_default();
    let vcpus = s.limits.as_ref().map_or(1, |l| u64::from(l.vcpus.max(1)));
    frame.render_widget(
        Sparkline::default()
            .block(
                Block::default()
                    .borders(Borders::TOP)
                    .border_style(Style::default().fg(FAINT))
                    .title(Span::styled("cpu (% of one core)", theme::dim())),
            )
            .max(vcpus * 100)
            .style(Style::default().fg(ACCENT))
            .data(&history),
        parts[2],
    );
}

fn event_style(kind: EventKind) -> Style {
    if kind == EventKind::SandboxFailed {
        Style::default().fg(BAD)
    } else if kind.is_alert() {
        Style::default().fg(WARN)
    } else {
        theme::text()
    }
}

fn render_event_table(app: &App, frame: &mut Frame, area: Rect) {
    let block = theme::panel("activity · newest first");
    if app.events.is_empty() {
        frame.render_widget(empty_hint(app, "activity yet").block(block), area);
        return;
    }
    let rows = app.events.iter().map(|e| {
        Row::new(vec![
            Cell::from(Span::styled(
                format!(
                    "{} ago",
                    format_duration_ms(app.now_ms.saturating_sub(e.at_ms))
                ),
                theme::dim(),
            )),
            Cell::from(Span::styled(e.kind.to_string(), event_style(e.kind))),
            Cell::from(Span::styled(clip(&e.subject, ID_COLUMN), theme::text())),
            Cell::from(Span::styled(e.message.clone(), theme::dim())),
        ])
    });
    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(17),
            Constraint::Length(ID_COLUMN as u16),
            Constraint::Min(10),
        ],
    )
    .header(header_row(&["WHEN", "EVENT", "SUBJECT", "DETAIL"]))
    .row_highlight_style(selection_style())
    .highlight_symbol(Span::styled("▌", Style::default().fg(ACCENT)))
    .block(block);
    let mut state = table_state(app.selected_index(), app.events.len());
    frame.render_stateful_widget(table, area, &mut state);
}

fn render_snapshot_table(app: &App, frame: &mut Frame, area: Rect) {
    let block = theme::panel("snapshots");
    if app.snapshots.is_empty() {
        frame.render_widget(empty_hint(app, "snapshots").block(block), area);
        return;
    }
    let rows = app.snapshots.iter().map(|s| {
        Row::new(vec![
            Cell::from(Span::styled(clip(&s.id, ID_COLUMN), theme::text())),
            Cell::from(Span::styled(
                clip(s.parent.as_deref().unwrap_or("-"), ID_COLUMN),
                theme::dim(),
            )),
            Cell::from(Span::styled(
                if s.has_memory {
                    format_bytes(s.memory_bytes)
                } else {
                    "disk".into()
                },
                theme::dim(),
            )),
            Cell::from(Span::styled(
                format_duration_ms(app.now_ms.saturating_sub(s.created_at_ms)),
                theme::dim(),
            )),
        ])
    });
    let table = Table::new(
        rows,
        [
            Constraint::Length(ID_COLUMN as u16),
            Constraint::Length(ID_COLUMN as u16),
            Constraint::Length(8),
            Constraint::Length(7),
        ],
    )
    .header(header_row(&["SNAPSHOT", "PARENT", "MEMORY", "AGE"]))
    .row_highlight_style(selection_style())
    .highlight_symbol(Span::styled("▌", Style::default().fg(ACCENT)))
    .block(block);
    let mut state = table_state(app.selected_index(), app.snapshots.len());
    frame.render_stateful_widget(table, area, &mut state);
}

fn render_snapshot_detail(app: &App, frame: &mut Frame, area: Rect) {
    let block = theme::panel("detail");
    let Some(s) = app.selected_snapshot() else {
        frame.render_widget(block, area);
        return;
    };
    let lines = snapshot_lines(s, app.now_ms);
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(block),
        area,
    );
}

fn snapshot_lines(s: &SnapshotRow, now_ms: u64) -> Vec<Line<'static>> {
    vec![
        kv("id", s.id.clone()),
        kv("owner", s.owner.clone()),
        kv("parent", s.parent.clone().unwrap_or_else(|| "-".into())),
        kv("backend", s.backend.clone()),
        kv(
            "tier",
            if s.has_memory {
                format!("disk + memory ({})", format_bytes(s.memory_bytes))
            } else {
                "disk".into()
            },
        ),
        kv(
            "age",
            format_duration_ms(now_ms.saturating_sub(s.created_at_ms)),
        ),
    ]
}

fn render_help(frame: &mut Frame, area: Rect) {
    let width = 48.min(area.width);
    let height = 13.min(area.height);
    let popup = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    let row = |keys: &str, what: &str| {
        Line::from(vec![
            Span::styled(format!(" {keys:<16}"), Style::default().fg(ACCENT)),
            Span::styled(what.to_string(), theme::text()),
        ])
    };
    let text = vec![
        Line::from(""),
        row("q  Esc  Ctrl-C", "quit"),
        row("Tab  1 2 3", "switch view"),
        row("↑ ↓  j k", "move selection"),
        row("PgUp  PgDn", "move by 10"),
        row("g G  Home End", "first / last"),
        row("p  Space", "pause refresh"),
        row("?", "toggle this help"),
        Line::from(""),
        Line::from(Span::styled(
            " read-only: nothing here changes sandboxes",
            theme::dim(),
        )),
    ];
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(text).block(theme::panel("help").border_style(Style::default().fg(ACCENT))),
        popup,
    );
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use fleet_core::ResourceLimits;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::top::app::{EventRow, Frame as AppFrame};
    use crate::top::metrics::VmUsage;

    fn row(id: &str, state: SandboxState, with_usage: bool) -> SandboxRow {
        SandboxRow {
            id: id.into(),
            owner: "alice".into(),
            state,
            driver: "shim:libkrun".into(),
            shim_pid: Some(77),
            created_at_ms: 0,
            last_active_at_ms: 0,
            ttl_ms: 3_600_000,
            idle_timeout_ms: None,
            limits: Some(ResourceLimits::default()),
            parent_snapshot: None,
            workspace_path: None,
            usage: with_usage.then(|| VmUsage {
                rss_kib: 256 * 1024,
                cpu_percent: Some(12.0),
                processes: 2,
                cpu_history: [5, 10, 12].into_iter().collect(),
            }),
        }
    }

    fn draw(app: &App, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|f| render(app, f)).unwrap();
        let buffer = terminal.backend().buffer().clone();
        (0..height)
            .map(|y| {
                (0..width)
                    .map(|x| buffer[(x, y)].symbol().to_string())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn app() -> App {
        let mut app = App::new("shim:libkrun", Duration::from_secs(2));
        app.apply(AppFrame {
            now_ms: 90_000,
            sandboxes: vec![
                row("sbx-running", SandboxState::Running, true),
                row("sbx-stopped", SandboxState::Stopped, false),
            ],
            snapshots: vec![SnapshotRow {
                id: "snap-1".into(),
                owner: "alice".into(),
                parent: None,
                has_memory: false,
                memory_bytes: 0,
                backend: "shim:libkrun".into(),
                created_at_ms: 0,
            }],
            events: vec![
                EventRow {
                    id: 2,
                    at_ms: 60_000,
                    kind: EventKind::SandboxReaped,
                    subject: "sbx-stopped".into(),
                    owner: "alice".into(),
                    message: "idle for 600s".into(),
                },
                EventRow {
                    id: 1,
                    at_ms: 0,
                    kind: EventKind::SandboxCreated,
                    subject: "sbx-running".into(),
                    owner: "alice".into(),
                    message: "image alpine:3.20".into(),
                },
            ],
            warning: None,
        });
        app
    }

    #[test]
    fn renders_sandbox_rows_and_totals_in_wide_and_narrow_layouts() {
        for (w, h) in [(140, 30), (80, 24)] {
            let screen = draw(&app(), w, h);
            assert!(screen.contains("sbx-running"), "{w}x{h}:\n{screen}");
            assert!(screen.contains("sbx-stopped"), "{w}x{h}:\n{screen}");
            assert!(screen.contains("1 running"), "{w}x{h}:\n{screen}");
        }
    }

    #[test]
    fn renders_snapshot_tab_and_help_overlay() {
        let mut app = app();
        app.tab = Tab::Snapshots;
        assert!(draw(&app, 120, 30).contains("snap-1"));
        app.show_help = true;
        assert!(draw(&app, 120, 30).contains("read-only"));
    }

    #[test]
    fn renders_activity_tab_newest_first_with_reasons() {
        let mut app = app();
        app.tab = Tab::Events;
        let screen = draw(&app, 120, 30);
        let reaped = screen.find("sandbox_reaped").unwrap();
        let created = screen.find("sandbox_created").unwrap();
        assert!(
            reaped < created,
            "newest event should render first:\n{screen}"
        );
        assert!(screen.contains("idle for 600s"));
        app.tab = Tab::Events;
        app.apply(AppFrame::default());
        assert!(draw(&app, 120, 30).contains("no activity yet"));
    }

    #[test]
    fn empty_and_failed_states_render_without_panicking() {
        let mut empty = App::new("mock", Duration::from_secs(1));
        assert!(draw(&empty, 100, 20).contains("loading"));
        empty.apply(AppFrame::default());
        assert!(draw(&empty, 100, 20).contains("no sandboxes"));
        empty.fail("ps: boom".into());
        assert!(draw(&empty, 100, 20).contains("ps: boom"));
    }

    #[test]
    fn table_shows_inline_bars_when_wide_and_plain_numbers_when_narrow() {
        let wide = draw(&app(), 140, 30);
        assert!(wide.contains('█') || wide.contains('░'), "no bars:\n{wide}");
        assert!(wide.contains("12%"));
        // A narrow terminal stacks the panes but keeps the table readable without bars.
        let narrow = draw(&app(), 70, 30);
        assert!(narrow.contains("12%"), "{narrow}");
        let table_rows: Vec<&str> = narrow
            .lines()
            .filter(|l| l.contains("sbx-running"))
            .collect();
        assert!(table_rows.iter().all(|l| !l.contains('█')), "{narrow}");
    }

    #[test]
    fn state_dots_distinguish_running_stopped_and_failed() {
        let mut app = app();
        app.sandboxes
            .push(row("sbx-failed", SandboxState::Failed, false));
        let screen = draw(&app, 140, 30);
        for dot in ["●", "○", "✖"] {
            assert!(screen.contains(dot), "missing {dot}:\n{screen}");
        }
        assert!(screen.contains("1 failed") || screen.contains("failed"));
    }

    #[test]
    fn survives_tiny_terminals() {
        for (w, h) in [(1, 1), (10, 3), (30, 8), (200, 4)] {
            let _ = draw(&app(), w, h);
        }
    }

    #[test]
    fn formats_durations_and_sizes() {
        assert_eq!(format_duration_ms(12_000), "12s");
        assert_eq!(format_duration_ms(303_000), "5m03s");
        assert_eq!(format_duration_ms(3_720_000), "1h02m");
        assert_eq!(format_duration_ms(90_000_000), "1d01h");
        assert_eq!(format_kib(512 * 1024), "512M");
        assert_eq!(format_kib(3 * 1024 * 1024), "3.0G");
        assert_eq!(clip("abcdef", 4), "abc…");
        assert_eq!(clip("abc", 4), "abc");
    }
}

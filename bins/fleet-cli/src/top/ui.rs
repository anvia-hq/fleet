//! Rendering for `fleet top`.

use fleet_core::{EventKind, SandboxState};
use ratatui::Frame;
use ratatui::layout::{Alignment, Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Clear, Gauge, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap,
};

use super::app::{App, SandboxRow, SnapshotRow, Tab};

const WIDE_LAYOUT_MIN_COLS: u16 = 110;
const ID_COLUMN: usize = 22;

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

fn state_style(state: SandboxState) -> Style {
    let color = match state {
        SandboxState::Running => Color::Green,
        SandboxState::Stopped | SandboxState::Destroyed => Color::DarkGray,
        SandboxState::Failed => Color::Red,
        SandboxState::Creating
        | SandboxState::Starting
        | SandboxState::Stopping
        | SandboxState::Snapshotting => Color::Yellow,
    };
    Style::default().fg(color)
}

fn cpu_text(row: &SandboxRow) -> String {
    match row.usage.as_ref().and_then(|u| u.cpu_percent) {
        Some(pct) => format!("{pct:.0}%"),
        None => "-".into(),
    }
}

fn mem_text(row: &SandboxRow) -> String {
    let Some(usage) = &row.usage else {
        return "-".into();
    };
    match &row.limits {
        Some(l) => format!("{}/{}M", format_kib(usage.rss_kib), l.memory_mib),
        None => format_kib(usage.rss_kib),
    }
}

pub fn render(app: &App, frame: &mut Frame) {
    let area = frame.area();
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),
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

fn render_header(app: &App, frame: &mut Frame, area: Rect) {
    let running = app
        .sandboxes
        .iter()
        .filter(|s| s.state == SandboxState::Running)
        .count();
    let stopped = app
        .sandboxes
        .iter()
        .filter(|s| s.state == SandboxState::Stopped)
        .count();
    let failed = app
        .sandboxes
        .iter()
        .filter(|s| s.state == SandboxState::Failed)
        .count();
    let (cpu, rss) = app
        .sandboxes
        .iter()
        .filter_map(|s| s.usage.as_ref())
        .fold((0.0f32, 0u64), |(cpu, rss), u| {
            (cpu + u.cpu_percent.unwrap_or(0.0), rss + u.rss_kib)
        });

    let mut spans = vec![
        Span::styled(
            format!("{} ", app.driver),
            Style::default().add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("│ {} sandboxes ", app.sandboxes.len())),
        Span::styled(
            format!("{running} running "),
            Style::default().fg(Color::Green),
        ),
        Span::styled(
            format!("{stopped} stopped "),
            Style::default().fg(Color::DarkGray),
        ),
    ];
    if failed > 0 {
        spans.push(Span::styled(
            format!("{failed} failed "),
            Style::default().fg(Color::Red),
        ));
    }
    spans.push(Span::raw(format!(
        "│ cpu {cpu:.0}% │ mem {} │ {} snapshots │ every {}s",
        format_kib(rss),
        app.snapshots.len(),
        app.interval.as_secs().max(1)
    )));
    if app.paused {
        spans.push(Span::styled(
            " │ PAUSED",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ));
    }

    let block = Block::default().borders(Borders::ALL).title(" fleet top ");
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(1), Constraint::Length(1)])
        .split(inner);
    frame.render_widget(Paragraph::new(Line::from(spans)), rows[0]);
    let titles: Vec<&str> = Tab::ALL.iter().map(|t| t.title()).collect();
    frame.render_widget(
        Tabs::new(titles)
            .select(app.tab.position())
            .highlight_style(Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD))
            .divider("│"),
        rows[1],
    );
}

fn render_footer(app: &App, frame: &mut Frame, area: Rect) {
    let line = match &app.error {
        Some(err) => Line::from(Span::styled(err.clone(), Style::default().fg(Color::Red))),
        None => Line::from(Span::styled(
            "q quit  tab/1-3 switch  ↑↓/jk move  g/G top/bottom  p pause  ? help",
            Style::default().fg(Color::DarkGray),
        )),
    };
    frame.render_widget(Paragraph::new(line), area);
}

fn render_body(app: &App, frame: &mut Frame, area: Rect) {
    let direction = if area.width >= WIDE_LAYOUT_MIN_COLS {
        Direction::Horizontal
    } else {
        Direction::Vertical
    };
    if app.tab == Tab::Events {
        render_event_table(app, frame, area);
        return;
    }
    let parts = Layout::default()
        .direction(direction)
        .constraints([Constraint::Percentage(58), Constraint::Percentage(42)])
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
    Row::new(cells.iter().copied().map(str::to_string))
        .style(Style::default().add_modifier(Modifier::BOLD | Modifier::UNDERLINED))
}

fn table_state(selected: usize, rows: usize) -> TableState {
    let mut state = TableState::default();
    if rows > 0 {
        state.select(Some(selected));
    }
    state
}

fn empty_hint(app: &App, noun: &str) -> Option<Paragraph<'static>> {
    if app.loaded {
        Some(Paragraph::new(format!("no {noun}")).alignment(Alignment::Center))
    } else {
        Some(Paragraph::new("loading…").alignment(Alignment::Center))
    }
}

fn render_sandbox_table(app: &App, frame: &mut Frame, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(" sandboxes ");
    if app.sandboxes.is_empty() {
        if let Some(hint) = empty_hint(app, "sandboxes") {
            frame.render_widget(hint.block(block), area);
        }
        return;
    }
    let rows = app.sandboxes.iter().map(|s| {
        Row::new(vec![
            clip(&s.id, ID_COLUMN),
            s.state.to_string(),
            cpu_text(s),
            mem_text(s),
            format_duration_ms(app.now_ms.saturating_sub(s.created_at_ms)),
            format_duration_ms(s.ttl_left_ms(app.now_ms)),
            match s.idle_left_ms(app.now_ms) {
                Some(ms) => format_duration_ms(ms),
                None => "off".into(),
            },
        ])
        .style(state_style(s.state))
    });
    let table = Table::new(
        rows,
        [
            Constraint::Length(ID_COLUMN as u16),
            Constraint::Length(12),
            Constraint::Length(5),
            Constraint::Length(12),
            Constraint::Length(7),
            Constraint::Length(7),
            Constraint::Length(5),
        ],
    )
    .header(header_row(&[
        "ID", "STATE", "CPU", "MEM", "AGE", "TTL", "IDLE",
    ]))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
    .block(block);
    let mut state = table_state(app.selected_index(), app.sandboxes.len());
    frame.render_stateful_widget(table, area, &mut state);
}

fn kv<'a>(key: &'a str, value: String) -> Line<'a> {
    Line::from(vec![
        Span::styled(format!("{key:<10}"), Style::default().fg(Color::DarkGray)),
        Span::raw(value),
    ])
}

fn render_sandbox_detail(app: &App, frame: &mut Frame, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(" detail ");
    let Some(s) = app.selected_sandbox() else {
        frame.render_widget(
            Block::default().borders(Borders::ALL).title(" detail "),
            area,
        );
        return;
    };
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let parts = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Min(6),
            Constraint::Length(3),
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
            .block(Block::default().borders(Borders::TOP).title("host memory"))
            .gauge_style(Style::default().fg(Color::Cyan))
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
                    .title("cpu (% of one core)"),
            )
            .max(vcpus * 100)
            .style(Style::default().fg(Color::Green))
            .data(&history),
        parts[2],
    );
}

fn event_style(kind: EventKind) -> Style {
    if kind == EventKind::SandboxFailed {
        Style::default().fg(Color::Red)
    } else if kind.is_alert() {
        Style::default().fg(Color::Yellow)
    } else {
        Style::default()
    }
}

fn render_event_table(app: &App, frame: &mut Frame, area: Rect) {
    let block = Block::default()
        .borders(Borders::ALL)
        .title(" activity (newest first) ");
    if app.events.is_empty() {
        if let Some(hint) = empty_hint(app, "activity yet") {
            frame.render_widget(hint.block(block), area);
        }
        return;
    }
    let rows = app.events.iter().map(|e| {
        Row::new(vec![
            format!(
                "{} ago",
                format_duration_ms(app.now_ms.saturating_sub(e.at_ms))
            ),
            e.kind.to_string(),
            clip(&e.subject, ID_COLUMN),
            e.message.clone(),
        ])
        .style(event_style(e.kind))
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
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
    .block(block);
    let mut state = table_state(app.selected_index(), app.events.len());
    frame.render_stateful_widget(table, area, &mut state);
}

fn render_snapshot_table(app: &App, frame: &mut Frame, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(" snapshots ");
    if app.snapshots.is_empty() {
        if let Some(hint) = empty_hint(app, "snapshots") {
            frame.render_widget(hint.block(block), area);
        }
        return;
    }
    let rows = app.snapshots.iter().map(|s| {
        Row::new(vec![
            clip(&s.id, ID_COLUMN),
            clip(s.parent.as_deref().unwrap_or("-"), ID_COLUMN),
            if s.has_memory {
                format_bytes(s.memory_bytes)
            } else {
                "disk".into()
            },
            format_duration_ms(app.now_ms.saturating_sub(s.created_at_ms)),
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
    .header(header_row(&["ID", "PARENT", "MEMORY", "AGE"]))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
    .block(block);
    let mut state = table_state(app.selected_index(), app.snapshots.len());
    frame.render_stateful_widget(table, area, &mut state);
}

fn render_snapshot_detail(app: &App, frame: &mut Frame, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(" detail ");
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
    let width = 46.min(area.width);
    let height = 12.min(area.height);
    let popup = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    let text = vec![
        Line::from("q / Esc / Ctrl-C   quit"),
        Line::from("Tab, 1 2 3          switch view"),
        Line::from("↑ ↓ / j k          move selection"),
        Line::from("PgUp PgDn          move by 10"),
        Line::from("g / G, Home / End  first / last"),
        Line::from("p / Space          pause refresh"),
        Line::from("?                  toggle this help"),
        Line::from(""),
        Line::from(Span::styled(
            "read-only: nothing here changes sandboxes",
            Style::default().fg(Color::DarkGray),
        )),
    ];
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(text).block(Block::default().borders(Borders::ALL).title(" help ")),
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

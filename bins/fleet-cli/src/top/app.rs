//! Pure state and input handling for `fleet top`. Nothing here touches the terminal or engine, so
//! it is unit-testable.

use std::time::Duration;

use fleet_core::{EventKind, ResourceLimits, SandboxState};
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use super::metrics::VmUsage;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tab {
    Sandboxes,
    Snapshots,
    Events,
}

impl Tab {
    pub const ALL: [Self; 3] = [Self::Sandboxes, Self::Snapshots, Self::Events];

    #[must_use]
    pub const fn title(self) -> &'static str {
        match self {
            Self::Sandboxes => "Sandboxes",
            Self::Snapshots => "Snapshots",
            Self::Events => "Events",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Sandboxes => 0,
            Self::Snapshots => 1,
            Self::Events => 2,
        }
    }

    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Sandboxes => Self::Snapshots,
            Self::Snapshots => Self::Events,
            Self::Events => Self::Sandboxes,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::Sandboxes => Self::Events,
            Self::Snapshots => Self::Sandboxes,
            Self::Events => Self::Snapshots,
        }
    }

    #[must_use]
    pub const fn position(self) -> usize {
        self.index()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SandboxRow {
    pub id: String,
    pub owner: String,
    pub state: SandboxState,
    pub driver: String,
    pub shim_pid: Option<u32>,
    pub created_at_ms: u64,
    pub last_active_at_ms: u64,
    pub ttl_ms: u64,
    pub idle_timeout_ms: Option<u64>,
    pub limits: Option<ResourceLimits>,
    pub parent_snapshot: Option<String>,
    pub workspace_path: Option<String>,
    pub usage: Option<VmUsage>,
}

impl SandboxRow {
    /// Milliseconds until the TTL deadline (0 once passed).
    #[must_use]
    pub const fn ttl_left_ms(&self, now_ms: u64) -> u64 {
        self.created_at_ms
            .saturating_add(self.ttl_ms)
            .saturating_sub(now_ms)
    }

    /// Milliseconds until the idle reaper fires; `None` when idle reaping is disabled.
    #[must_use]
    pub fn idle_left_ms(&self, now_ms: u64) -> Option<u64> {
        let timeout = self.idle_timeout_ms?;
        Some(
            self.last_active_at_ms
                .saturating_add(timeout)
                .saturating_sub(now_ms),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    pub id: String,
    pub owner: String,
    pub parent: Option<String>,
    pub has_memory: bool,
    pub memory_bytes: u64,
    pub backend: String,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRow {
    pub id: i64,
    pub at_ms: u64,
    pub kind: EventKind,
    pub subject: String,
    pub owner: String,
    pub message: String,
}

/// One refresh worth of data pushed into the app.
#[derive(Debug, Clone, Default)]
pub struct Frame {
    pub now_ms: u64,
    pub sandboxes: Vec<SandboxRow>,
    pub snapshots: Vec<SnapshotRow>,
    /// Newest first.
    pub events: Vec<EventRow>,
    /// Non-fatal problem (for example `ps` failing) shown in the footer next to fresh data.
    pub warning: Option<String>,
}

#[derive(Debug)]
pub struct App {
    pub driver: String,
    pub tab: Tab,
    pub sandboxes: Vec<SandboxRow>,
    pub snapshots: Vec<SnapshotRow>,
    pub events: Vec<EventRow>,
    pub selected: [usize; 3],
    pub now_ms: u64,
    pub paused: bool,
    pub show_help: bool,
    pub should_quit: bool,
    pub error: Option<String>,
    pub interval: Duration,
    pub loaded: bool,
}

impl App {
    #[must_use]
    pub fn new(driver: impl Into<String>, interval: Duration) -> Self {
        Self {
            driver: driver.into(),
            tab: Tab::Sandboxes,
            sandboxes: Vec::new(),
            snapshots: Vec::new(),
            events: Vec::new(),
            selected: [0, 0, 0],
            now_ms: 0,
            paused: false,
            show_help: false,
            should_quit: false,
            error: None,
            interval,
            loaded: false,
        }
    }

    pub fn apply(&mut self, frame: Frame) {
        self.now_ms = frame.now_ms;
        self.sandboxes = frame.sandboxes;
        self.snapshots = frame.snapshots;
        self.events = frame.events;
        self.error = frame.warning;
        self.loaded = true;
        self.clamp_selection();
    }

    pub fn fail(&mut self, message: String) {
        self.error = Some(message);
    }

    #[must_use]
    pub fn row_count(&self) -> usize {
        match self.tab {
            Tab::Sandboxes => self.sandboxes.len(),
            Tab::Snapshots => self.snapshots.len(),
            Tab::Events => self.events.len(),
        }
    }

    #[must_use]
    pub fn selected_index(&self) -> usize {
        self.selected[self.tab.position()]
    }

    #[must_use]
    pub fn selected_sandbox(&self) -> Option<&SandboxRow> {
        self.sandboxes.get(self.selected[Tab::Sandboxes.position()])
    }

    #[must_use]
    pub fn selected_snapshot(&self) -> Option<&SnapshotRow> {
        self.snapshots.get(self.selected[Tab::Snapshots.position()])
    }

    fn clamp_selection(&mut self) {
        let counts = [
            self.sandboxes.len(),
            self.snapshots.len(),
            self.events.len(),
        ];
        for (sel, count) in self.selected.iter_mut().zip(counts) {
            *sel = (*sel).min(count.saturating_sub(1));
        }
    }

    fn move_selection(&mut self, delta: isize) {
        let count = self.row_count();
        if count == 0 {
            return;
        }
        let slot = &mut self.selected[self.tab.position()];
        *slot = slot.saturating_add_signed(delta).min(count - 1);
    }

    pub fn on_key(&mut self, key: KeyEvent) {
        if key.kind == KeyEventKind::Release {
            return;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            self.should_quit = true;
            return;
        }
        if self.show_help {
            // Any key dismisses help; `q` still quits.
            self.show_help = false;
            if key.code != KeyCode::Char('q') {
                return;
            }
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => self.should_quit = true,
            KeyCode::Char('?') | KeyCode::F(1) => self.show_help = true,
            KeyCode::Char('p') | KeyCode::Char(' ') => self.paused = !self.paused,
            KeyCode::Tab => self.tab = self.tab.next(),
            KeyCode::BackTab => self.tab = self.tab.prev(),
            KeyCode::Char('1') => self.tab = Tab::Sandboxes,
            KeyCode::Char('2') => self.tab = Tab::Snapshots,
            KeyCode::Char('3') => self.tab = Tab::Events,
            KeyCode::Down | KeyCode::Char('j') => self.move_selection(1),
            KeyCode::Up | KeyCode::Char('k') => self.move_selection(-1),
            KeyCode::PageDown => self.move_selection(10),
            KeyCode::PageUp => self.move_selection(-10),
            KeyCode::Home | KeyCode::Char('g') => self.move_selection(isize::MIN / 2),
            KeyCode::End | KeyCode::Char('G') => self.move_selection(isize::MAX / 2),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn sandbox(id: &str) -> SandboxRow {
        SandboxRow {
            id: id.into(),
            owner: "me".into(),
            state: SandboxState::Running,
            driver: "shim:libkrun".into(),
            shim_pid: Some(42),
            created_at_ms: 1_000,
            last_active_at_ms: 2_000,
            ttl_ms: 10_000,
            idle_timeout_ms: Some(5_000),
            limits: None,
            parent_snapshot: None,
            workspace_path: None,
            usage: None,
        }
    }

    fn app_with(n: usize) -> App {
        let mut app = App::new("mock", Duration::from_secs(2));
        app.apply(Frame {
            now_ms: 3_000,
            sandboxes: (0..n).map(|i| sandbox(&format!("sbx-{i}"))).collect(),
            snapshots: Vec::new(),
            events: Vec::new(),
            warning: None,
        });
        app
    }

    #[test]
    fn selection_is_clamped_to_rows_and_survives_shrinking_refreshes() {
        let mut app = app_with(3);
        for _ in 0..10 {
            app.on_key(key(KeyCode::Down));
        }
        assert_eq!(app.selected_index(), 2);
        app.on_key(key(KeyCode::Home));
        assert_eq!(app.selected_index(), 0);
        app.on_key(key(KeyCode::Up));
        assert_eq!(app.selected_index(), 0);
        app.on_key(key(KeyCode::End));
        assert_eq!(app.selected_index(), 2);

        app.apply(Frame {
            now_ms: 4_000,
            sandboxes: vec![sandbox("only")],
            snapshots: Vec::new(),
            events: Vec::new(),
            warning: None,
        });
        assert_eq!(app.selected_index(), 0);
        assert_eq!(app.selected_sandbox().map(|s| s.id.as_str()), Some("only"));
    }

    #[test]
    fn empty_tables_do_not_panic_on_navigation() {
        let mut app = app_with(0);
        for code in [KeyCode::Down, KeyCode::Up, KeyCode::End, KeyCode::PageDown] {
            app.on_key(key(code));
        }
        assert_eq!(app.selected_index(), 0);
        assert!(app.selected_sandbox().is_none());
    }

    #[test]
    fn tabs_keep_independent_selection() {
        let mut app = app_with(3);
        app.on_key(key(KeyCode::Down));
        app.on_key(key(KeyCode::Tab));
        assert_eq!(app.tab, Tab::Snapshots);
        assert_eq!(app.selected_index(), 0);
        app.on_key(key(KeyCode::Char('1')));
        assert_eq!(app.selected_index(), 1);
    }

    #[test]
    fn quit_pause_and_help_keys() {
        let mut app = app_with(1);
        app.on_key(key(KeyCode::Char('p')));
        assert!(app.paused);
        app.on_key(key(KeyCode::Char('?')));
        assert!(app.show_help);
        app.on_key(key(KeyCode::Char('x')));
        assert!(!app.show_help && !app.should_quit);
        app.on_key(key(KeyCode::Char('q')));
        assert!(app.should_quit);

        let mut app = app_with(1);
        app.on_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL));
        assert!(app.should_quit);
    }

    #[test]
    fn lease_countdowns_saturate_and_respect_disabled_idle() {
        let row = sandbox("a");
        assert_eq!(row.ttl_left_ms(3_000), 8_000);
        assert_eq!(row.ttl_left_ms(99_000), 0);
        assert_eq!(row.idle_left_ms(3_000), Some(4_000));
        assert_eq!(row.idle_left_ms(99_000), Some(0));
        let mut no_idle = row;
        no_idle.idle_timeout_ms = None;
        assert_eq!(no_idle.idle_left_ms(3_000), None);
    }

    #[test]
    fn failed_refresh_keeps_last_data_and_success_clears_error() {
        let mut app = app_with(2);
        app.fail("ps: boom".into());
        assert_eq!(app.sandboxes.len(), 2);
        assert!(app.error.is_some());
        app.apply(Frame::default());
        assert!(app.error.is_none());
    }
}

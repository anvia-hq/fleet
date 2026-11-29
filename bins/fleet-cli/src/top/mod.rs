//! `fleet top`: a read-only terminal dashboard for sandboxes, snapshots, and host resource use.
//!
//! The dashboard only calls read paths on `FleetEngine` (`list_overview`, `list_snapshots`) and
//! samples host processes with `ps`. It never starts, stops, reaps, or edits anything.

mod app;
mod metrics;
mod theme;
mod ui;

use std::io::IsTerminal;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fleet_core::events::truncate_message as plain;
use fleet_engine::FleetEngine;
use fleet_proto::OwnerId;
use ratatui::crossterm::event::{self, Event};
use tokio::sync::mpsc;

use app::{App, EventRow, Frame, SandboxRow, SnapshotRow};
use metrics::Sampler;

pub const MIN_INTERVAL_MS: u64 = 250;

/// Most recent activity events shown in the Events tab.
const EVENT_WINDOW: usize = 200;

pub async fn run(
    engine: &FleetEngine,
    owner: Option<OwnerId>,
    interval: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    if !std::io::stdout().is_terminal() || !std::io::stdin().is_terminal() {
        return Err(
            "`fleet top` needs an interactive terminal; use `fleet ls --json` for scripts".into(),
        );
    }
    let mut terminal = ratatui::init();
    let result = event_loop(&mut terminal, engine, owner, interval).await;
    ratatui::restore();
    result
}

async fn event_loop(
    terminal: &mut ratatui::DefaultTerminal,
    engine: &FleetEngine,
    owner: Option<OwnerId>,
    interval: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut app = App::new(engine.driver_name(), interval);
    let mut sampler = Sampler::default();
    let (tx, mut rx) = mpsc::unbounded_channel::<Event>();
    // `crossterm::event::read` blocks, so input lives on its own thread and exits once the
    // receiver is dropped.
    std::thread::spawn(move || {
        while !tx.is_closed() {
            match event::poll(Duration::from_millis(200)) {
                Ok(true) => match event::read() {
                    Ok(ev) => {
                        if tx.send(ev).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                },
                Ok(false) => {}
                Err(_) => break,
            }
        }
    });

    // The first refresh runs below, so the first tick is one full interval away.
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    refresh(&mut app, engine, owner.as_ref(), &mut sampler).await;
    loop {
        terminal.draw(|f| ui::render(&app, f))?;
        if app.should_quit {
            return Ok(());
        }
        tokio::select! {
            ev = rx.recv() => match ev {
                Some(Event::Key(key)) => app.on_key(key),
                Some(_) => {}
                None => return Ok(()),
            },
            _ = ticker.tick() => {
                if !app.paused {
                    refresh(&mut app, engine, owner.as_ref(), &mut sampler).await;
                }
            }
        }
    }
}

async fn refresh(
    app: &mut App,
    engine: &FleetEngine,
    owner: Option<&OwnerId>,
    sampler: &mut Sampler,
) {
    match collect(engine, owner, sampler).await {
        Ok(frame) => app.apply(frame),
        Err(message) => app.fail(format!("refresh failed: {message}")),
    }
}

async fn collect(
    engine: &FleetEngine,
    owner: Option<&OwnerId>,
    sampler: &mut Sampler,
) -> Result<Frame, String> {
    let overview = engine
        .list_overview(owner)
        .await
        .map_err(|e| e.to_string())?;
    let snapshots = engine
        .list_snapshots(owner)
        .await
        .map_err(|e| e.to_string())?;
    let mut events: Vec<EventRow> = engine
        .list_events(owner, None, EVENT_WINDOW)
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|e| EventRow {
            id: e.id,
            at_ms: e.at_ms,
            kind: e.kind,
            subject: plain(&e.subject),
            owner: e.owner_id.to_string(),
            message: plain(&e.message),
        })
        .collect();
    events.reverse();

    let any_pid = overview.iter().any(|o| o.record.shim_pid.is_some());
    // A failed `ps` only blanks the CPU/memory columns; the rest of the dashboard stays useful.
    let (table, ps_error) = if any_pid {
        match metrics::read_process_table().await {
            Ok(rows) => (rows, None),
            Err(e) => (Vec::new(), Some(e)),
        }
    } else {
        (Vec::new(), None)
    };

    let at = Instant::now();
    let mut live_pids = Vec::new();
    let mut sandboxes = Vec::with_capacity(overview.len());
    for item in overview {
        let rec = item.record;
        let usage = rec
            .shim_pid
            .and_then(|pid| metrics::tree_usage(&table, pid).map(|u| (pid, u)))
            .map(|(pid, tree)| {
                live_pids.push(pid);
                sampler.observe(pid, tree, at)
            });
        sandboxes.push(SandboxRow {
            id: rec.id.to_string(),
            owner: rec.owner_id.to_string(),
            state: rec.state,
            driver: plain(&rec.driver),
            shim_pid: rec.shim_pid,
            created_at_ms: rec.created_at_ms,
            last_active_at_ms: rec.last_active_at_ms,
            ttl_ms: rec.ttl_ms,
            idle_timeout_ms: rec.idle_timeout_ms,
            limits: item.limits,
            parent_snapshot: rec.parent_snapshot.map(|s| s.to_string()),
            workspace_path: rec.workspace_path.as_deref().map(plain),
            usage,
        });
    }
    sampler.retain(&live_pids);

    let snapshots = snapshots
        .into_iter()
        .map(|s| SnapshotRow {
            id: s.id.to_string(),
            owner: s.owner_id.to_string(),
            parent: s.parent.map(|p| p.to_string()),
            has_memory: s.memory.is_some(),
            memory_bytes: s.memory.map_or(0, |m| m.size_bytes),
            backend: s.backend_abi.driver,
            created_at_ms: s.created_at_ms,
        })
        .collect();

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    Ok(Frame {
        now_ms,
        sandboxes,
        snapshots,
        events,
        warning: ps_error.map(|e| format!("cpu/mem unavailable: {e}")),
    })
}

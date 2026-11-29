//! Host-side resource sampling for `fleet top`.
//!
//! Each VM runs inside (or under) its `fleet-shim` process, so the shim's process tree is the VM's
//! footprint on the host: resident memory and CPU time. Sampling shells out to `ps`, which is
//! portable across macOS and Linux and keeps this crate free of `unsafe` and platform FFI.

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

/// One row of `ps -A -o pid=,ppid=,rss=,time=`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcRow {
    pub pid: u32,
    pub ppid: u32,
    pub rss_kib: u64,
    pub cpu_ms: u64,
}

/// Cumulative usage of a process and all of its descendants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TreeUsage {
    pub rss_kib: u64,
    pub cpu_ms: u64,
    pub processes: u32,
}

/// Number of CPU samples kept per VM for the sparkline.
pub const HISTORY_LEN: usize = 60;

/// Latest host-side usage for one VM plus a short CPU history.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct VmUsage {
    pub rss_kib: u64,
    /// Percent of one core (100.0 = one full core), `None` until two samples exist.
    pub cpu_percent: Option<f32>,
    pub processes: u32,
    pub cpu_history: VecDeque<u64>,
}

/// Parses `ps` cumulative CPU time: `[[dd-]hh:]mm:ss[.ff]`, returning milliseconds.
#[must_use]
pub fn parse_cpu_time(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    let (days, rest) = match raw.split_once('-') {
        Some((d, rest)) => (d.parse::<u64>().ok()?, rest),
        None => (0, raw),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    let (hours, minutes, seconds) = match parts.as_slice() {
        [m, s] => (0, m.parse::<u64>().ok()?, *s),
        [h, m, s] => (h.parse::<u64>().ok()?, m.parse::<u64>().ok()?, *s),
        _ => return None,
    };
    let (whole, frac) = seconds.split_once('.').unwrap_or((seconds, ""));
    let whole = whole.parse::<u64>().ok()?;
    let mut millis = 0u64;
    if !frac.is_empty() {
        let digits: String = frac.chars().take(3).collect();
        let scale = 10u64.pow(3 - u32::try_from(digits.len()).ok()?);
        millis = digits.parse::<u64>().ok()? * scale;
    }
    Some((((days * 24 + hours) * 60 + minutes) * 60 + whole) * 1000 + millis)
}

/// Parses the full `ps` listing, skipping lines it cannot understand.
#[must_use]
pub fn parse_ps(output: &str) -> Vec<ProcRow> {
    output
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            Some(ProcRow {
                pid: fields.next()?.parse().ok()?,
                ppid: fields.next()?.parse().ok()?,
                rss_kib: fields.next()?.parse().ok()?,
                cpu_ms: parse_cpu_time(fields.next()?)?,
            })
        })
        .collect()
}

/// Sums `root` and every descendant. `None` when `root` is not running.
#[must_use]
pub fn tree_usage(rows: &[ProcRow], root: u32) -> Option<TreeUsage> {
    if !rows.iter().any(|r| r.pid == root) {
        return None;
    }
    let mut children: HashMap<u32, Vec<&ProcRow>> = HashMap::new();
    for row in rows {
        children.entry(row.ppid).or_default().push(row);
    }
    let mut total = TreeUsage::default();
    let mut stack = vec![root];
    let mut seen = std::collections::HashSet::new();
    while let Some(pid) = stack.pop() {
        if !seen.insert(pid) {
            continue;
        }
        if let Some(row) = rows.iter().find(|r| r.pid == pid) {
            total.rss_kib += row.rss_kib;
            total.cpu_ms += row.cpu_ms;
            total.processes += 1;
        }
        if let Some(kids) = children.get(&pid) {
            stack.extend(kids.iter().map(|k| k.pid));
        }
    }
    Some(total)
}

/// Turns successive cumulative CPU readings into per-VM CPU percentages.
#[derive(Debug, Default)]
pub struct Sampler {
    previous: HashMap<u32, (u64, Instant)>,
    history: HashMap<u32, VecDeque<u64>>,
}

impl Sampler {
    /// Records a reading for the tree rooted at `shim_pid` and returns its usage.
    pub fn observe(&mut self, shim_pid: u32, usage: TreeUsage, at: Instant) -> VmUsage {
        let cpu_percent = self
            .previous
            .get(&shim_pid)
            .and_then(|(prev_ms, prev_at)| cpu_percent(*prev_ms, usage.cpu_ms, at, *prev_at));
        self.previous.insert(shim_pid, (usage.cpu_ms, at));
        let history = self.history.entry(shim_pid).or_default();
        if let Some(pct) = cpu_percent {
            if history.len() == HISTORY_LEN {
                history.pop_front();
            }
            history.push_back(pct.round().max(0.0) as u64);
        }
        VmUsage {
            rss_kib: usage.rss_kib,
            cpu_percent,
            processes: usage.processes,
            cpu_history: history.clone(),
        }
    }

    /// Forgets PIDs that are no longer tracked so a recycled PID never inherits old readings.
    pub fn retain(&mut self, live_pids: &[u32]) {
        self.previous.retain(|pid, _| live_pids.contains(pid));
        self.history.retain(|pid, _| live_pids.contains(pid));
    }
}

fn cpu_percent(prev_ms: u64, now_ms: u64, at: Instant, prev_at: Instant) -> Option<f32> {
    let wall_ms = at.checked_duration_since(prev_at)?.as_millis();
    if wall_ms == 0 {
        return None;
    }
    // Counters can reset when a PID is recycled; treat that as "no data" rather than negative.
    let delta = now_ms.checked_sub(prev_ms)?;
    Some(delta as f32 * 100.0 / wall_ms as f32)
}

/// Reads the host process table via `ps`.
pub async fn read_process_table() -> Result<Vec<ProcRow>, String> {
    let output = tokio::process::Command::new("ps")
        .args(["-A", "-o", "pid=,ppid=,rss=,time="])
        .output()
        .await
        .map_err(|e| format!("ps: {e}"))?;
    if !output.status.success() {
        return Err(format!("ps exited with {}", output.status));
    }
    Ok(parse_ps(&String::from_utf8_lossy(&output.stdout)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn parses_macos_and_linux_cpu_time_formats() {
        assert_eq!(parse_cpu_time("0:01.50"), Some(1_500));
        assert_eq!(parse_cpu_time("41:34.92"), Some(2_494_920));
        assert_eq!(parse_cpu_time("00:00:07"), Some(7_000));
        assert_eq!(parse_cpu_time("1:02:03"), Some(3_723_000));
        assert_eq!(parse_cpu_time("2-00:00:01"), Some(172_801_000));
        assert_eq!(parse_cpu_time("0:00.5"), Some(500));
        assert_eq!(parse_cpu_time("nonsense"), None);
        assert_eq!(parse_cpu_time(""), None);
    }

    #[test]
    fn parse_ps_skips_garbled_lines() {
        let rows =
            parse_ps("    1     0  14032  41:34.92\ngarbage line\n  293     1    752   0:00.02\n");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].pid, 293);
        assert_eq!(rows[1].rss_kib, 752);
    }

    fn row(pid: u32, ppid: u32, rss_kib: u64, cpu_ms: u64) -> ProcRow {
        ProcRow {
            pid,
            ppid,
            rss_kib,
            cpu_ms,
        }
    }

    #[test]
    fn tree_usage_sums_descendants_only() {
        let rows = [
            row(1, 0, 100, 10),
            row(10, 1, 200, 20),
            row(11, 10, 300, 30),
            row(12, 10, 400, 40),
            row(99, 1, 9_999, 999),
        ];
        let usage = tree_usage(&rows, 10).unwrap();
        assert_eq!(
            usage,
            TreeUsage {
                rss_kib: 900,
                cpu_ms: 90,
                processes: 3
            }
        );
        assert_eq!(tree_usage(&rows, 4242), None);
    }

    #[test]
    fn sampler_reports_cpu_from_deltas_and_ignores_resets() {
        let mut sampler = Sampler::default();
        let t0 = Instant::now();
        let first = sampler.observe(
            7,
            TreeUsage {
                rss_kib: 10,
                cpu_ms: 1_000,
                processes: 1,
            },
            t0,
        );
        assert_eq!(first.cpu_percent, None);
        let second = sampler.observe(
            7,
            TreeUsage {
                rss_kib: 10,
                cpu_ms: 2_000,
                processes: 1,
            },
            t0 + Duration::from_secs(2),
        );
        let pct = second.cpu_percent.unwrap();
        assert!((pct - 50.0).abs() < 0.01, "got {pct}");
        assert_eq!(second.cpu_history.back(), Some(&50));

        let reset = sampler.observe(
            7,
            TreeUsage {
                rss_kib: 10,
                cpu_ms: 5,
                processes: 1,
            },
            t0 + Duration::from_secs(4),
        );
        assert_eq!(reset.cpu_percent, None);
    }

    #[test]
    fn retain_drops_state_for_pids_that_vanished() {
        let mut sampler = Sampler::default();
        let t0 = Instant::now();
        let usage = TreeUsage::default();
        sampler.observe(1, usage, t0);
        sampler.observe(2, usage, t0);
        sampler.retain(&[2]);
        assert!(!sampler.previous.contains_key(&1));
        assert!(sampler.previous.contains_key(&2));
    }
}

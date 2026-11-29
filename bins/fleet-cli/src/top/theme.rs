//! Colors, glyphs, and small drawing helpers shared by the `fleet top` views.
//!
//! Colors are 256-color palette indexes rather than RGB so they look right on both truecolor and
//! plain 256-color terminals. One accent color carries emphasis; everything else is a grey ramp so
//! the data, not the chrome, draws the eye.

use fleet_core::SandboxState;
use ratatui::style::{Color, Modifier, Style};
use ratatui::symbols::border;
use ratatui::text::Span;
use ratatui::widgets::{Block, Borders};

pub const TEXT: Color = Color::Indexed(252);
pub const DIM: Color = Color::Indexed(244);
pub const FAINT: Color = Color::Indexed(239);
pub const ACCENT: Color = Color::Indexed(75);
pub const OK: Color = Color::Indexed(78);
pub const WARN: Color = Color::Indexed(214);
pub const BAD: Color = Color::Indexed(203);
pub const SELECTED_BG: Color = Color::Indexed(237);
pub const CHIP_BG: Color = Color::Indexed(238);

/// Fraction of the limit at which a bar turns yellow, then red.
const WARN_AT: f64 = 0.60;
const BAD_AT: f64 = 0.85;

#[must_use]
pub fn dim() -> Style {
    Style::default().fg(DIM)
}

#[must_use]
pub fn text() -> Style {
    Style::default().fg(TEXT)
}

#[must_use]
pub fn accent() -> Style {
    Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)
}

/// A rounded, low-contrast panel with an optional title.
#[must_use]
pub fn panel(title: &str) -> Block<'static> {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_set(border::ROUNDED)
        .border_style(Style::default().fg(FAINT));
    if title.is_empty() {
        block
    } else {
        block.title(Span::styled(format!(" {title} "), dim()))
    }
}

#[must_use]
pub fn level_color(ratio: f64) -> Color {
    if ratio >= BAD_AT {
        BAD
    } else if ratio >= WARN_AT {
        WARN
    } else {
        OK
    }
}

/// Dot and color for a lifecycle state.
#[must_use]
pub const fn state_glyph(state: SandboxState) -> (&'static str, Color) {
    match state {
        SandboxState::Running => ("●", OK),
        SandboxState::Stopped | SandboxState::Destroyed => ("○", DIM),
        SandboxState::Failed => ("✖", BAD),
        SandboxState::Creating
        | SandboxState::Starting
        | SandboxState::Stopping
        | SandboxState::Snapshotting => ("◐", WARN),
    }
}

const PARTIALS: [char; 8] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];

/// Splits a `width`-cell bar into its filled part (with a fractional edge cell) and the empty
/// track. `ratio` is clamped to `0.0..=1.0`, and NaN counts as empty.
#[must_use]
pub fn bar_parts(ratio: f64, width: usize) -> (String, String) {
    let ratio = if ratio.is_nan() {
        0.0
    } else {
        ratio.clamp(0.0, 1.0)
    };
    let eighths = (ratio * width as f64 * 8.0).round() as usize;
    let full = (eighths / 8).min(width);
    let partial = if full < width { eighths % 8 } else { 0 };
    let mut filled = "█".repeat(full);
    let mut used = full;
    if partial > 0 {
        filled.push(PARTIALS[partial]);
        used += 1;
    }
    (filled, "░".repeat(width.saturating_sub(used)))
}

/// A colored bar as spans: the fill takes the threshold color and the track stays faint.
#[must_use]
pub fn bar_spans(ratio: f64, width: usize) -> Vec<Span<'static>> {
    let (filled, track) = bar_parts(ratio, width);
    vec![
        Span::styled(filled, Style::default().fg(level_color(ratio))),
        Span::styled(track, Style::default().fg(FAINT)),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bars_always_fill_exactly_their_width() {
        for width in [0, 1, 5, 12] {
            for ratio in [-1.0, 0.0, 0.04, 0.33, 0.5, 0.999, 1.0, 7.0, f64::NAN] {
                let (filled, track) = bar_parts(ratio, width);
                assert_eq!(
                    filled.chars().count() + track.chars().count(),
                    width,
                    "ratio {ratio} width {width}"
                );
            }
        }
    }

    #[test]
    fn bar_fill_tracks_the_ratio() {
        assert_eq!(bar_parts(0.0, 4), (String::new(), "░░░░".into()));
        assert_eq!(bar_parts(1.0, 4), ("████".into(), String::new()));
        assert_eq!(bar_parts(0.5, 4), ("██".into(), "░░".into()));
        // A quarter of one cell still shows as a sliver rather than vanishing.
        assert_eq!(bar_parts(0.0625, 4).0, "▎");
        assert_eq!(bar_parts(f64::NAN, 3).0, "");
    }

    #[test]
    fn thresholds_pick_green_yellow_red() {
        assert_eq!(level_color(0.2), OK);
        assert_eq!(level_color(0.6), WARN);
        assert_eq!(level_color(0.84), WARN);
        assert_eq!(level_color(0.85), BAD);
        assert_eq!(level_color(3.0), BAD);
    }

    #[test]
    fn every_state_has_a_distinct_glyph_class() {
        assert_eq!(state_glyph(SandboxState::Running).0, "●");
        assert_eq!(state_glyph(SandboxState::Stopped).0, "○");
        assert_eq!(state_glyph(SandboxState::Failed).0, "✖");
        assert_eq!(state_glyph(SandboxState::Starting).0, "◐");
    }
}

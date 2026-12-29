# DESIGN.md — Studio Mastering Console

## 1. Design World
- **Subject:** Local high-throughput media acquisition & transcoding workbench (`yt-dlp` + `BullMQ` + `ffmpeg` + browser stream sniffer).
- **World:** **The Mastering Console** — dark studio hardware: machined matte surfaces, crisp 1px hairlines, tabular telemetry readouts, and a single high-contrast signal color (`#ff5a36` vermilion) for primary actions.
- **Five Mechanics:**
  - **State variable (`--state: 0..1`):** Live download/conversion progress bar fill.
  - **Action:** Tactile 120ms snap (`cubic-bezier(0.2, 0.9, 0.3, 1)`) on button press and tab switch.
  - **Arrival:** Smooth progress settle to `100%` with phosphor green (`#22c55e`) confirmation.
  - **Mark:** Crisp status badge (`✅`, `⚡`, `❌`, `🕐`).
  - **Problem:** Calm, specific error readout in `#ef4444` with immediate Copy / Retry controls.

## 2. Palette (OKLCH / Studio Dark)
- `ground`: `#090b0f` (deep studio obsidian)
- `surface`: `#11141b` (console panel)
- `raised`: `#171b24` (cards, inputs, controls)
- `line`: `rgba(255, 255, 255, 0.08)` (1px crisp hairlines)
- `ink`: `#f3f5f8` (primary text)
- `ink-soft`: `#9aa4b2` (secondary text, >= 7:1 on ground)
- `action`: `#ff5a36` (primary action signal vermilion)
- `action-ink`: `#ffffff`
- `accent`: `#38bdf8` (telemetry / active stream)
- `success`: `#22c55e` (completed)
- `danger`: `#ef4444` (errors & destructive actions only)

## 3. Typography
- **Display & UI:** `Space Grotesk` (clean, technical, geometric)
- **Body:** `IBM Plex Sans` (high legibility)
- **Telemetry / URLs / Logs:** `JetBrains Mono` with `font-variant-numeric: tabular-nums`


<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [HockeyAllsvenskan fixtures (`hockeyallsvenskan.se`)](#hockeyallsvenskan-fixtures-hockeyallsvenskanse)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# HockeyAllsvenskan fixtures (`hockeyallsvenskan.se`)

**Per-route captures** (`*.json` in this directory): copied verbatim from
the maintainers' captures (captured 2026-10-12). They are
truncated (every array cut to 3 elements, except `sort_by_options`, `teams` and `standings`, kept
whole; play-by-play keeps the first event of each type per period). See that directory's README for
the request bodies: season `2025` on the wire = 2025/26 (sdv END year 2026), game 23401
(`20260918-aik-modo`), leaderboard metric `TP`, directory team `AIK`. `@2005` files are the 2005/06
season-scope proofs; `@2026-unplayed` is the 2026/27 games table newest first (unplayed rows).

**Full body** (`full/`): fetched untruncated on 2026-10-12, keyless. Dtypes and the `ha_games`
returns-schema come from it, not from the 3-row captures, because the site sends
`efficiency` as `"14.29"`, `0` or null in one column.

| File | Request | Notes |
|---|---|---|
| `full/all-time-games-stats__2026__played.json` | `POST https://hockeyallsvenskan.se/api/all-time-games-stats` with the default filters, `season: "2026"`, `game_status: "played"`, `categories: "all"`, `page: 1`, `page_size: 1000` | every played 2026/27 game on 2026-10-12 (68 games, 55 KB) |

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `live/goalie_stats.json` | `ha_goalie_stats(category='summary', season=2026)` |
| `live/pbp.json` | `ha_pbp(away_statnet_id='MODO', home_statnet_id='AIK', scheduled_date_time='2026-09-18T17:00:00.000Z', statnet_game_number=23401)` |
| `live/skater_stats.json` | `ha_skater_stats(category='summary', season=2026)` |
| `live/team_stats.json` | `ha_team_stats(category='results', season=2026)` |
| `live/teams.json` | `ha_teams(season=2026)` |

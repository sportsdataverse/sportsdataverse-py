<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL EDGE fixture payloads](#nhl-edge-fixture-payloads)
  - [Captured 2026-05-23 (2024-25 regular season)](#captured-2026-05-23-2024-25-regular-season)
  - [Captured 2026-12-15 (2026-27 regular season)](#captured-2026-12-15-2026-27-regular-season)
  - [Captured 2026-12-25 (2023-24 regular season)](#captured-2026-12-25-2023-24-regular-season)
  - [Captured 2026-12-25 (2024-25 playoffs)](#captured-2026-12-25-2024-25-playoffs)
  - [Not listed above](#not-listed-above)
  - [Refreshing](#refreshing)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL EDGE fixture payloads

Real payloads from `https://api-web.nhle.com/v1`. Used by
`tests/test_nhl_edge_parsers.py` to exercise parsers offline.

## Captured 2026-05-23 (2024-25 regular season)

| File | Endpoint | Notes |
|---|---|---|
| `skater_detail.json` | `/edge/skater-detail/8478402/20242025/2` | Connor McDavid |
| `skater_zone_time.json` | `/edge/skater-zone-time/8478402/20242025/2` | 4-row strength splits |
| `skater_shot_speed.json` | `/edge/skater-shot-speed-detail/8478402/20242025/2` | + 10-row `hardestShots` |
| `team_detail.json` | `/edge/team-detail/22/20242025/2` | EDM |
| `team_shot_loc.json` | `/edge/team-shot-location-detail/22/20242025/2` | 17 cells + 12-row totals |
| `goalie_detail.json` | `/edge/goalie-detail/8480313/20242025/2` | Logan Thompson |
| `goalie_shot_loc.json` | `/edge/goalie-shot-location-detail/8480313/20242025/2` | 17 cells + 4-row totals |

## Captured 2026-12-15 (2026-27 regular season)

The path values are the ones nhl.com/nhl-edge sends for these boards.

| File | Endpoint | Path values |
|---|---|---|
| `skater_shot_location_top_10.json` | `/edge/skater-shot-location-top-10/all/sog/all/20262027/2` | position `all`, category `sog`, location `all` |
| `team_shot_location_top_10.json` | `/edge/team-shot-location-top-10/all/sog/all/20262027/2` | position `all`, category `sog`, location `all` |
| `goalie_shot_location_top_10.json` | `/edge/goalie-shot-location-top-10/save-pctg/all/20262027/2` | category `save-pctg`, location `all` |
| `goalie_edge_save_pctg_top_10.json` | `/edge/goalie-edge-save-pctg-top-10/games/20262027/2` | ranking `games` |

## Captured 2026-12-25 (2023-24 regular season)

`season_pages_20232024.json.gz` is one document, used by `tests/nhl/test_nhl_edge_season.py`:

- `pages`: `{kind: {id: {page: payload}}}`, every EDGE page of `EDGE_SEASON_PAGES` as answered, `null` for a 404.
  Skaters 8478402 (Connor McDavid), 8477320 (Anton Blidh: one game, no shot, a 404 on shot speed) and 8473446
  (Erik Johnson, traded from BUF to PHI); goalies 8480313 (Logan Thompson) and 8476876 (Malcolm Subban, one game);
  teams 22 (EDM) and 15 (WSH, whose distance page has no power-play rows).
- `schedule`: `/club-schedule-season/TOR/20232024`, cut to each game's id, type and two clubs.
- `club_stats`: `/club-stats/{club}/20232024/2` of all 32 clubs, cut to those five players' rows.

## Captured 2026-12-25 (2024-25 playoffs)

`team_playoff_pages_20242025.json.gz` is `{team id: {page: payload}}` for every EDGE team page at `/{id}/20242025/3`:
team 59 (Utah), which missed those playoffs and is answered with its regular season, and team 1 (NJD), which played five
games.

## Not listed above

The other files came with later documentation passes (the other eight `*_top_10.json` boards were captured
2026-10-07); `git log --diff-filter=A -- <file>` gives the commit that added each.

## Refreshing

To refresh, capture new payloads with the same URL patterns and place
them here (same stems) — the parser tests are payload-agnostic so newer
captures will keep working as long as the schema doesn't change.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL EDGE fixture payloads](#nhl-edge-fixture-payloads)
  - [Captured 2026-05-23 (2024-25 regular season)](#captured-2026-05-23-2024-25-regular-season)
  - [Captured 2026-12-15 (2026-27 regular season)](#captured-2026-12-15-2026-27-regular-season)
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
| `goalie_detail.json` | `/edge/goalie-detail/8480313/20242025/2` | Stuart Skinner |
| `goalie_shot_loc.json` | `/edge/goalie-shot-location-detail/8480313/20242025/2` | 17 cells + 4-row totals |

## Captured 2026-12-15 (2026-27 regular season)

The path values are the ones nhl.com/nhl-edge sends for these boards.

| File | Endpoint | Path values |
|---|---|---|
| `skater_shot_location_top_10.json` | `/edge/skater-shot-location-top-10/all/sog/all/20262027/2` | position `all`, category `sog`, location `all` |
| `team_shot_location_top_10.json` | `/edge/team-shot-location-top-10/all/sog/all/20262027/2` | position `all`, category `sog`, location `all` |
| `goalie_shot_location_top_10.json` | `/edge/goalie-shot-location-top-10/save-pctg/all/20262027/2` | category `save-pctg`, location `all` |
| `goalie_edge_save_pctg_top_10.json` | `/edge/goalie-edge-save-pctg-top-10/games/20262027/2` | ranking `games` |

## Not listed above

The other files came with later documentation passes (the other eight `*_top_10.json` boards were captured
2026-10-07); `git log --diff-filter=A -- <file>` gives the commit that added each.

## Refreshing

To refresh, capture new payloads with the same URL patterns and place
them here (same stems) — the parser tests are payload-agnostic so newer
captures will keep working as long as the schema doesn't change.

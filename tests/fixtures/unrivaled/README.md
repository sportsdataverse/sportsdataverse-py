<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Unrivaled fixtures](#unrivaled-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Unrivaled fixtures

Captured 2026-12-22 from `https://www.unrivaled.basketball`: the data the league's pages carry (their script data or their tables), as `unrivaled_runtime` reads it.
Each file is the answer one `unrivaled_*` wrapper gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to a few members and nothing else is changed, so totals over a cut list can fall short of the
source's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/schedule` | `season=2026` |
| `player_stats.json` | `/stats/player` | `season=2026` |
| `team_stats.json` | `/stats/team` | `season=2026` |
| `players.json` | `/players` | none |
| `standings.json` | `/standings` | `season=2026` |
| `box_score.json` | `/game/{game_id}/box-score` | `game_id="0ovi1o3gceaf"` |
| `play_by_play.json` | `/game/{game_id}/play-by-play` | `game_id="0ovi1o3gceaf"` |
| `game_summary.json` | `/game/{game_id}` | `game_id="0ovi1o3gceaf"` |
| `player_games.json` | `/player/{player}` | `player="monique-billings-3i2p8x364hv1", season=2026` |

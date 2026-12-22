<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WTA fixtures](#wta-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WTA fixtures

Captured 2026-12-22 from `https://api.wtatennis.com/tennis`: the JSON wtatennis.com reads. In `tournament_draw.json` each event keeps ten lines of its draw.
Each file is the answer one `wta_*` wrapper gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to a few members and nothing else is changed, so totals over a cut list can fall short of the
source's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `rankings.json` | `/players/ranked` | `page=0` |
| `players.json` | `/players` | `name="swiatek"` |
| `player.json` | `/players/{player_id}` | `player_id=324166` |
| `player_matches.json` | `/players/{player_id}/matches` | `player_id=324166, year=2026` |
| `player_season.json` | `/players/{player_id}/year/{year}` | `player_id=324166, year=2026` |
| `player_ranking_history.json` | `/players/{player_id}/ranking` | `player_id=324166` |
| `head_to_head.json` | `/players/{player_id}/headtohead/{opponent_id}` | `player_id=324166, opponent_id=320760` |
| `tournaments.json` | `/tournaments/` | `from_date="2026-06-01", to_date="2026-07-31"` |
| `tournament.json` | `/tournaments/{tournament_id}/{year}` | `tournament_id=901, year=2026` |
| `tournament_matches.json` | `/tournaments/{tournament_id}/{year}/matches` | `tournament_id=901, year=2026` |
| `match_score.json` | `/tournaments/{tournament_id}/{year}/matches/{match_id}/score` | `tournament_id=1020, year=2026, match_id="LS122"` |
| `match_stats.json` | `/tournaments/{tournament_id}/{year}/matches/{match_id}/stats` | `tournament_id=1020, year=2026, match_id="LS122"` |
| `tournament_players.json` | `/tournaments/{tournament_id}/{year}/players` | `tournament_id=1020, year=2026` |
| `tournament_draw.json` | `/tournaments/{tournament_id}/{year}/draw` | `tournament_id=1020, year=2026` |
| `tournament_draw_joint_event.json` | `/tournaments/{tournament_id}/{year}/draw` | `tournament_id=609, year=2016`; three events, two lines each, without the results tables |
| `live_matches.json` | `/matches/global` | none |

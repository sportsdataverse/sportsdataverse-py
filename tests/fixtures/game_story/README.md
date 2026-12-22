<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Game story fixtures](#game-story-fixtures)
  - [Hockey, baseball and soccer (phase 2)](#hockey-baseball-and-soccer-phase-2)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Game story fixtures

Real released plays, projected to the columns the football game-story adapter reads, sorted by `game_id`,
`game_play_number`. Cut 2026-11-26 from the `sportsdataverse-data` release assets. Used by
`tests/common/test_game_story.py`; the basketball tests read the real ESPN summaries in
`tests/fixtures/espn/basketball_pbp/`.

| File | Source | Games | Why |
|---|---|---|---|
| `espn_cfb_pbp_games.parquet` | `espn_cfb_pbp/play_by_play_2024.parquet` | 401628319 (63-0), 401628333 (34-27, OT), 401628337 | a blowout, an overtime game, and a game whose plays end 20-21 while the release's `homeFinalScore` / `awayFinalScore` say 14-21 (the period gate reports it, `periods_agree` false) |
| `espn_nfl_pbp_games.parquet` | `espn_nfl_pbp/play_by_play_2024.parquet`, plus 401772921 from `play_by_play_2025.parquet` | 401671492 (23-20), 401671495 (40-14), 401671626 (38-41, OT), 401772921 (GB 40, DAL 40, 2025 week 4, OT) | a close game, a blowout, an overtime game and a real tie; finals checked against the nflverse schedule |
| `espn_cfb_pbp_moment_games.parquet`, `espn_nfl_pbp_moment_games.parquet` | `espn_cfb_pbp/play_by_play_2026.parquet` (asset updated 2026-12-01T13:51:06Z) and `espn_nfl_pbp/play_by_play_2025.parquet` (asset updated 2026-11-27T12:38:40Z), cut 2026-12-02; the columns above plus `home_wp_before` / `home_wp_after` | 401858540 (Ohio State 45, Michigan 0), 401856770 (Texas Tech 33, Abilene Christian 10), 401858231 (Duke 35, Stanford 7), 401860896 (UTSA 59, Colorado State 45), 401856855 (Arizona 29, TCU 28), 401858491 (Michigan State 21, Northwestern 24), 401856847 (Iowa State 51, Oklahoma State 49), 401856738 (Auburn 26, Arkansas 23), 401856673 (Georgia 70, Western Kentucky 20), and from `espn_cfb_pbp/play_by_play_2025.parquet` (asset updated 2026-12-01T16:12:39Z, cut 2026-12-02) 401762837 (Kent State 42, Massachusetts 6), and 401870766 (Liberty 35, Sam Houston 3) from the 2026 asset above; NFL 401772757 (Denver 33, NY Giants 32), 401772977 (Jacksonville 24, Buffalo 27), 401772613 (Chicago 22, Green Bay 16) | the football moment rules: a 2-yard rush parsed as ending at the 1, an opening touchback and an opening onside kick measured from the pregame line, an onside kick read 48 points off past a timeout, an opening kickoff fumbled and marked a scrimmage play, an opening touchback on a frame that opens with 7-0 already posted, an opening kickoff whose text names a touchdown a penalty took away, and a spike read as -49% before a walk-off field goal (all ruled out); an opening kick-return touchdown, a fourth-quarter muffed kickoff, a blocked field goal followed by a stale timeout row, a run whose next snap moved 6 points across the opponent's last timeout, a go-ahead touchdown, and a pass before a quarter break (all kept) |
| `espn_cfb_pbp_2008_short_games.parquet` | `espn_cfb_pbp/play_by_play_2008.parquet` (asset updated 2026-12-02T14:20:39Z), cut 2026-12-02; the moment fixture's columns, in file order within each game (282432440 has no `game_play_number`) | 282432440 (Nevada 49, Grambling 13), 282432572 (Southern Miss 51, Louisiana 21), 283272509 (Purdue 62, Indiana 10), 282920005 (UAB 23, Marshall 21); finals from sdv-db `cfb.schedule` where the release has none | partial play-by-play: 282432440 ends in the 2nd at 14-0 with no final and 282432572 in the 3rd at 44-14 against its 51-21 release final (both dropped); 283272509 ends in the 3rd at its 62-10 release final (kept); 282920005 opens on a safety at 2-0 (the first snap, so a candidate without counting as a score) |
| `espn_cfb_pbp_partial_games.parquet` | `espn_cfb_pbp/play_by_play_{2006,2007,2010,2011,2024}.parquet` (assets updated 2026-12-14), cut 2026-12-15; the 2008 fixture's columns, in file order within each game | 272580024 (Stanford 37, San José State 0), 273210164 (Rutgers 20, Pittsburgh 16), 302450005 (UAB 31, Florida Atlantic 32), 401634301 (California 31, UC Davis 13), 313230077 (Northwestern 28, Minnesota 13), 262590059 (Georgia Tech 35, Troy 20) | ACC-2026-0304, partial play-by-plays told on the schedule's final: plays ending in the 2nd at 9-0, the 3rd at 17-13, the 3rd at 28-26 with the home side ahead (the away side won), the 3rd at 14-13 (all told, `pbp_partial`); 313230077 (49 Q1 rows, no offense or EPA, release final 28-13) and 262590059 (one row, no team ids, no final) are the old feed's stubs (dropped). Of the 55 partial games in the 2004-2026 release, 42 are told and 13 are such stubs |
| `cfb_schedules_partial_games.parquet` | `cfb_schedules/cfb_schedules_{2006,2007,2008,2010,2011,2024}.parquet`, cut 2026-12-15 | the schedule rows (`game_id`, `season`, `completed`, `neutral_site`, `home_id`, `home_team`, `away_id`, `away_team`, `home_points`, `away_points`) of the six games above and the four 2008 games | the finals `cfb_game_story(schedule=)` reads |
| `nba_401616465_{pbp,team_box,player_box}.parquet` | hoopR-nba-data releases, season 2024, cut 2026-11-29 | 401616465 (CHI 111, CHA 100) | stale repeats of first-quarter plays dip the running score; without win probability the deciding score must be the lead the winner keeps (Torrey Craig's three at 16-15), not the 5-2 lead it lost |
| `wbb_401724564_{pbp,team_box,player_box}.parquet` | wehoop-wbb-data releases, season 2025, cut 2026-11-29 | 401724564 (UNC 69 at Miami 60) | one stale row drops two Miami free throws right after they tie it 7-7; the deciding score is the next UNC layup, not the 7-5 lead the free throws tied |
| `nba_401810169_{pbp,team_box,player_box}.parquet` | hoopR-nba-data releases via `load_nba_pbp` / `load_nba_team_boxscore` / `load_nba_player_boxscore`, season 2026 | 401810169 (away 120, home 125) | the away row's `total_turnovers` is null (its `turnovers` is 19): the four-factor parts must still add up to the margin; found by the held-out gate run |

The 2024 games come from the gate pilot seasons. The tie and the NBA game come from held-out seasons: ties are not in
the edge-direction gate; the NBA game was added after the held-out run, as a regression test for the defect it found.

## Hockey, baseball and soccer (phase 2)

All from the gate pilot seasons, cut 2026-11-26 from the release assets (raw ESPN summaries for soccer).

| File | Source | Games | Why |
|---|---|---|---|
| `nhl_{pbp,schedule,skater_box}_games.parquet` | `load_nhl_pbp_full` / `load_nhl_schedules` / `load_nhl_skater_boxscores`, season 2025 | 2024020022 (shootout), 2024020009 (overtime), 2024020001 (regulation) | the shootout's goal, which no play carries, and the `SO` period |
| `pwhl_{pbp,schedule,skater_box,xg}_games.parquet` | `load_pwhl_pbp` / `load_pwhl_schedules` / `load_pwhl_skater_boxscores` / `load_pwhl_xg_pbp`, season 2025 | 106 (shootout), 107 (overtime), 105 (regulation) | the running score built from goal events; `deciding_score` moments |
| `mlb_{pbp,schedule,wpa,re24}_games.parquet` | `load_mlb_pbp` / `load_mlb_schedule` / `load_mlb_wpa` / `load_mlb_re24_matrix`, season 2024 | 744802 (extra innings), 744795 (road win), 744797 (home win) | extra innings keep their number; the release as of December 2026 keys a PA's WPA to the next index, which `mlb_game_story` detects and undoes |
| `mlb_{pbp,schedule,wpa}_716356.parquet`, `mlb_re24_2023.parquet` | the same loaders, season 2023 | 716356 (11 innings) | the automatic runner scores on the first PA of the 10th and 11th, so no base shows him after it |
| `mlb_{pbp,schedule}_748542.parquet` | the same loaders, season 2023 | 748542 (World Series, 11 innings) | no automatic runner: its extra halves open empty |
| `eng1_<event>.json.gz` | `espn_soccer_summary("eng.1", event_id, return_parsed=False)`, 2023-24 Premier League | 671031 (a goal following a corner), 671033 (a draw), 671048 (an own goal) | goal kinds, a draw's missing moment, own goals credited to the side they count for |

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [bb_player_box_expected fixtures](#bb_player_box_expected-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# bb_player_box_expected fixtures

Real captures for `tests/nba/test_nba_player_box_expected.py` and `test_nba_player_season_ranks.py` (`sportsdataverse._common.player_box_expected`).

- `<lg>_player_box_<season>_team<id>.parquet`: every row of one team's season in the ESPN player
  box release (`load_<lg>_player_boxscore`, sportsdataverse-data), the columns the core reads plus
  `athlete_display_name`. NBA 2025 Boston (2), WNBA 2025 Las Vegas (17), MBB 2026 Duke (150),
  WBB 2026 UConn (41); regular season and postseason. Captured 2026-11-13.
- `wnba_player_box_2025_league.parquet`: every row of the WNBA's 2025 season in the same release, the
  same columns plus `team_display_name`, for the exhibition rule (`EXHIBITION_SHARE`): it holds the
  All-Star game ESPN files as `season_type` 2 (401781604, TEAM CLARK v TEAM COLLIER) and the 13
  franchises' 44 games (45 for the Commissioner's Cup finalists). Its team 17 rows equal the team-17
  capture. Captured 2026-12-12. Six
  columns (steals, blocks, makes by kind, three-point attempts) added 2026-12-25; the release was unchanged.
- `nba_player_box_2024_league.parquet`: every row of the NBA's 2024 season in the same release and
  columns: the All-Star game (401623259) and the In-Season Tournament final, Lakers v Pacers (401607495),
  both `season_type` 2. LeBron James (1966) has 73 played `season_type` 2 games, 71 in the record.
  Captured 2026-12-12. Six
  columns (steals, blocks, makes by kind, three-point attempts) added 2026-12-25; the release was unchanged.
- `nba_espn_season_averages_2024.parquet`, `wnba_espn_season_averages_2025.parquet`: ESPN's own season
  averages for every player, the `averages` rows of `load_nba_player_season_stats([2024])` and
  `load_wnba_player_season_stats([2025])` turned to one row a player. The independent answer for
  `player_season_ranks`. Captured 2026-12-25.
- `mbb_player_box_2026_to_nov16.parquet`: every row of the 2025-26 men's season through 2025-11-16 in
  `load_mbb_player_boxscore`, the columns the core reads (548 teams). Captured 2026-12-25.
- `mbb_team_games_2026.parquet`: `season, team_id, game_id` of every team-game with a minute played in that
  whole season (727 teams). Captured 2026-12-25.
- `pro_schedule_types.parquet`: `league, season, season_type, game_id, type_abbreviation` of every
  `season_type` 2 game in `load_nba_schedule` (2002-2027) and `load_wnba_schedule` (2002-2026): `STD`,
  `ALLSTAR` or `CC` (the ten Cup finals). Captured 2026-12-12, before the loaders retyped the STD-typed
  exhibitions, so those still read `STD` here.
- `pro_schedule_std_exhibitions.parquet`: the raw `espn_nba_schedules` / `espn_wnba_schedules` release rows
  (`id, season, season_type, type_id, type_abbreviation, date, home_display_name, away_display_name,
  notes_headline`, plus `league`) of the eleven games `schedule_types.STD_TYPED_EXHIBITIONS` retypes, and
  three controls: the NBA 2018 All-Star Game (already `ALLSTAR`), a 2016 franchise game, and a 1997
  playoff game whose home side ESPN names "East All-Stars". Captured 2026-12-13.
- `<lg>_fit.json`: the output of `tools/fit_player_box_expected.py --league <lg> --write` on the
  releases of 2026-11-13: the train / holdout spans, the model coefficients (`coefs`, pasted into
  `EXPECTED_COEFS`), the per-36 gates (`per36_gates`, pasted into `PER36_MIN_N`) with each curve's
  `M`, and the holdout scores of the model against the per-minute baseline.

# College football yards projection fixtures

Two week-9 games of 2026, Georgia against Florida (401856734) and Pittsburgh against Georgia Tech (401858281), and
every earlier game of those four teams. Read by `tests/cfb/test_cfb_yards_projection.py`.

- `schedule_2026`, `player_box_2026`, `ratings_weekly_2026`: rows and columns cut, values unchanged, from the
  `cfb_schedules`, `espn_cfb_player_box` and `cfb_ratings_weekly` releases of `sportsdataverse/sportsdataverse-data`,
  downloaded 2026-12-24. The ratings stop at week 8, the last one a week-9 projection may read.
- `study_teams_2026`, `study_players_2026`: what the script that fitted and tested the method projected for those two
  games from the full 2026 files, on 2026-12-25. That script is separate code from
  `project_cfb_yards`.

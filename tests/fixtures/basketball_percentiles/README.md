# basketball_percentiles fixtures

Real ESPN team box scores and schedules, as released by the SportsDataverse data repos, for
`basketball_team_games()` and `basketball_percentiles()`.

- Source: `sportsdataverse-data` releases `espn_wnba_team_boxscores` / `espn_wnba_schedules`,
  `espn_nba_team_boxscores` / `espn_nba_schedules` and `espn_womens_college_basketball_team_boxscores` /
  `espn_womens_college_basketball_schedules`, the files `load_<league>_team_boxscore()` and
  `load_<league>_schedule()` read. Downloaded 2026-12-22.
- Columns: the box and schedule columns the functions read, nothing else. Before writing, the slice was
  asserted to give the same output as the full files of the same games.

| Files | Rows (box / schedule) | Selection |
|---|---|---|
| `wnba_2026_*` | 708 / 356 | the whole 2026 season |
| `nba_2020_*` | 60 / 30 | games of 2020-02-10 to 2020-02-16, every `ALLSTAR` game and `season_type` 5 |
| `wbb_2007_*` | 928 / 5239 | the whole 2006-07 season; ESPN has box scores for 464 of its games |

What each one is for:

- `wnba_2026`: a complete season with every column recorded. 704 team-games count (the other two games are exhibitions).
- `nba_2020`: 27 of 30 games count. The All-Star Game (401197813), the Rising Stars game (401197814, which
  ESPN types `STD`) and the West play-in game (401236333) do not. Most rebound splits do not add up to the
  total in this season's box, so `orb_pct` and `drb_pct` are null there.
- `wbb_2007`: a season whose box has no turnovers and no blocks at all, and no steals for either team in 228 of 464 games.

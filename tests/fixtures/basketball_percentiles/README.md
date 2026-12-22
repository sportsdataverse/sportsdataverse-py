# basketball_percentiles fixtures

Real ESPN team box scores and schedules, as released by the SportsDataverse data repos, for
`basketball_team_games()` and `basketball_percentiles()`.

- Source: `sportsdataverse-data` releases `espn_wnba_team_boxscores` / `espn_wnba_schedules`,
  `espn_nba_team_boxscores` / `espn_nba_schedules` / `espn_nba_player_boxscores` and `espn_womens_college_basketball_team_boxscores` /
  `espn_womens_college_basketball_schedules`, the files `load_<league>_team_boxscore()` and
  `load_<league>_schedule()` read. Downloaded 2026-12-22.
- Columns: the box and schedule columns the functions read, nothing else. Before writing, the slice was
  asserted to give the same output as the full files of the same games.

| Files | Rows (box / schedule) | Selection |
|---|---|---|
| `wnba_2026_*` | 708 / 356 | the whole 2026 season |
| `nba_2020_*` | 60 / 30 | games of 2020-02-10 to 2020-02-16, every `ALLSTAR` game and `season_type` 5 |
| `nba_2005_*` | 14 / 7 | the seven games of the 2005 Finals (2005-06-09 to 2005-06-23) |
| `nba_2008_*` | 34 / 17 | the 11 regular-season games of 2008-01-08 and 2008-01-09, and the six games of the 2008 Finals |
| `nba_2008_player_rebounds` | 34 | the same games' offensive and defensive rebounds summed over `espn_nba_player_boxscores` |
| `nba_2014_team_box` | 2 | New York at Atlanta, 2013-11-13 (400488989) |
| `wnba_2007_team_box` | 2 | Chicago and New York, 2007-05-20 (270520009) |
| `wbb_2007_*` | 928 / 5239 | the whole 2006-07 season; ESPN has box scores for 464 of its games |

What each one is for:

- `wnba_2026`: a complete season with every column recorded. 704 team-games count (the other two games are exhibitions).
- `nba_2020`: 27 of 30 games count. The All-Star Game (401197813), the Rising Stars game (401197814, which
  ESPN types `STD`) and the West play-in game (401236333) do not. Most totals in this season's
  box also count team rebounds, so offensive plus defensive falls short of `total_rebounds`.
- `nba_2005`: ESPN's 2002-2012 boxes, whose `total_turnovers` is twice `team_turnovers` in every row.
- `nba_2008`: ESPN's 2007-08 regular season files rebounds one column over (team, offensive, and a total that counts
  offensive rebounds twice); the playoffs of the same year are filed right. The player sums are the independent count.
- `nba_2014` and `wnba_2007`: New York's box has as many team turnovers as player turnovers (3 and 3, 2 and 2), so its
  honest total (6, 4) looks like the doubled NBA count of 2002-2012.
- `wbb_2007`: a season whose box has no turnovers and no blocks at all, and no steals for either team in 228 of 464 games.

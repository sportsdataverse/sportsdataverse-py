# basketball_season_stats fixtures

Real plays and ESPN's own box scores for `calculate_<league>_player_stats` and `calculate_<league>_team_stats`.
Captured 2026-12-22 from the `sportsdataverse-data` releases.

| file | rows | what it is |
|---|---|---|
| `pbp_nba.parquet` | 1,986 | `load_nba_pbp([2019, 2025])` rows of five games, cut to the columns the stats read. |
| `pbp_wnba.parquet` | 784 | `load_wnba_pbp([2015])` rows of two games. |
| `pbp_mbb.parquet` | 1,687 | `load_mbb_pbp([2008, 2025])` rows of four games. |
| `pbp_wbb.parquet` | 645 | `load_wbb_pbp([2025])` rows of two games. |
| `box_player.parquet` | 269 | Players with a stat line in `load_<league>_player_boxscore` for those games. |
| `box_team.parquet` | 26 | `load_<league>_team_boxscore` for those games. |

## The games

| league | game | why it is here |
|---|---|---|
| nba | 401071007 Houston at San Antonio, 2018-11-30 | the feed's text does not call long misses threes, so the distance has to |
| nba | 401070747 Denver at Los Angeles Lakers, 2018-10-25 | missed corner threes, told by where on the floor they were taken |
| nba | 401766462 Miami at Atlanta, 2025-04-18 | play-in |
| nba | 401768037 Cleveland at Miami, 2025-04-28 | playoffs |
| nba | 401752957 Team Shaq at Team Chuck, 2025-02-16 | All-Star game, filed as regular season; must be left out |
| wnba | 400610640, 400610642, June 2015 | an older feed |
| mbb | 401706370, 401721246, February 2025 | free throws without a shooter role |
| mbb | 401700188 Liberty at Louisiana Tech, 2025-01-11 | rebounds credited to the team after a missed first free throw |
| mbb | 273140045 Mount St. Mary's at George Washington, 2007-11-10 | no turnovers or blocks in the feed |
| wbb | 401700473, 401700479, January 2025 | |

They were picked because the feed has every play of theirs, so each line must equal the box. Two team fouls do not:
Northern Illinois in 401706370 (31, 30) and Alabama A&M in 401721246 (24, 25).

## Whole seasons

Share of player game lines and of team game lines that equal the box score, in percent (player / team):

| | NBA 2025 | NBA 2012 | WNBA 2025 | WNBA 2015 | MBB 2025 | MBB 2016 | WBB 2025 |
|---|---|---|---|---|---|---|---|
| rows | 28349 / 2642 | 22379 / 2148 | 5896 / 622 | 4476 / 450 | 123971 / 12266 | 110104 / 10780 | 111168 / 10936 |
| points | 99.95 / 99.92 | 99.81 / 99.44 | 99.97 / 100.0 | 99.49 / 99.56 | 99.33 / 97.42 | 99.41 / 98.08 | 99.39 / 98.6 |
| field_goals_made | 99.98 / 99.89 | 99.82 / 99.44 | 99.97 / 100.0 | 99.51 / 99.56 | 99.45 / 97.82 | 99.59 / 98.78 | 99.53 / 98.92 |
| field_goals_attempted | 99.65 / 98.6 | 99.57 / 98.56 | 99.66 / 100.0 | 99.26 / 99.33 | 99.09 / 96.49 | 98.92 / 95.32 | 99.16 / 97.7 |
| three_point_field_goals_made | 100.0 / 100.0 | 99.97 / 99.77 | 99.98 / 100.0 | 99.87 / 99.78 | 99.87 / 99.49 | 99.87 / 99.47 | 99.85 / 99.42 |
| three_point_field_goals_attempted | 99.71 / 97.77 | 99.36 / 94.09 | 99.8 / 99.36 | 99.37 / 97.78 | 99.59 / 98.35 | 99.38 / 96.94 | 99.58 / 98.48 |
| free_throws_made | 99.98 / 99.92 | 99.96 / 99.63 | 99.97 / 100.0 | 99.73 / 100.0 | 99.75 / 98.64 | 99.77 / 99.04 | 99.77 / 99.01 |
| free_throws_attempted | 99.97 / 99.92 | 99.96 / 99.58 | 99.97 / 100.0 | 99.66 / 99.56 | 99.69 / 98.44 | 99.69 / 98.52 | 99.73 / 98.83 |
| offensive_rebounds | 99.79 / 98.56 | 99.87 / 98.93 | 99.95 / 99.84 | 99.58 / 99.11 | 99.72 / 80.42 | 99.52 / 95.13 | 99.73 / 80.5 |
| defensive_rebounds | 99.5 / 99.13 | 99.82 / 98.93 | 99.93 / 100.0 | 99.35 / 98.89 | 99.54 / 87.62 | 99.27 / 94.27 | 99.51 / 87.0 |
| assists | 99.7 / 99.36 | 99.71 / 99.44 | 99.85 / 99.52 | 99.6 / 99.56 | 98.61 / 91.28 | 98.35 / 87.51 | 98.86 / 92.79 |
| steals | 99.62 / 99.17 | 99.79 / 99.12 | 99.88 / 99.84 | 99.33 / 99.56 | 99.77 / 99.21 | 99.62 / 98.4 | 99.71 / 98.8 |
| blocks | 99.78 / 98.45 | 99.87 / 99.3 | 99.95 / 99.68 | 99.51 / 98.22 | 99.78 / 98.96 | 99.75 / 98.71 | 99.86 / 99.31 |
| turnovers | 99.74 / 99.02 | 99.85 / – | 99.76 / 99.52 | 99.26 / 99.33 | 99.7 / 98.45 | 99.47 / 97.31 | 99.58 / 98.2 |
| fouls | 99.91 / 99.21 | 99.72 / 96.88 | 99.85 / 99.2 | 99.49 / 97.78 | 98.61 / 86.34 | 99.46 / 97.62 | 99.24 / 93.23 |
| all of them | 97.72 / 92.32 | 98.03 / – | 99.0 / 97.11 | 97.88 / 93.33 | 95.83 / 55.95 | 95.69 / 75.51 | 97.01 / 63.05 |

- College team rebounds: the feed also credits the team with rebounds after a missed first free throw. They are taken
  out as far as the plays show them; what is left is 2.5% too many offensive rebounds for men in 2025.
- College fouls: recent box scores add the technical fouls, `technical_fouls` here.
- NBA 2012 team turnovers: ESPN's box counts them twice, so there is nothing to compare with.
- Older seasons agree less, because the feed misses plays: points equal the box in 94.26 / 79.07 for the NBA in 2003,
  96.73 / 83.64 for the WNBA in 2004, 97.36 / 96.41 for men's college in 2008 and 98.30 / 96.08 for women's.

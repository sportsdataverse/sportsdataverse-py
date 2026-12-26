# basketball_season_stats fixtures

Real plays and ESPN's own box scores for `calculate_<league>_player_stats` and `calculate_<league>_team_stats`.
Captured 2026-12-22 from the `sportsdataverse-data` releases; the three games marked + were added 2026-12-26.

| file | rows | what it is |
|---|---|---|
| `pbp_nba.parquet` | 4,046 | `load_nba_pbp([2019, 2025, 2026])` rows of nine games, cut to the columns the stats read. |
| `pbp_wnba.parquet` | 1,139 | `load_wnba_pbp([2015])` rows of three games. |
| `pbp_mbb.parquet` | 2,736 | `load_mbb_pbp([2008, 2024, 2025])` rows of seven games, with the running score. |
| `pbp_wbb.parquet` | 645 | `load_wbb_pbp([2025])` rows of two games. |
| `box_player.parquet` | 434 | Players with a stat line in `load_<league>_player_boxscore` for those games. |
| `box_team.parquet` | 42 | `load_<league>_team_boxscore` for those games. |

## The games

| league | game | why it is here |
|---|---|---|
| nba | 401071007 Houston at San Antonio, 2018-11-30 | the feed's text does not call long misses threes, so the distance has to |
| nba | 401070747 Denver at Los Angeles Lakers, 2018-10-25 | missed corner threes, told by where on the floor they were taken |
| nba | 401766462 Miami at Atlanta, 2025-04-18 | play-in |
| nba | 401768037 Cleveland at Miami, 2025-04-28 | playoffs |
| nba | 401752957 Team Shaq at Team Chuck, 2025-02-16 | All-Star game, filed as regular season; must be left out |
| nba | 401705385 Memphis at Cleveland, 2025-02-23 | Tristan Thompson did not play and was called for a technical foul; a double technical foul |
| nba | 401705718 Minnesota at Milwaukee, 2025-04-08 | a double personal foul and a double technical foul on the same two players |
| nba | 401705470 Cleveland at Charlotte, 2025-03-07 | a double technical foul that names one player twice |
| nba | 401810094 Atlanta at Phoenix, 2025-11-16 + | three missed heaves, which the box charges to nobody |
| wnba | 400610640, 400610642, June 2015 | an older feed |
| wnba | 400610803 Los Angeles at Tulsa, 2015-08-28 | a coach's technical foul with an id and no name |
| mbb | 401706370, 401721246, February 2025 | free throws without a shooter role |
| mbb | 401700188 Liberty at Louisiana Tech, 2025-01-11 | rebounds credited to the team after a missed first free throw |
| mbb | 401720664 Paul Quinn at Lamar, 2024-11-04 | Stephen Cruz has an id and no name in the plays, and is missing from ESPN's box |
| mbb | 273140045 Mount St. Mary's at George Washington, 2007-11-10 | no turnovers or blocks in the feed |
| mbb | 401573407 Eastern Washington at Idaho State, 2024-01-20 + | a three by Ethan Price that put two on the score; the box has a two |
| mbb | 401602633 La Verne at Cal Poly, 2023-11-06 + | the same by Joel Armotrading |
| wbb | 401700473, 401700479, January 2025 | |

They were picked because the feed has every play of theirs, so each line must equal the box. Two team fouls do not:
Northern Illinois in 401706370 (31, 30) and Alabama A&M in 401721246 (24, 25).

## Whole seasons

Share of player game lines and of team game lines that equal the box score, in percent (player / team):

| | NBA 2025 | NBA 2012 | WNBA 2025 | WNBA 2015 | MBB 2025 | MBB 2016 | WBB 2025 |
|---|---|---|---|---|---|---|---|
| rows | 28349 / 2642 | 22379 / 2148 | 5894 / 622 | 4472 / 450 | 123971 / 12266 | 110104 / 10780 | 111168 / 10936 |
| points | 99.95 / 99.92 | 99.81 / 99.44 | 100.0 / 100.0 | 99.55 / 99.56 | 99.33 / 97.42 | 99.41 / 98.08 | 99.39 / 98.6 |
| field_goals_made | 99.98 / 99.89 | 99.82 / 99.44 | 100.0 / 100.0 | 99.58 / 99.56 | 99.45 / 97.82 | 99.59 / 98.78 | 99.53 / 98.92 |
| field_goals_attempted | 99.65 / 98.6 | 99.57 / 98.56 | 99.69 / 100.0 | 99.35 / 99.33 | 99.09 / 96.49 | 98.92 / 95.32 | 99.16 / 97.7 |
| three_point_field_goals_made | 100.0 / 100.0 | 99.97 / 99.77 | 100.0 / 100.0 | 99.89 / 99.78 | 99.87 / 99.49 | 99.87 / 99.47 | 99.85 / 99.42 |
| three_point_field_goals_attempted | 99.71 / 97.77 | 99.36 / 94.09 | 99.83 / 99.36 | 99.44 / 97.78 | 99.59 / 98.35 | 99.38 / 96.94 | 99.58 / 98.48 |
| free_throws_made | 99.98 / 99.92 | 99.96 / 99.63 | 100.0 / 100.0 | 99.78 / 100.0 | 99.75 / 98.64 | 99.77 / 99.04 | 99.77 / 99.01 |
| free_throws_attempted | 99.97 / 99.92 | 99.96 / 99.58 | 100.0 / 100.0 | 99.71 / 99.56 | 99.69 / 98.44 | 99.69 / 98.52 | 99.73 / 98.83 |
| offensive_rebounds | 99.79 / 98.56 | 99.87 / 98.93 | 99.98 / 99.84 | 99.62 / 99.11 | 99.72 / 80.42 | 99.52 / 95.13 | 99.73 / 80.5 |
| defensive_rebounds | 99.5 / 99.13 | 99.82 / 98.93 | 99.97 / 100.0 | 99.44 / 98.89 | 99.54 / 87.62 | 99.27 / 94.27 | 99.51 / 87.0 |
| assists | 99.7 / 99.36 | 99.71 / 99.44 | 99.88 / 99.52 | 99.64 / 99.56 | 98.61 / 91.28 | 98.35 / 87.51 | 98.86 / 92.79 |
| steals | 99.62 / 99.17 | 99.79 / 99.12 | 99.92 / 99.84 | 99.35 / 99.56 | 99.77 / 99.21 | 99.62 / 98.4 | 99.71 / 98.8 |
| blocks | 99.78 / 98.45 | 99.87 / 99.3 | 99.97 / 99.68 | 99.51 / 98.22 | 99.78 / 98.96 | 99.75 / 98.71 | 99.86 / 99.31 |
| turnovers | 99.74 / 99.02 | 99.85 / – | 99.8 / 99.52 | 99.31 / 99.33 | 99.7 / 98.45 | 99.47 / 97.31 | 99.58 / 98.2 |
| fouls | 99.97 / 99.77 | 99.84 / 98.14 | 99.93 / 99.68 | 99.6 / 98.44 | 98.61 / 86.34 | 99.46 / 97.62 | 99.24 / 93.23 |
| all of them | 97.78 / 92.88 | 98.15 / – | 99.08 / 97.59 | 98.03 / 94.0 | 95.83 / 55.95 | 95.69 / 75.51 | 97.01 / 63.05 |

- College team rebounds: the feed also credits the team with rebounds after a missed first free throw. They are taken
  out as far as the plays show them; what is left is 2.5% too many offensive rebounds for men in 2025.
- College fouls: recent box scores add the technical fouls, `technical_fouls` here.
- NBA 2012 team turnovers: ESPN's box counts them twice, so there is nothing to compare with.
- Older seasons agree less, because the feed misses plays: points equal the box in 94.26 / 79.07 for the NBA in 2003,
  96.73 / 83.64 for the WNBA in 2004, 97.36 / 96.41 for men's college in 2008 and 98.30 / 96.08 for women's.
- Double fouls: one row names both players, 604 of them in the seven NBA and WNBA seasons read. Crediting the second
  player and team made 128 of the 136 changed player lines equal the box. The WNBA's box leaves the second personal
  foul out through 2007 (0 of 13 in 2004) and counts it from 2009.
- Technical fouls: in 12 league seasons (2003 to 2025) the plays never name a coach on one (161 of them) and name the
  player on 9,688 of 9,751. A player who sat out gets a game row for one, which is not a game played.

## Heaves and threes that scored two (2026-12-26)

Team game lines that equal the box score before and after both rules, whole seasons:

| | team games | field goals attempted | threes made | threes attempted |
|---|---|---|---|---|
| NBA 2025-26 | 2,642 | 1,642 to 2,595 | unchanged | 1,644 to 2,594 |
| NBA 2026-27, to 2026-12-25 | 916 | 550 to 890 | unchanged | 541 to 886 |
| MBB 2024 | 12,302 | unchanged | 12,248 to 12,276 | 12,081 to 12,108 |

All 1,159 heaves of NBA 2025-26 were missed, and ESPN's player and team boxes both leave them out. NBA 2025-26 loses 7
and 6 lines that a heave had made equal by chance.

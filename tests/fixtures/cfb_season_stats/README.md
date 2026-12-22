# cfb_season_stats fixtures

Real plays and real reference output for `clean_cfb_pbp`, `calculate_cfb_player_stats` and
`calculate_cfb_team_stats`. Captured 2026-12-22.

| file | rows | what it is |
|---|---|---|
| `clean_plays.parquet` | 3,043 | `load_cfb_pbp_r` plays (release `cfbfastR_cfb_pbp`) of 14 games, with the columns `clean_cfb_pbp` reads and the feed's own `orig_play_type`. `rid` is the season and the row number in that season's file. |
| `clean_expected.parquet` | 3,043 | The same plays after cfbfastR 3.1.0 (`a20360c`) ran its own `.pbp_clean_pbp_dat()`, game by game, then `.pbp_erase_no_play_snap()`. R wrote every value. |
| `pbp_espn.parquet` | 506 | `load_cfb_pbp([2023])` rows (release `espn_cfb_pbp`) of the first three games below, cut to the columns the stats read. |
| `pbp_cfbfastr.parquet` | 701 | `load_cfb_pbp_r([2023])` rows (release `cfbfastR_cfb_pbp`) of all four games, cut to the columns the cleaner and the stats read. |
| `box_player.parquet` | 115 | Passing, rushing and receiving rows of `load_cfb_player_box([2023])` for the four games: ESPN's published box score. |
| `box_team.parquet` | 8 | `load_cfb_team_box([2023])` for the four games. |
| `pbp_jersey_numbers.parquet` | 184 | `load_cfb_pbp_r([2025])` rows of game 401762492 (Charlotte, North Texas), whose feed writes "#17 D.Mestemaker". |
| `box_jersey_numbers.parquet` | 28 | Passing, rushing and receiving rows of `load_cfb_player_box([2025])` for that game. |
| `pbp_bowl_2014.parquet` | 152 | `load_cfb_pbp_r([2014])` rows of game 400610223 (Texas Bowl), which has no `season_type`. |
| `pbp_2020.parquet` | 695 | `load_cfb_pbp([2020])` rows of 401279078 (New Mexico State, Dixie State; the one `spring_regular` game), 401274137 (Senior Bowl, `offseason`), and 401207156 and 401207174 (Florida Atlantic, whose Willie Taggart Jr. is "Willie Taggart" in the first). |

## The 14 cleaning games

Picked one after another, each adding the most combinations of play types and flags not yet covered:
401761641, 401767109, 401767652, 401752946, 401767377, 401767277, 401767348 (2025); 400944993 (2017); 401282185,
401282101 (2021); 400547675, 400548234, 400548066 (2014); 401540144 (2023).

Outside the test suite, `clean_cfb_pbp` was compared with cfbfastR's output on all plays of six seasons (2014, 2017,
2018, 2021, 2023, 2025): 1,188,099 plays, 66 columns, no difference.

## The four box-score games

401539479 (Texas, Oklahoma State), 401520319 (LSU, Auburn), 401551789 (Michigan, Washington; postseason) and
401532401 (Fordham, Buffalo; a feed that writes initials, "J.Smith").

The first three were picked because the feed has every play of theirs, so each player's line must equal the box. That
is not typical: some feeds miss plays, and some name an interception's returner but not its passer. Over a whole
season, this is the share of player game lines that equal the box, with the season totals (box, then ours) for
`load_cfb_pbp`. "cfbfastR" is `load_cfb_pbp_r`, cleaned.

| | 2023 | 2023 cfbfastR | 2025 | 2025 cfbfastR |
|---|---|---|---|---|
| completions | 84.8% (33,988; 33,516) | 83.5% | 87.6% (35,969; 35,880) | 82.1% |
| pass attempts | 74.6% (55,470; 54,164) | 72.3% | 77.1% (57,941; 58,003) | 70.6% |
| passing yards | 76.1% (407,062; 403,125) | 74.5% | 79.3% (418,230; 420,130) | 73.9% |
| passing touchdowns | 99.1% (2,890; 2,870) | 98.3% | 99.5% (2,859; 2,860) | 96.2% |
| interceptions thrown | 93.8% (1,506; 1,356) | 91.7% | 96.2% (1,476; 1,417) | 93.0% |
| carries, sacks included | 87.6% (63,354; 62,245) | 86.4% | 88.8% (67,526; 67,822) | 87.5% |
| rushing yards, sacks included | 77.6% (278,435; 282,467) | 76.8% | 88.4% (299,105; 298,603) | 86.6% |
| receptions | 94.8% (33,959; 33,401) | 94.0% | 96.3% (35,972; 35,834) | 93.9% |
| receiving yards | 91.9% (406,742; 402,134) | 90.9% | 93.0% (418,254; 419,832) | 90.5% |

Regenerate with the loaders named above; the R output needs cfbfastR's source tree at the commit named above.

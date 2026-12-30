# Teams with no schedule link to the rest (2014 men's, 2020 women's)

Real rows of the published ESPN releases, read on 2026-12-30 with sportsdataverse-py `65fad8b8` (`load_mbb_schedule`,
`load_mbb_team_boxscore` and their `wbb` twins), cut to one conference plus the season's unlinked games and to the
columns the ratings need. Values and dtypes are unchanged.

| file | rows | what |
|---|---|---|
| `schedule_mens_2014.parquet` | 120 | the Big Ten's games against each other, and 400517754 Rochester Crossroads at Grinnell |
| `team_box_mens_2014.parquet` | 240 | their team boxes |
| `schedule_womens_2020.parquet` | 96 | the MEAC's games against each other, and 401180127 / 401180128 at Savannah State |
| `team_box_womens_2020.parquet` | 192 | their team boxes |
| `prior_womens_2020.parquet` | 13 | `load_preseason_prior(2020, ...)` for the teams above |

In the full seasons no chain of games links Grinnell and Rochester (men's), or Savannah State, Carver and Morris
(women's), to the other 626 and 547 teams.

Used by `tests/mbb/test_mbb_unlinked_teams.py`.

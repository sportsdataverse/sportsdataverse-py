# Daily college rating fixtures

Real rows from the published men's stats.ncaa.org releases on `sportsdataverse-data`, captured 2027-01-01 by
`tools/models/cbb_daily_rating/capture_fixtures.py`. Read by `tests/tools/test_cbb_daily_rating.py`, together with
`tests/fixtures/cbb_blended_rating/` and `tests/fixtures/cbb_rating_remodel/`: the same ten Big East teams' games
against each other, 2018 to 2020.

| File | Rows from | What it holds |
|---|---|---|
| `made_{season}.parquet` | `ncaa_mbb_player_box` | made shots at the rim, from mid-range and at the line, for every row of the other folder's box scores |
| `people.parquet` | `ncaa_mbb_team_rosters` | class, height, games, school and one id across seasons (`link_player_careers` on every roster from 2010 to 2027, these teams' players kept) |

In every season rim, mid-range and three-point makes add up to the box score's field goals. Free throws ("at the line")
are counted apart.

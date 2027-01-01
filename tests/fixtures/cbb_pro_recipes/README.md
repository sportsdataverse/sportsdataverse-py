# College pro-recipe rating fixtures

Real rows from the published men's stats.ncaa.org releases on `sportsdataverse-data`, captured 2027-01-01 (after the
possession recount of that day) by `tools/models/cbb_pro_recipes/capture_fixtures.py`. Read by
`tests/tools/test_cbb_pro_recipes.py`, together with the boxes and schedules in `tests/fixtures/cbb_blended_rating`.

| File | Rows from | What it holds |
|---|---|---|
| `possessions_{season}.parquet` | `ncaa_mbb_possessions` | 2018 to 2020, the ten Big East teams' games against each other, with the score |
| `pbp_{season}.parquet` | `ncaa_mbb_pbp` | the same games, the columns the build reads |
| `team_rosters_{season}.parquet` | `ncaa_mbb_team_rosters` | the same teams, with positions |

# Remodeled college rating fixtures

Real rows from the published men's stats.ncaa.org releases on `sportsdataverse-data`, captured 2027-01-01 by
`tools/models/cbb_rating_remodel/capture_fixtures.py`. Read by `tests/tools/test_cbb_rating_remodel.py`, together with
the box scores, schedules and rosters in `tests/fixtures/cbb_blended_rating/`: the same ten Big East teams' games
against each other, 2018 to 2020.

| File | Rows from | What it holds |
|---|---|---|
| `possessions_{season}.parquet` | `ncaa_mbb_possessions` | as in the other folder, plus each possession's number, which ties a shot to its lineups |
| `pbp_{season}.parquet` | `ncaa_mbb_pbp` | every three-point attempt: possession, shooter, made or missed |
| `neutral.parquet` | `espn_mens_college_basketball_schedules` | one row per game: was it on a neutral court |
| `careers.parquet` | `ncaa_mbb_team_rosters` | one id per player across seasons (`link_player_careers` on every roster from 2010 to 2027, these teams' players kept) |

The 2018 possessions hold one game more than the other folder's (99 against 98): it was added to the release since.
These are the possessions before the January 2027 recount.

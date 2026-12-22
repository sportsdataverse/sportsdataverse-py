# Inputs and coverage of the `cfb_ratings` range study

Written by `python -m tools.validation.cfb_ratings_conformal --data <cache> --write` on 2026-12-22 from the public
`sportsdataverse-data` releases `cfb_ratings`, `cfb_ratings_weekly` and `cfb_schedules`, 2014-2025. Nothing is synthetic.

| File | Rows | What it is |
|---|---:|---|
| `cfb_games.parquet` | 7,601 | One row per completed regular-season FBS v FBS game with both teams rated: rating gap (`diff`) from the last weekly snapshot before the game, home `margin`, games played by the team with fewer, and its `bucket` |
| `cfb_ratings_moves.parquet` | 23,007 | One row per team and weekly snapshot: `resid` = the published season-end `adj_net` minus the snapshot's |
| `cfb_ratings_coverage.csv` | 110 | Coverage and median half-width by method, level, season and bucket |

Read by `tests/test_validation_cfb_ratings_conformal.py`.

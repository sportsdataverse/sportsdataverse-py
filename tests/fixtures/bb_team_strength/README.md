<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [BB-D19 team-strength corpus](#bb-d19-team-strength-corpus)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# BB-D19 team-strength corpus

Real captures for `tests/mbb/test_mbb_team_strength.py`, downloaded from the sportsdataverse-data
releases on 2026-11-03 (zstd level 19). Nothing is synthetic or edited: rows are only filtered and
columns only dropped. The NBA/WNBA tests and the college possessions reuse BB-D3's
`../bb_team_season_rates` corpus (README there).

| File | Rows | Release asset | Kept |
|---|---:|---|---|
| `mbb_schedule_2025.parquet` / `wbb_schedule_2025.parquet` | 419 / 401 | `espn_{mens,womens}_college_basketball_schedules/{mbb,wbb}_schedule_2025` | Every ESPN game with one of the 18 Big Ten teams (plus the `game_id`s of `../bb_team_season_rates/{mbb,wbb}_schedule_2025.parquet`, all of which are such games), with the final score. The women's file has 4 games more than BB-D3's: Big Ten games ESPN carries that no NCAA possession row links to. Cols: `game_id, season, neutral_site, home_id, away_id, home_score, away_score, status_type_completed`. |
| `mbb_ratings_2025.parquet` / `wbb_ratings_2025.parquet` | 183 / 188 | `mbb_ratings/mbb_ratings_2025`, `wbb_ratings/wbb_ratings_2025` | Every team in those schedule rows or in BB-D3's possession fixture. All columns. |
| `mbb_teams_2024.parquet` / `wbb_teams_2024.parquet` | 168 / 185 | `espn_{mens,womens}_college_basketball_schedules/{mbb,wbb}_schedule_2024`, through `college_teams(normalize_college_schedule(...))` (2026-12-03) | Derived, not a raw capture: the Division I teams and conferences of the 2024 season as `college_teams` assigns them, kept for every team in BB-D3's 2024 possession fixture (all of them matched). Cols: `season, team_id, team, conference_id, conference`. The last-season prior's conference targets; the trimmed schedule fixtures carry no conference columns. |

`ridge_prior_mbb.json` / `ridge_prior_wbb.json` are not captures: they are the committed `--out` of
`tools/fit_college_ridge_prior.py` (refit 2026-12-03 with the conference target; train 2022-2023,
holdout 2024-2026), which `test_the_prior_constants_are_the_committed_fit` pins `COLLEGE_RIDGE_PRIOR_*` to.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WNBA current impact corpus (NM-0407)](#wnba-current-impact-corpus-nm-0407)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WNBA current impact corpus (NM-0407)

Real WNBA data for `tests/wnba/test_wnba_current_impact.py` and `tests/tools/test_fit_wnba_current_impact.py`.
Nothing is synthetic or edited: rows are only filtered and columns only dropped. Parquet files are zstd
level 19. Seasons are calendar years. Player and team ids are Int64; `game_id` is a zero-padded string
(`1021500001`).

Inputs read on 2026-12-12 (`meta.json` has the shas): the wehoop-wnba-stats-data possessions
(`wnba_stats/possessions/parquet`), the wehoop-wnba-stats-raw store (`leaguegamelog/{yr}/regular-season{,_p}.json`
for box lines and game dates) and the WNBA box prior run in `tests/fixtures/wnba_box_prior_v2`, all through
`tools/fit_current_impact.py inputs --league wnba`. The `fit` / `gate` / `report` stages ran from this PR's
branch code. `fit.json` used the NBA run's Nelder-Mead start and x1.65 simplex and stopped at its
80-evaluation cap. The tuned baselines' grid was extended down (671, 1,341) after the first gate run picked
the bottom of the original grid (2,683); with the extended grid both picks are still 2,683, now inside it,
and every other number is unchanged.

| File | Rows | What |
|---|---:|---|
| `wnba_poss_2015_slice.parquet` | 4,280 | `poss_2015.parquet` of `inputs`: the 2015 regular-season possessions before June 19 (28 games). Cols: `game_id, game_date, season, points, offense_team_id, defense_team_id, off_player_1..5, def_player_1..5`. |
| `wnba_window_priors_2015_slice.parquet` | 522 | The `window` priors of `inputs` at 2015-06-05 (opening night: last season's box lines), -06-12 and -06-19. Cols: `player_id, prior_date, o_prior, d_prior`. |
| `gate.parquet` | see `report.json` | `gate`: one row per season 2007-2026, evaluation date and method, with the 28-day forward `sse`, `n` (possessions) and the `fingerprint` of what it was scored with. |
| `report.json` | | `report`: pooled MSE per method, margins against the season-to-date rating with season-cluster bootstrap SE, ablations, margins by days into the season, `gate_pass`. |
| `fit.json` | | `fit`: the fitted SDs, the objective and the Nelder-Mead trace. |
| `baseline_fit.json` | | `gate`: the tuned baselines' 2007-2013 forward MSE per penalty and the pick. |
| `partition.json` | | The split: filter start, fit, tuning and gate seasons, and every scored evaluation date. The split is by season and date, so this is the whole partition (no per-game file is needed). |
| `meta.json` | | Input repo shas, the sha256 of each stage input (`poss_{yr}`, `priors_{yr}`) and of each committed file here. |

Regenerate (local inputs; nothing reaches the Data API), after the box prior run (`OUT_D38`):

```sh
uv run --frozen python tools/fit_current_impact.py inputs OUT --league wnba --d38 OUT_D38 --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_current_impact.py fit OUT --league wnba
uv run --frozen python tools/fit_current_impact.py gate OUT --league wnba
uv run --frozen python tools/fit_current_impact.py report OUT --league wnba
```

Two notes on provenance. `fit.json` predates the `league` field (review round 1 added it): its `league`
record was added by hand on 2026-12-13, nothing else in it changed, and `report` now refuses a `fit.json`
that names no league or another one; `test_constants_cite_the_fit` pins the fitted values to the WNBA
constants. The inputs, fit and gate ran from the working tree that was committed as `92359d41c31`
(`meta.json` `code`); `report` re-ran after round 1. `meta.json` `noise_var_by_season` holds the per-season
points variances behind the a priori first-season noise.

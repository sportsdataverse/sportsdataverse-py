<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nfl_player_war fixtures](#nfl_player_war-fixtures)
  - [Oracle](#oracle)
  - [Known gaps](#known-gaps)
  - [Data provenance](#data-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nfl_player_war fixtures

Captured 2026-12-12. Used by `tests/nfl/test_nfl_player_war.py`.

| file | what | made by |
|---|---|---|
| `model_pbp_2017_w01_06.parquet` | SDV `nfl_model_pbp` 2017, regular season weeks 1-6, pass and run rows, the 32 columns in `PBP_COLUMNS` (11,418 rows) | `record_fixture.py` |
| `rosters_2017.parquet` | `season` (Int64), `gsis_id` (String), `position` (String) from the nflverse 2017 roster (`load_nfl_rosters`), 3,082 rows, one per player (the first listed), every position | `record_fixture.py` |
| `golden_nflwar_2017_w01_06.csv` | nflWAR's own WPA-based, `qb_perc` output on the parquet above: 450 players | `record_golden.R` |
| `golden_nflwar_2017_w01_06_models.csv` | the four lmer fits behind it: each random-effect SD, the residual SD, nobs and the REML criterion | `record_golden.R` |

## Oracle

The golden files are produced by the R package itself, not a re-implementation:
[ryurko/nflWAR](https://github.com/ryurko/nflWAR) at commit `3bbaad6`, R 4.6.1, dplyr 1.2.1, lme4 2.0.6.
`record_golden.R` sources nflWAR's `model_functions.R`, `replacement_level_functions.R`,
`war_functions.R` and `prepare_model_data` unchanged, with two shims:

- dplyr 1.2 removed `filter_` and `arrange_`, which nflWAR's replacement-level helpers call. The shims
  re-express the same filters and sorts with the current verbs, `slice((depth x 32 + 1):n())` included;
  the logic is unchanged.
- The input columns are mapped from SDV / nflfastR names to the nflscrapR names nflWAR expects
  (`PlayType` from `play_type` and `sack`, `Shotgun_Ind` / `No_Huddle_Ind` from the flags, ids as
  `Player_ID_Name`). Two-point tries and the postseason are dropped before the call, as nflWAR does.
  The roster is cut to the offensive skill positions (QB, RB, FB, WR, TE), as nflWAR's rosters were.

Regenerate:

```sh
uv run python tests/nfl/fixtures/nfl_player_war/record_fixture.py <path to model_pbp_2017.parquet>
Rscript tests/nfl/fixtures/nfl_player_war/record_golden.R <path to an nflWAR checkout> tests/nfl/fixtures/nfl_player_war
```

## Known gaps

- Ids are GSIS strings on both sides; nflWAR's `Player_ID_Name` is built as the id alone here.
- The play-by-play holds only pass and run rows, so the resampling tests cannot see punt or kick
  drives, and no replacement-depth edge (`n <= depth x 32`) occurs in the golden; that edge is pinned by
  a synthetic test.
- The first six weeks give singular lmer fits (a zero SD) in several models, as full seasons often do.

## Data provenance

The play-by-play is SDV's own `nfl_model_pbp` release; the positions are nflverse rosters. No PFF or
Pro Football Reference data. nflWAR's published 2009-2017 estimates are not committed here (that
repository carries no license); the validation against them downloads them at run time.

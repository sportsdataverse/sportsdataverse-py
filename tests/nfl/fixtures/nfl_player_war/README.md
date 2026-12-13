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
| `model_pbp_2017_w01_06.parquet` | SDV `nfl_model_pbp` 2017, regular season weeks 1-6, pass and run rows, the 32 columns in `PBP_COLUMNS` (11,418 rows) | `record_fixture.py 2017 6` |
| `model_pbp_2015.parquet` | the same for the whole 2015 regular season (32,589 rows) | `record_fixture.py 2015` |
| `rosters_2017.parquet`, `rosters_2015.parquet` | `season` (Int64), `gsis_id` (String), `position` (String) from the nflverse season roster (`load_nfl_rosters`), one row per player (the first listed), every position: 3,082 and 2,064 rows | `record_fixture.py` |
| `golden_nflwar_<tag>.csv` | nflWAR's own WPA-based, `qb_perc` output: `2017_w01_06` (450 players), `2017_w01_02` (weeks 1-2 of the same parquet, 362), `2017_w01_01` (week 1, 288), `2015` (555) | `record_golden.R` |
| `golden_nflwar_<tag>_models.csv` | the four lmer fits behind each: every random-effect SD, the residual SD, nobs and the REML criterion | `record_golden.R` |

Why these cases: in the part seasons lme4 sets some player SDs to exactly 0, so those intercepts are 0 on
both sides and test nothing. All of 2015 fits with every SD positive (2012 and 2014 do too; 2009-2011,
2013, 2016 and 2017 each have a zero SD), so every position and component carries a value there. Week 1
has no more targeted RBs, WRs or TEs, nor RB rushers, than their replacement depths: the case where the
port and nflWAR differ by design.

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

Regenerate (`<nflWAR>` is a checkout at `3bbaad6`, `<dir>` this folder):

```sh
uv run python tests/nfl/fixtures/nfl_player_war/record_fixture.py 2017 6
uv run python tests/nfl/fixtures/nfl_player_war/record_fixture.py 2015
Rscript tests/nfl/fixtures/nfl_player_war/record_golden.R <nflWAR> <dir>
Rscript tests/nfl/fixtures/nfl_player_war/record_golden.R <nflWAR> <dir> 2017_w01_06 2
Rscript tests/nfl/fixtures/nfl_player_war/record_golden.R <nflWAR> <dir> 2017_w01_06 1
Rscript tests/nfl/fixtures/nfl_player_war/record_golden.R <nflWAR> <dir> 2015
```

Re-running the first golden on 2026-12-12 reproduced the committed file byte for byte (line endings aside).

## Known gaps

- Ids are GSIS strings on both sides; nflWAR's `Player_ID_Name` is built as the id alone here.
- The play-by-play holds only pass and run rows, so the resampling tests cannot see punt or kick
  drives.
- The first six weeks give singular lmer fits (a zero SD) in several models, as full seasons often do;
  the 2015 golden is the one with every SD positive.

## Data provenance

The play-by-play is SDV's own `nfl_model_pbp` release; the positions are nflverse rosters. No PFF or
Pro Football Reference data. nflWAR's published 2009-2017 estimates are not committed here (that
repository carries no license); the validation against them downloads them at run time.

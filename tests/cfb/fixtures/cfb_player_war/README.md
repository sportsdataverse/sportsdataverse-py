<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfb_player_war fixtures](#cfb_player_war-fixtures)
  - [Oracle](#oracle)
  - [Known gaps](#known-gaps)
  - [Data provenance](#data-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfb_player_war fixtures

Captured 2026-12-13. Used by `tests/cfb/test_cfb_player_war.py`.

| file | what | made by |
|---|---|---|
| `pbp_2024_w01_04.parquet` | ESPN CFB play-by-play 2024, regular-season weeks 1-4, every row of the 96 games with an SEC or Big Ten home team (15,834 rows, 55 columns) | `record_fixture.py 2024 4` |
| `pbp_2026_w01_04.parquet` | the same for 2026 (100 games, 17,168 rows, 55 columns) | `record_fixture.py 2026 4` |
| `pbp_2008_w01_04.parquet` | the same for 2008 (58 games, 9,739 rows, 54 columns: the asset has no `fixed_drive`) | `record_fixture.py 2008 4` |
| `pbp_2004_w01_02.parquet` | the same for 2004, weeks 1-2 (18 games, 3,215 rows, 54 columns) | `record_fixture.py 2004 2` |
| `rosters_<season>.parquet` | `season`, `athlete_id` (Int64), `position_abbreviation` from `load_cfb_rosters`, every listing of each player in that pbp: 1,374 / 1,517 / 867 / 378 rows | `record_fixture.py` |
| `schedule_<season>.parquet` | those games' `load_cfb_schedule` rows: ids, week, season type, `home_division` / `away_division`, `home_conference`, `neutral_site` | `record_fixture.py` |
| `golden_lme4_<tag>_models.csv` | every REML fit `cfb_player_war` makes on the fixture (3 in 2024, 4 in 2026, 2 in 2008), refit by `lmer`: each random-effect SD (`g0` passer or rusher, then the other factors in the order the fitter gets them), the residual SD, nobs and the REML criterion | `dump_frames.py`, then `record_golden.R` |
| `golden_lme4_<tag>_ranef.csv` | the same fits' conditional modes (`ranef`): `fit`, `group` (`g0`..), `level` (the fitter's integer code) and `value` | `record_golden.R` |
| `frame_2026_all_w01_04_air.parquet` | one model frame above 1,500 levels: the 2026 weeks 1-4 air model over every FBS offense (15,909 plays, 10 fixed-effect columns, 1,688 levels: passers, receivers, defenses), as `dump_frames.py` writes it (`y`, `x0..`, `g0..`) | `dump_frames.py 2026_all_w01_04`, fit 0 |
| `golden_lme4_2026_all_w01_04_air_*.csv` | that frame refit by `lmer` (q 1,688; lme4 1.1 s, the Python fitter about 25 s on this box) | `record_golden.R` |

The pbp keeps the columns in `cfb_player_war.PBP_COLUMNS` (the naive WP features included) plus
`fixed_drive`, `pass` and `penalty_declined`, in the release's row order. `game_play_number`, which orders
the chained WPA, was added on 2026-12-13 from the same cached release assets, matched row by row (game id,
`type.text`, EPA, down, passer and naive WP all equal on every row). `end.TimeSecsRem` and `end.adj_TimeSecsRem` (a touchdown's
clock before its try) were added the same way on 2026-12-13.

Why these cases: 2024 is a `pass` season (air yards on 0% of completions), 2026 a `split` season (98.4%),
2008 a `qb` season (rosters list every player as `-`). 2026's four fits have every SD positive, so the
interception test runs there; 2024's passer SD is 0 in the four-week pass model. 2004 weeks 1-2 hold the
penalty guard: that feed has no `penalty_no_play` or `penalty_declined` rows, and its 2004 `Penalty` rows
are all non-scrimmage.

## Oracle

No R cfbWAR exists, so the oracle is lme4 itself on the port's own model frames: `dump_frames.py` writes
each fit's response, fixed-effect design and grouping codes, and `record_golden.R` fits
`y ~ 0 + x0 + ... + (1 | g0) + ...` with `lme4::lmer(REML = TRUE)` (R 4.6.1, lme4 2.0.6) and records its
SDs, REML criterion and every level's conditional mode. This checks the fitter on the CFB frames, not the
frames themselves; the other tests pin those. Measured over the 10 fits: max per-level gap 9.2e-7 (2026 fixture, fit 1; regenerated 2026-12-13 after the touchdown and replacement-depth changes moved the frames).

Regenerate (`<frames>` any scratch folder):

```sh
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2024 4
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2026 4
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2008 4
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2004 2
uv run python tests/cfb/fixtures/cfb_player_war/dump_frames.py 2024_w01_04 <frames>   # and 2026_w01_04, 2008_w01_04
Rscript tests/cfb/fixtures/cfb_player_war/record_golden.R <frames> tests/cfb/fixtures/cfb_player_war 2024_w01_04
# the large frame: every FBS game of 2026 weeks 1-4 (load_cfb_pbp); fit 0 is the air model
uv run python tests/cfb/fixtures/cfb_player_war/dump_frames.py 2026_all_w01_04 <frames>
cp <frames>/2026_all_w01_04_fit0.parquet tests/cfb/fixtures/cfb_player_war/frame_2026_all_w01_04_air.parquet
cp <frames>/2026_all_w01_04_fit0.csv <frames2>/2026_all_w01_04_air_fit0.csv
Rscript tests/cfb/fixtures/cfb_player_war/record_golden.R <frames2> tests/cfb/fixtures/cfb_player_war 2026_all_w01_04_air
```

`--data-dir <dir>` makes `record_fixture.py` read a downloaded release asset
(`espn_cfb_pbp_play_by_play_<season>.parquet`) instead of `load_cfb_pbp`; it still loads the schedule and
rosters.

## Known gaps

- The pipeline fixtures stay at two conferences (the largest fit: 949 levels, 2026 air); the separate
  frame fixture checks lme4 parity at 1,688 levels. A full 2026 season's air model holds 1,739.
- Several part-season SDs are 0 on both sides (2024 passers, 2024 rush teams and rushers), so those
  intercepts test nothing; 2026 has every SD positive.

## Data provenance

The play-by-play is SDV's own ESPN CFB release (`sportsdataverse-data`, tag `espn_cfb_pbp`); rosters and
schedules are SDV's ESPN releases. No PFF or Sports Reference data.

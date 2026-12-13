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
| `pbp_2024_w01_04.parquet` | ESPN CFB play-by-play 2024, regular-season weeks 1-4, every row of the 96 games with an SEC or Big Ten home team (15,834 rows, 52 columns) | `record_fixture.py 2024 4` |
| `pbp_2026_w01_04.parquet` | the same for 2026 (100 games, 17,168 rows, 52 columns) | `record_fixture.py 2026 4` |
| `pbp_2008_w01_04.parquet` | the same for 2008 (58 games, 9,739 rows, 51 columns: the asset has no `fixed_drive`) | `record_fixture.py 2008 4` |
| `pbp_2004_w01_02.parquet` | the same for 2004, weeks 1-2 (18 games, 3,215 rows, 51 columns) | `record_fixture.py 2004 2` |
| `rosters_<season>.parquet` | `season`, `athlete_id` (Int64), `position_abbreviation` from `load_cfb_rosters`, every listing of each player in that pbp: 1,374 / 1,517 / 867 / 378 rows | `record_fixture.py` |
| `schedule_<season>.parquet` | those games' `load_cfb_schedule` rows: ids, week, season type, `home_division` / `away_division`, `home_conference`, `neutral_site` | `record_fixture.py` |
| `golden_lme4_<tag>_models.csv` | every REML fit `cfb_player_war` makes on the fixture (3 in 2024, 4 in 2026, 2 in 2008), refit by `lmer`: each random-effect SD (`g0` passer or rusher, then the other factors in the order the fitter gets them), the residual SD, nobs and the REML criterion | `dump_frames.py`, then `record_golden.R` |

The pbp keeps the columns in `cfb_player_war.PBP_COLUMNS` (the naive WP features included) plus
`fixed_drive`, `pass` and `penalty_declined`, in the release's row order (the chained WPA follows it).

Why these cases: 2024 is a `pass` season (air yards on 0% of completions), 2026 a `split` season (98.4%),
2008 a `qb` season (rosters list every player as `-`). 2026's four fits have every SD positive, so the
interception test runs there; 2024's passer SD is 0 in the four-week pass model. 2004 weeks 1-2 hold the
penalty guard: that feed has no `penalty_no_play` or `penalty_declined` rows, and its 2004 `Penalty` rows
are all non-scrimmage.

## Oracle

No R cfbWAR exists, so the oracle is lme4 itself on the port's own model frames: `dump_frames.py` writes
each fit's response, fixed-effect design and grouping codes, and `record_golden.R` fits
`y ~ 0 + x0 + ... + (1 | g0) + ...` with `lme4::lmer(REML = TRUE)` (R 4.6.1, lme4 2.0.6). This checks the
fitter on the CFB frames, not the frames themselves; the other tests pin those.

Regenerate (`<frames>` any scratch folder):

```sh
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2024 4
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2026 4
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2008 4
uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2004 2
uv run python tests/cfb/fixtures/cfb_player_war/dump_frames.py 2024_w01_04 <frames>   # and 2026_w01_04, 2008_w01_04
Rscript tests/cfb/fixtures/cfb_player_war/record_golden.R <frames> tests/cfb/fixtures/cfb_player_war 2024_w01_04
```

`--data-dir <dir>` makes `record_fixture.py` read a downloaded release asset
(`espn_cfb_pbp_play_by_play_<season>.parquet`) instead of `load_cfb_pbp`; it still loads the schedule and
rosters.

## Known gaps

- The largest fit holds 1,394 levels in all (2026 air model at four conferences' weeks 1-4 was tried);
  the fixtures stay at two conferences to keep the test under two minutes, so lme4 parity is checked up to
  946 levels (2026 air: 112 passers, 732 receivers, 102 defenses). Full seasons run past 3,000.
- Several part-season SDs are 0 on both sides (2024 passers, 2024 rush teams and rushers), so those
  intercepts test nothing; 2026 has every SD positive.

## Data provenance

The play-by-play is SDV's own ESPN CFB release (`sportsdataverse-data`, tag `espn_cfb_pbp`); rosters and
schedules are SDV's ESPN releases. No PFF or Sports Reference data.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [paper_index fixtures](#paper_index-fixtures)
  - [`paper_index_oracle.json` and `paper_index_oracle_nfl.json`](#paper_index_oraclejson-and-paper_index_oracle_nfljson)
  - [`paper_index_parity_cfb.json`](#paper_index_parity_cfbjson)
  - [`oracle_games_pbp_cfb.parquet` and `oracle_games_pbp_nfl.parquet`](#oracle_games_pbp_cfbparquet-and-oracle_games_pbp_nflparquet)
  - [`gop_compute_cfb.json` and `gop_compute_nfl.json`](#gop_compute_cfbjson-and-gop_compute_nfljson)
  - [`final_score_slice.parquet`](#final_score_sliceparquet)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# paper_index fixtures

Real-game oracles for `sportsdataverse/analytics/paper_index.py`, the port of Game on
Paper's `python/paper_index.py`.

## `paper_index_oracle.json` and `paper_index_oracle_nfl.json`

Verbatim copies of Game on Paper's trainer fixtures, written by
`python/tools/fit_paper_index.py` (the script that fitted `WEIGHTS`).

- Source: Game on Paper `python/tests/fixtures/paper_index_oracle.json` (cfb) and
  `python/tests/fixtures/paper_index_oracle_nfl.json` (nfl). cfb: the 2026-12-14 refit on
  the rev 23 `espn_cfb_pbp` (game-on-paper-app#574; train 2016-2023, 6,657 games; holdout
  2024-2025, 1,902 games, Brier 0.0668), fitted with sportsdataverse 0.2.0 (`9ee5e25e`).
  nfl: `game-on-paper-app` commit `770ba849533f13ed0ecb72cb7c16bb0b51ee5946`
  (2026-09-15, "feat(paper-index): NFL deserved-win fit (#256)").
- Contents: the full-precision fitted `weights`, the fit `provenance` (train and
  holdout seasons, per-season row accounting, holdout Brier and the paired
  EPA-only gate, the field-position curve fingerprint, holdout contamination),
  and 12 real holdout `games` per league: each side's eight model inputs as the
  trainer aggregated them from the released `espn_{league}_pbp`, and the
  trainer's `expectedHomeShare`.
- The shipped weights are rounded to 4 decimals, so GOP's own oracle test
  asserts shares to `5e-4`; `tests/test_paper_index.py` keeps that tolerance.
- Pinned: `tests/test_paper_index.py` `ORACLE_SHA256` holds the sha256 of each file's
  canonical JSON (sorted keys, compact separators), and Game on Paper's
  `python/tests/test_paper_index.py` pins the same values. A refit in Game on Paper
  changes its fixture, fails its pin, and so cannot land without this port being updated.

## `paper_index_parity_cfb.json`

`espn_cfb_pbp` is republished in place, so an oracle records the rows its fit read,
while this file records the shipped weights on the rows the release serves now. It was
first written when the release was rebuilt (the cfb pbp repairs of
sportsdataverse-py #643-#651; assets updated 2026-12-03) after the 2026-09-07 fit and a refit on those rows
was declined (no measurable gain). After the rev 23 republish (assets updated 2026-12-14)
the cfb weights were refit on those rows and shipped (game-on-paper-app#574), and this
file was re-scored with them.

This file is Game on Paper's trainer scoring today's rows with the shipped weights
instead of fitting: `python/tools/fit_paper_index.py --league cfb --score-shipped`,
which builds the trainer's per-game panel from today's `espn_cfb_pbp`, fills the
no-opportunity neutral with the shipped `LEAGUE_PTS_PER_OPP` (the rows' own train
average, 3.3683, is recorded beside it), runs the trainer's train/serve parity check
and picks 12 holdout games across the range of shares, as the fitter does.

- Source: Game on Paper `python/tests/fixtures/paper_index_parity_cfb.json`, scored
  2026-12-14 with sportsdataverse 0.2.0 (`9ee5e25e`).
- Contents: the shipped `weights`, a `provenance` (holdout seasons and per-season
  game counts, 1,902 holdout games, Brier 0.0668, resolution, reliability,
  calibration bins, the field-position curve fingerprint, the fit's gates re-checked
  with the paired EPA-only rule: mean -0.0263, se 0.0042) and 12 `games` with the
  trainer's inputs and `expectedHomeShare`. The scoring refuses to write a fixture
  whose weights fail a gate.
- The full-season checks (`test_population_is_the_trainers`,
  `test_holdout_seasons_clear_the_fit_gates`) need the local pbp
  (`SDV_PY_ESPN_{CFB,NFL}_PBP_DIR`) and skip in CI: re-run them locally after every
  `espn_cfb_pbp` republish, and re-score in Game on Paper when they move.
- For cfb the bundled rows (`oracle_games_pbp_cfb.parquet`) and
  `test_deserved_wins_on_the_oracle_games` hold this fixture's 12 games, not the oracle's.
- Pinned: `PARITY_SHA256` here and in Game on Paper's `test_paper_index.py`, canonical
  JSON as for the oracles.

## `oracle_games_pbp_cfb.parquet` and `oracle_games_pbp_nfl.parquet`

The released play-by-play rows of the 12 games per league the real-row tests read,
projected to `paper_index.PBP_COLUMNS` (23 columns), sorted by
`game_id, game_play_number`. Ids are as released: `game_id`, `pos_team_id`,
`homeTeamId`, `awayTeamId` all Int64.

- cfb (1,991 rows): the parity fixture's 12 games, captured 2026-12-14 from the
  rev 23 `espn_cfb_pbp` release assets `play_by_play_{2024,2025}.parquet`
  (sha256 `c39fdfda...`, `f0ea7e5b...`).
- nfl (2,061 rows): the NFL oracle's 12 games, captured 2026-10-03 from the
  `nfl-data` build output `out/espn_nfl/pbp/play_by_play_{2022..2025}.parquet`
  written 2026-09-15 (the `espn_nfl_pbp` assets the NFL fit read; sha256 2022
  `26459cef...`, 2023 `6a6d4513...`, 2024 `ecb9a48a...`, 2025 `8fbeffed...`).

Both leagues' rows reproduce the trainer's inputs and shares for their fixture
(`test_real_rows_reproduce_the_trainer`): the NFL oracle's to `5e-4` (its 4-decimal
shipped weights), the cfb parity fixture's to `1e-9` (the same shipped weights).

## `gop_compute_cfb.json` and `gop_compute_nfl.json`

The GOP python oracle run on the parquet rows above: `paper_index.compute` (shipped
4-decimal weights; the field-position curves whose sha256 match the fixtures'
`fp_curve`), per game `homeId`, `awayId`, `homeShare`, `margins` and both sides'
inputs (`home`, `away`), in fixture game order. nfl: `game-on-paper-app` `770ba849`,
over the NFL oracle's games. cfb: Game on Paper's 2026-12-14 refit (game-on-paper-app#574), over the
parity fixture's games, run with `paper_index_parity_cfb.json` in place of
`paper_index_oracle.json` below (each share matched the parity fixture's to `1e-9`).
The files were written by this script, run from `game-on-paper-app/python` with GOP's
venv and the fixture JSONs beside the output. GOP's venv must have `sportsdataverse` (it does: GOP's
`python/pyproject.toml` depends on it) as well as GOP's own `paper_index`:

```python
import json, os, polars as pl, paper_index as pi
from sportsdataverse.analytics.paper_index import PBP_COLUMNS as COLS

# the two local pbp trees, e.g. CFB_PBP_DIR=.../cfbfastR-cfb-data/cfb/pbp/parquet
# and NFL_PBP_DIR=.../nfl-data/out/espn_nfl/pbp
SRC = {"cfb": ("paper_index_oracle.json", os.environ["CFB_PBP_DIR"] + "/play_by_play_{s}.parquet"),
       "nfl": ("paper_index_oracle_nfl.json", os.environ["NFL_PBP_DIR"] + "/play_by_play_{s}.parquet")}
for lg, (fx, src) in SRC.items():
    frames, oracle = [], []
    for g in json.load(open(fx))["games"]:
        rows = pl.read_parquet(src.format(s=g["season"]), columns=COLS).filter(pl.col("game_id") == int(g["gameId"]))
        frames.append(rows)
        last = rows.sort("game_play_number").tail(1)
        h, a = int(last["homeTeamId"][0]), int(last["awayTeamId"][0])
        out = pi.compute(rows.rename({"pos_team_id": "pos_team"}), h, a, lg)
        oracle.append({"gameId": g["gameId"], "homeId": h, "awayId": a, "homeShare": out["homeShare"],
                       "margins": out["margins"], "home": out["teams"][str(h)], "away": out["teams"][str(a)]})
    pl.concat(frames).sort("game_id", "game_play_number").write_parquet(f"oracle_games_pbp_{lg}.parquet")
    json.dump({"league": lg, "games": oracle}, open(f"gop_compute_{lg}.json", "w"), indent=1)
```

## `final_score_slice.parquet`

Every play of three released college games whose last play does not carry the final score (`espn_cfb_pbp`, 496 rows,
`PBP_COLUMNS` plus `FINAL_SCORE_COLUMNS`), copied from `cfbfastR-cfb-data`'s own Paper Index fixtures (`b6e50fe`):
282852084 (2008) and 401643846 (2024) end on a score that credits the loser, 401416568 (2022) on a level one. Read by
`test_the_final_score_decides_the_winner_where_the_last_play_stops_short`.

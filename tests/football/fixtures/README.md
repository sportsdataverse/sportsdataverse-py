<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Football fixtures](#football-fixtures)
  - [`nflverse_third_down_2022_2023.csv`](#nflverse_third_down_2022_2023csv)
  - [`fourth_down_rules_nfl_2025.json`](#fourth_down_rules_nfl_2025json)
  - [`cfb_st_kickers_xp_team.parquet`](#cfb_st_kickers_xp_teamparquet)
  - [`nfl_st_kickers_xp_team.parquet`](#nfl_st_kickers_xp_teamparquet)
  - [`first_down_plays.json`](#first_down_playsjson)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Football fixtures

The `cfb_*` / `nfl_2025_*` parquets are described in the docstrings of the tests that read them
(`grep -rn <file name> tests/football`).

## `nflverse_third_down_2022_2023.csv`

Read by `tests/football/test_usage_box.py::test_nfl_third_down_curve_level_vs_nflverse` (C-L38): the
external level oracle for the bundled `sportsdataverse/nfl/models/nfl_third_down_conversion.parquet`.

- **Source.** nflverse-data release `pbp`, assets
  `https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_2022.parquet` and
  `.../play_by_play_2023.parquet`, read with `sportsdataverse.nfl.load_nfl_pbp([2022, 2023])` on 2026-10-11.
- **Aggregation** (50 rows: `season, distance, attempts, converted`):

```python
import polars as pl
from sportsdataverse.nfl import load_nfl_pbp
t = load_nfl_pbp([2022, 2023]).filter(
    (pl.col("down") == 3) & pl.col("play_type").is_in(["pass", "run"]) & (pl.col("ydstogo") >= 1)
).with_columns(pl.col("ydstogo").clip(1, 25).cast(pl.Int64).alias("distance"))
(t.group_by("season", "distance")
  .agg(pl.len().alias("attempts"), pl.col("third_down_converted").sum().cast(pl.Int64).alias("converted"))
  .sort("season", "distance").write_csv("tests/football/fixtures/nflverse_third_down_2022_2023.csv"))
```

## `fourth_down_rules_nfl_2025.json`

Eight real 2025 NFL fourth downs, one per rule branch, read from the Data API's
`nfl/espn_pbp` (`start.down=4`, the flag, text and WP columns) on 2026-12-07 and
labeled by `case`. One edit: `fg_defensive_first_down` (Denver's wiped-out
60-yard try, play 4017727294320) carries `fg_attempt: false`, which is what the
processor emits since #1556 (re-run on game 401772729). The Data API row still
had the pre-#1556 `true`. With `false`, the test checks that the play's text
marks it a kick.

## `cfb_st_kickers_xp_team.parquet`

Every kickoff, punt, field goal and extra-point row of ten real games (312530264, 400547647, 400547649,
400945298, 401013365, 401110776, 401112489, 401301042, 401532630, 401628327), cut from the `espn_cfb_pbp` release (assets as of 2026-12-15) to the columns the
special-teams sections of `football/usage_box.py` read, plus `text`; `pos_team_id` / `def_pos_team_id` are
renamed `pos_team` / `def_pos_team`, as the processor passes them. The kickers' teams in the test are the ones
in the `espn_cfb_player_box` release (category `kicking`).

## `nfl_st_kickers_xp_team.parquet`

The same cut of four real NFL games (320930009, 400554277, 400981391, 401547621) from the `espn_nfl_pbp` release (assets
as of 2026-12-15). In the last three the kicking team recovered the kickoff returner's fumble for a touchdown.

## `first_down_plays.json`

One real play per case of `first_down_created`, with the inputs of the series step: the college plays from the
`espn_cfb_pbp` release (assets as of 2026-12-12), the NFL ones from games parsed at sdv-py abd28b43.

## `nfl_tie_401772921.parquet`

Every play of a real tie, Green Bay 40, Dallas 40 (2025-09-28, game 401772921), from the `espn_nfl_pbp` release (asset of
2026-12-19), cut to the columns `football/tendencies.py` reads plus the final score and the two team ids; `pos_team_id` /
`def_pos_team_id` are renamed `pos_team` / `def_pos_team`, as the processor passes them.

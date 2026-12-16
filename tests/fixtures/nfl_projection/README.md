<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NFL projection/draft holdout corpus](#nfl-projectiondraft-holdout-corpus)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NFL projection/draft holdout corpus

Committed offline fixtures for the NFL projection & draft model-spine oracle
gates. Captured **2026-07-08** by `dev/nfl_projection/capture_corpus.py`
(untracked scratch script) from the shipped `sportsdataverse.nfl` loaders.
All ids are `Utf8` (`player_id` = nflverse gsis id), `season` is `Int64`,
counting stats are `Float64`. Regular season only (`season_type == "REG"`).

| File | Source loader | Seasons | Notes |
|---|---|---|---|
| `player_stats_2020_2023.parquet` | `load_nfl_player_stats([2020..2023])` | 2020-2023 | nflverse weekly offense schema; `fumbles_lost` = sack + rushing + receiving fumbles lost |
| `realized_2024.parquet` | `load_nfl_player_stats([2024])` | 2024 | same schema — the holdout target |
| `rosters_2020_2023.parquet` | `load_nfl_rosters()` | 2020-2023 | `player_id` = `gsis_id`; `age` = `season + 0.75 - (birth year + birth day-of-year / 365.25)` (about October 1; recovered 2026-11-26, it reproduces all 11,689 ages exactly; the capture note had said Sep 1); unique per (player_id, season) |
| `rosters_live_2020_2023.parquet` | `load_nfl_rosters()` | 2020-2023 | the loader's own columns `gsis_id` (String), `season` (Int32), `position`, `birth_date` (Date), filtered to the corpus's `player_id`s (12,249 rows, unique per gsis_id-season), recorded 2026-11-26 by `record_rosters_live.py`; the live shape the projection must age from |
| `snap_counts_2020_2023.parquet` | `load_nfl_snap_counts()` | 2020-2023 | `pfr_player_id` crosswalked to gsis `player_id` via `load_nfl_ff_playerids()` (inner join) |
| `snap_counts_live_2020_2023.parquet` | `load_nfl_snap_counts([2020..2023])` | 2020-2023 | the loader's own rows (all game types, 104,388), keyed by `pfr_player_id` (String); columns `season, game_type, week, pfr_player_id, position, team, offense_snaps, offense_pct`; recorded 2026-11-26 by `record_snaps_live.py` |
| `ff_playerids_bridge.parquet` | `load_nfl_ff_playerids()` | n/a | `pfr_id, gsis_id, position` (String) for every PFR id in the live snap fixture (2,894 rows, 2026-11-26); today's crosswalk, not the 2026-07-08 one the corpus snaps were built with (regular season, inner join on `pfr_player_id == pfr_id`); it has no ambiguous PFR or gsis id |
| `snap_counts_2024.parquet` | `load_nfl_snap_counts([2024])` | 2024 | same crosswalk — the availability holdout target (realized games = distinct weeks with `offense_snaps > 0`) |
| `ff_rankings_2024.parquet` | `load_nfl_ff_rankings(kind="all")` | preseason 2024 | FantasyPros `redraft-overall` ECR, latest pre-kickoff scrape (2024-08-30), fp id crosswalked to gsis via `load_nfl_ff_playerids()`; `ecr` = min across duplicate id matches |
| `draft_matured.parquet` | `load_nfl_draft_picks()` + `load_nfl_combine()` | draft classes 2000-2019 | combine measurables left-joined on `pfr_id`; `ht` parsed `"6-2"` → inches. **`car_av` is sourced from nflverse `w_av`** (PFR weighted career AV) — the upstream `car_av` column is an all-null Boolean; null `w_av` on a drafted player = never accrued AV → filled `0.0` |
| `draft_holdout.parquet` | same | classes 2015-2019 | the oracle-gate slice (matured outcomes); draft-model training must use classes `≤ target_class − 5` |

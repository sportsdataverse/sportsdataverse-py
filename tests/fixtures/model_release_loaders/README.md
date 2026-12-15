<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Model-output and injury release fixtures](#model-output-and-injury-release-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Model-output and injury release fixtures

The first three rows of real published sportsdataverse-data release assets, downloaded 2026-12-14 from
`https://github.com/sportsdataverse/sportsdataverse-data/releases/download/<tag>/<file>` and rewritten with
`pl.read_parquet(f).head(3).write_parquet(...)`, so every column and dtype is the producer's own. Each tag's oldest
published season had the same schema as 2026 when these were taken. `tests/release/test_model_release_loaders.py`
reads them.

| File | Tag | Producer |
|---|---|---|
| `injuries_2026.parquet` | `espn_cfb_injuries` | cfbfastR-cfb-data (`espn_injuries_daily_snapshot.py`) |
| `nba_current_impact_2026.parquet` | `nba_current_impact` | hoopR-nba-stats-data |
| `nba_shot_value_2026.parquet`, `nba_shot_xfg_2026.parquet` | `nba_shot_value` | hoopR-nba-stats-data |
| `nba_tracking_value_2026.parquet` | `nba_tracking_value` | hoopR-nba-stats-data |
| `nba_playtype_2026.parquet` | `nba_playtype` | hoopR-nba-stats-data |
| `nba_play_context_{team,lineup,player,shots}_2026.parquet` | `nba_play_context` | hoopR-nba-stats-data |
| `wnba_current_impact_2026.parquet` | `wnba_current_impact` | wehoop-wnba-stats-data |
| `wnba_shot_value_{players,teams}_2026.parquet` | `wnba_shot_value` | wehoop-wnba-stats-data |
| `wnba_playtype_impact_matchup_drapm_2026.parquet` | `wnba_playtype_impact` | wehoop-wnba-stats-data |

Refresh after a producer changes a schema: download the new 2026 asset, take `head(3)` again, and update
`tools/codegen/schemas/loader_schemas.yaml` in the same change.

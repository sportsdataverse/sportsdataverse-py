<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nfl_producer_twins fixtures: provenance](#nfl_producer_twins-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nfl_producer_twins fixtures: provenance

| file | rows | source | notes |
|---|---|---|---|
| `nfl_model_pbp_2024.parquet` | 47,366 | the 2026-12-05 `nfl_model_pbp` reprocess from nfl-data (`out/reprocess_model_pbp/2024/model_pbp/model_pbp_2024.parquet`, 13,801,839 bytes, the frame the `nfl_model_pbp` release is built from) | Every 2024 play, regular season (45,247) and postseason (2,119), 285 games, down-selected to the 29 columns `nfl_adjusted_breakdowns`, `nfl_special_teams_phase` and `nfl_team_week_profile` read (`location` included for the neutral-site flag). Kicks, penalties, kneels, spikes and two-point tries are kept so each function's row filter is exercised. 103 of the 1,166 field-goal attempts have a null `fg_make_prob`. |

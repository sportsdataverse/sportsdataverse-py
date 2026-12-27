<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nfl_producer_twins fixtures: provenance](#nfl_producer_twins-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nfl_producer_twins fixtures: provenance

| file | rows | source | notes |
|---|---|---|---|
| `nfl_model_pbp_2024.parquet` | 47,366 | the 2026-12-05 `nfl_model_pbp` reprocess from nfl-data (`out/reprocess_model_pbp/2024/model_pbp/model_pbp_2024.parquet`, 13,801,839 bytes, the frame the `nfl_model_pbp` release is built from) | Every 2024 play, regular season (45,247) and postseason (2,119), 285 games, down-selected to the 31 columns `nfl_adjusted_breakdowns`, `nfl_special_teams_phase` and `nfl_team_week_profile` read (`location` included for the neutral-site flag). Ids: `game_id` String (nflverse), `play_id` Int64, `kicker_player_id` String (GSIS); `season`, `week` and `down` Int64, `qb_dropback` Int32. Kicks, penalties, kneels, spikes and two-point tries are kept so each function's row filter is exercised. 103 of the 1,166 field-goal attempts have a null `fg_make_prob`: all are tried on first to third down, which `nfl_model_pbp`'s fourth-down block does not score; `nfl_special_teams_phase` scores them with the bundled field-goal model. `roof` and `qb_dropback` were added on 2026-12-15 from the same file (every other column and row unchanged). |
| `rebuild_2024_slice.parquet` | 6 | [nfl_model_pbp, 2024](https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_model_pbp/model_pbp_2024.parquet), generated 2026-12-13 14:50:44 UTC, stamp `0.2.0+37cdc64c.16`, original SHA-256 `977d150455096743fec2d63c82953ebdbf5360d93c4993ec38789c45da543085` | Keep the rows where `game_id` is in `2024_01_ARI_BUF`, `2024_01_HOU_IND`, `2024_02_NO_DAL`, `2024_17_DEN_CIN` and `play_id` is in 61, 215, 1373, 3367. Retain game_id, play_id, season, wp, epa, cpoe, xpass in source order and copy the season, stamp and generation time metadata. The December 5 capture above differs in four of the six rows. |

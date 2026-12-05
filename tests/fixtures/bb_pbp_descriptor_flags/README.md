<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN basketball pbp slices for `espn_descriptor_flags`](#espn-basketball-pbp-slices-for-espn_descriptor_flags)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN basketball pbp slices for `espn_descriptor_flags`

Real rows, sliced on 2026-12-05 from the published 2027 season pbp parquets (only the columns
`espn_descriptor_flags` reads, plus `type_id`, `athlete_id_2` and `period_number`):

| file | source | games | why these games |
|---|---|---|---|
| `espn_mbb_pbp_2027.parquet` | `hoopR-mbb-data/mbb/pbp/parquet/play_by_play_2027.parquet` (release `espn_mens_college_basketball_pbp`) | 401902279, 401906758 | 401902279: a coach's challenge (ESPN's college challenge labels are swapped against the text) and a block that ESPN orders after the rebound; 401906758: a "5 sec inbound" turnover |
| `espn_nba_pbp_2027.parquet` | `hoopR-nba-data/nba/pbp/parquet/play_by_play_2027.parquet` (release `espn_nba_pbp`) | 401909277 | a "Coach's Challenge (Stands)" and a flagrant foul |

Rows are in `game_id`, `game_play_number` order, as the release stores them.

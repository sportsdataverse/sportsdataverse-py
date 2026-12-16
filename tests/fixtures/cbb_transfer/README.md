<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [College basketball transfer-impact fixtures](#college-basketball-transfer-impact-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# College basketball transfer-impact fixtures

Real rows from the published `sportsdataverse-data` releases, read **2026-12-15** by
`tools/models/cbb_transfer_impact/capture_fixtures.py`, backing `tests/mbb/test_mbb_transfer_impact.py`.
Values are stored as Float32.

| file | rows | what it is |
|---|---|---|
| `mbb_player_value_slice.parquet` | 4,950 | `mbb_player_value` (our box BPM and minutes), 2016-2026, whole rosters of the 32 teams in the SEC and Big 12 in 2025-26 |
| `mbb_ratings_slice.parquet` | 352 | `mbb_ratings` `adj_em` and `games` for the same teams and seasons |
| `mbb_d1_slice.parquet` | 352 | the Division I team-seasons of the slice, from the schedule release |
| `mens_labeled.parquet` | 7,062 | every men's Division I team-season 2007-2026: net transfer talent, last season's margin, realized change |
| `womens_labeled.parquet` | 3,203 | the same for women, 2018-2026 |

In the slice a player who spent a season at a team outside it looks as if he missed that season, so
its moves are not league totals. The two `_labeled` frames are computed over all of Division I with
the shipped code; the out-of-sample test refits and rescores them.

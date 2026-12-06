<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NCAA pbp canonical-columns corpus](#ncaa-pbp-canonical-columns-corpus)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NCAA pbp canonical-columns corpus

Whole contests from the `ncaa_{mbb,wbb}_pbp` release assets, every column, rows unedited (zstd level 19).
They were read from the local release copies (ncaa-mbb-hoops-data / ncaa-wbb-hoops-data `*/pbp/parquet`)
on 2026-12-05. Each contest was picked with `sample(1, seed=6)` from the season's sorted per-contest summary.

| File | Contests | Why |
|---|---|---|
| `ncaa_mbb_pbp_2027.parquet` | 6650600 (1,099 rows together with the next) | A Division I game that went to overtime (4 periods), on a page that writes the play tags |
| | 6656194 | A regulation game against a non-Division I opponent (null `away_espn_team_id`) |
| `ncaa_mbb_pbp_2015.parquet` | 526721 (398 rows) | A regulation game from the 2026-08-12 build of 2015 (87 columns), whose pages carry no play tags |
| `ncaa_wbb_pbp_2027.parquet` | 6651118 (439 rows) | A Division I women's game in four 10-minute quarters |
| `ncaa_{mbb,wbb}_shots_2027.parquet` | the 2027 contests above | Their `ncaa_{mbb,wbb}_shots` release rows (timed): every field goal pairs by time, the late-period ones only through the floor of the chart's tenths, and the non-Division I side's 66 with no shooter id |
| `ncaa_mbb_pbp_2026.parquet` + `ncaa_mbb_shots_2026.parquet` | 6466452, 6389095 | 2026 as released: shot `period` / `sec_left` are all-null columns (dtype Null), so only the sequence pass runs; 6389095 pairs differently if the result is not a sequence key |
| `shot_join_mbb_2027_{pbp,shots}.parquet` | 6613751, 6630675, 6625134 | Timed contests that pair differently if the point value (6613751), the period (6630675) or the result (6625134) is not a time key |
| `shot_join_wbb_2027_{pbp,shots}.parquet` | 6650032 (women) | Giselle Grant's two missed twos 0.1 s apart in the 1st quarter's last second: pins sorting the chart by its tenths before flooring |
| `possessions_mbb{,_pbp}.parquet` | 2026: 6388769, 6398358, 6388905, 6388907; 2015: 514743, 514736 | `ncaa_mbb_possessions` rows and the `ncaa_mbb_pbp` rows of the same contests, one build each: 6388769 files Buffalo's two free throws under Southern Miss's possession, 6398358 is against a non-Division I team (Farmingdale St.), 6388907 and 514743 went to overtime, 2015 is the old page format |

The shots files and the 2026 / `shot_join` contests were added 2026-12-05 for `ncaa_pbp_shot_locations`, picked by
measuring which contests change when a join key is dropped. Used by `tests/mbb/test_mbb_ncaa_pbp_canonical.py`
`tests/mbb/test_mbb_ncaa_pbp_shot_locations.py` and `tests/mbb/test_mbb_ncaa_possessions_canonical.py` (the possessions files, added 2026-12-06).

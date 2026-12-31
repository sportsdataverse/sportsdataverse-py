<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NFL test fixtures](#nfl-test-fixtures)
  - [ESPN game summaries (the 47 whole-game captures)](#espn-game-summaries-the-47-whole-game-captures)
  - [nflverse slices (`nflverse/`)](#nflverse-slices-nflverse)
  - [Fourth-down and offline-model fixtures (task 1.5)](#fourth-down-and-offline-model-fixtures-task-15)
    - [Booster replay (`nfl4th_booster_replay.parquet`)](#booster-replay-nfl4th_booster_replayparquet)
    - [Overtime fourth downs (`overtime_fourth_downs.parquet`)](#overtime-fourth-downs-overtime_fourth_downsparquet)
    - [Overtime tries (`overtime_tries.parquet`, `overtime_tries/`)](#overtime-tries-overtime_triesparquet-overtime_tries)
  - [ESPN Total QBR slice (`espn_qbr_2023_slice.parquet`, task 2.7)](#espn-total-qbr-slice-espn_qbr_2023_sliceparquet-task-27)
  - [Other files](#other-files)
  - [Overtime rule sets (C-M6)](#overtime-rule-sets-c-m6)
  - [Games that end on a try (`try_endings/`, task 2.2)](#games-that-end-on-a-try-try_endings-task-22)
  - [Touchdown-flag residuals (`td_flag_residuals/`, task 2.20)](#touchdown-flag-residuals-td_flag_residuals-task-220)
  - [Era play order (`era_play_order/`, task 2.19)](#era-play-order-era_play_order-task-219)
  - [Receiver targets (`box_convention/`)](#receiver-targets-box_convention)
  - [Roof without a venue id (`roof/`)](#roof-without-a-venue-id-roof)
  - [Box-score conventions (`box_convention/`)](#box-score-conventions-box_convention)
  - [Lateral credit names (`lateral_names/`)](#lateral-credit-names-lateral_names)
  - [Participant slots (`participant_slots/`)](#participant-slots-participant_slots)
  - [Non-play rows with a stale `posteam` (`nfl_model_pbp/`)](#non-play-rows-with-a-stale-posteam-nfl_model_pbp)
  - [Schedules for `nfl_predict_games` (`market_schedules/`)](#schedules-for-nfl_predict_games-market_schedules)
  - [`old_penalty_wording.json`](#old_penalty_wordingjson)
  - [`same_series_after_holding.json`](#same_series_after_holdingjson)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NFL test fixtures

## ESPN game summaries (the 47 whole-game captures)

Each `summary_<game_id>*` file is the ESPN Site v2 summary for one NFL game,
`https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<game_id>`. The
`*_trimmed.json.gz` files come from the nfl-raw library (`sportsdataverse/nfl-raw`,
`nfl/espn/raw/<season>/<game_id>.json.gz`) trimmed to the keys `NFLPlayProcess` reads (header,
drives, boxscore, gameInfo, pickcenter, scoringPlays where present); `summary_401872922.json` is a
full summary fetched from the URL above. "Committed" is the commit and date that added the file to this
repository; the ESPN fetch date is not recorded with the fixtures, except for the six EX-1.5-d
captures (400554340, 401030962, 401326467 at 2026-10-11 16:53 UTC; 401326132 at 20:00 and 401326383 at
21:24 UTC, the review R785-2 half-end rows; 401326581 at 23:17 UTC, the R785-9 lateral fumble): fetched from the URL above, one request each (`curl -s -o summary_<id>_live.json "<url>"`), and trimmed to the same keys with
`json.dump({k: d[k] for k in ("header", "drives", "boxscore", "gameInfo", "pickcenter", "scoringPlays") if k in d}, gzip_fh, separators=(",", ":"))`.
Every play's `end` object in those fetches is identical to the nfl-raw copy, so ESPN still serves
the 2014-2021 end-state corruption they pin.
`tests/nfl/test_nfl_whole_game_oracle.py` and `test_nfl_schema_allowlist.py` run every one offline.

The 2026-12-18 WPA captures use the same nfl-raw projection. For 250918004, 250918026,
250918027, 251009025, 251031023, 260101021 and 271209009, nfl-data's `apply_feed_text`
restored 1,100 descriptions from the league feed. The fixture's top-level
`text_source_by_play` maps each restored ESPN play ID to its original `nfl_gsis` tag.
The mapping keeps producer provenance separate from ESPN fields. Moving each tag back
onto its play reconstructs the captured producer input exactly.

The split lateral checks compare the ESPN boxes against nflverse play IDs 1800
(2003_07_DEN_MIN) and 3812 (2003_16_NO_JAX) for passing touchdowns, plus 3077
(2002_09_STL_ARI) and 2075 (2003_12_DET_MIN) for defensive returns.

| game_id | season | week (REG) | away @ home | file | committed |
|---|---|---|---|---|---|
| 221013007 | 2002 | 6 | MIA @ DEN | `summary_221013007_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 221013028 | 2002 | 6 | NO @ WSH | `summary_221013028_trimmed.json.gz` | a43428ecf9, 2026-09-25 |
| 231221029 | 2003 | 16 | DET @ CAR | `summary_231221029_trimmed.json.gz` | 40b448e588, 2026-09-26 |
| 240919004 | 2004 | 2 | MIA @ CIN | `summary_240919004_trimmed.json.gz` | ac5b330676, 2026-09-18 |
| 241010028 | 2004 | 5 | BAL @ WSH | `summary_241010028_trimmed.json.gz` | 40b448e588, 2026-09-26 |
| 251113015 | 2005 | 10 | NE @ MIA | `summary_251113015_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 260917021 | 2006 | 2 | NYG @ PHI | `summary_260917021_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 261022011 | 2006 | 7 | WSH @ IND | `summary_261022011_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 261126002 | 2006 | 12 | JAX @ BUF | `summary_261126002_trimmed.json.gz` | d92519bcc3, 2026-09-26 |
| 271209010 | 2007 | 14 | SD @ TEN | `summary_271209010_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 281123030 | 2008 | 12 | MIN @ JAX | `summary_281123030_trimmed.json.gz` | turnover end spots, 2026-10-26 (live fetch, same keys) |
| 290927014 | 2009 | 3 | GB @ STL | `summary_290927014_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 291018018 | 2009 | 6 | NYG @ NO | `summary_291018018_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 291115014 | 2009 | 10 | NO @ STL | `summary_291115014_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 301003002 | 2010 | 4 | NYJ @ BUF | `summary_301003002_trimmed.json.gz` | a43428ecf9, 2026-09-25 |
| 321028006 | 2012 | 8 | NYG @ DAL | `summary_321028006_trimmed.json.gz` | overturned passes, 2026-12-25 (live fetch, same keys) |
| 321125018 | 2012 | 12 | SF @ NO | `summary_321125018_trimmed.json.gz` | overturned passes, 2026-12-25 (live fetch, same keys) |
| 331103020 | 2013 | 9 | NO @ NYJ | `summary_331103020_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 331124022 | 2013 | 12 | IND @ ARI | `summary_331124022_trimmed.json.gz` | turnover end spots, 2026-10-26 (live fetch, same keys) |
| 400554340 | 2014 | 11 | MIN @ CHI | `summary_400554340_trimmed.json.gz` | task 2.18, 2026-10-11 |
| 400554411 | 2014 | 17 | DET @ GB | `summary_400554411_trimmed.json.gz` | untyped kickoff teams, 2026-10-26 (live fetch, same keys) |
| 400791493 | 2015 | 1 | KC @ HOU | `summary_400791493_trimmed.json.gz` | an incompletion's corrected end against the yardage, 2026-10-27 (nfl-raw 8d3cc89e) |
| 400791508 | 2015 | 16 | WSH @ PHI | `summary_400791508_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 400791567 | 2015 | 7 | PHI @ CAR | `summary_400791567_trimmed.json.gz` | 9310e773f9, 2026-09-17 |
| 400791590 | 2015 | 1 | NYG @ DAL | `summary_400791590_trimmed.json.gz` | e9c3ca7c48, 2026-09-18 |
| 400791618 | 2015 | 8 | NYG @ NO | `summary_400791618_trimmed.json.gz` | turnover end spots, 2026-10-26 (live fetch, same keys) |
| 400874485 | 2016 | 16 | NYG @ PHI | `summary_400874485_trimmed.json.gz` | 7591ec61f5, 2026-09-17 |
| 400874512 | 2016 | 2 | BAL @ CLE | `summary_400874512_trimmed.json.gz` | a43428ecf9, 2026-09-25 |
| 400951676 | 2017 | 2 | SF @ SEA | `summary_400951676_trimmed.json.gz` | d28cc51212, 2026-09-18 |
| 400951721 | 2017 | 8 | ATL @ NYJ | `summary_400951721_trimmed.json.gz` | end spot of a punt a flag retyped "Penalty", 2026-10-27 (nfl-raw 8d3cc89e) |
| 400951762 | 2017 | 17 | CLE @ PIT | `summary_400951762_trimmed.json.gz` | end spot of a turnover on downs, 2026-10-27 (nfl-raw 8d3cc89e) |
| 401030824 | 2018 | 17 | LAC @ DEN | `summary_401030824_trimmed.json.gz` | a43428ecf9, 2026-09-25 |
| 401030962 | 2018 | 13 | IND @ JAX | `summary_401030962_trimmed.json.gz` | task 2.18, 2026-10-11 |
| 401128075 | 2019 | 11 | JAX @ IND | `summary_401128075_trimmed.json.gz` | 45567d8bf9, 2026-09-25 |
| 401128098 | 2019 | 2 | MIN @ GB | `summary_401128098_trimmed.json.gz` | end spot from the next snap, 2026-10-27 (live fetch, same keys) |
| 401220341 | 2020 | 10 | BUF @ ARI | `summary_401220341_trimmed.json.gz` | 9310e773f9, 2026-09-17 |
| 401326132 | 2021 | 2 | DEN @ JAX | `summary_401326132_trimmed.json.gz` | task 2.18, 2026-10-11 |
| 401326383 | 2021 | 4 | CAR @ DAL | `summary_401326383_trimmed.json.gz` | task 2.18, 2026-10-11 |
| 401326467 | 2021 | 10 | JAX @ IND | `summary_401326467_trimmed.json.gz` | task 2.18, 2026-10-11 |
| 401326581 | 2021 | 17 | LAR @ BAL | `summary_401326581_trimmed.json.gz` | task 2.18, 2026-10-11 |
| 401547449 | 2023 | 4 | LAR @ IND | `summary_401547449_trimmed.json.gz` | c921519970, 2026-09-19 |
| 401671740 | 2024 | 4 | PHI @ TB | `summary_401671740_trimmed.json.gz` | a43428ecf9, 2026-09-25 |
| 401671835 | 2024 | 17 | DEN @ CIN | `summary_401671835_trimmed.json.gz` | 9310e773f9, 2026-09-17 |
| 401772636 | 2025 | 10 | ATL @ IND | `summary_401772636_trimmed.json.gz` | 9dc97e9872, 2026-09-18 |
| 401772726 | 2025 | 2 | CLE @ BAL | `summary_401772726_trimmed.json.gz` | 9dc97e9872, 2026-09-18 |
| 401772748 | 2025 | 6 | CLE @ PIT | `summary_401772748_trimmed.json.gz` | 9dc97e9872, 2026-09-18 |
| 401772776 | 2025 | 11 | TB @ BUF | `summary_401772776_trimmed.json.gz` | punt-return fumble teams, 2026-10-26 (live fetch, same keys) |
| 401772890 | 2025 | 12 | PHI @ DAL | `summary_401772890_trimmed.json.gz` | end spot arbitration, 2026-10-27 (live fetch, same keys) |
| 401872922 | 2026 | 1 | CLE @ JAX | `summary_401872922.json` | 741c871a31, 2026-09-14 |

## nflverse slices (`nflverse/`)

Five games of nflverse's play-by-play, the oracle for the series, fixed-drive, down / distance /
yard line, yardage, score, touchdown, EP / EPA / WP and CP columns of the same games' ESPN
captures. ESPN's play id is the game id followed by nflverse's GSIS `play_id`, so the two join
exactly.

| file | nflverse game_id | ESPN capture | rows x cols |
|---|---|---|---|
| `nflverse/2023_04_LA_IND.parquet` | 2023_04_LA_IND (old_game_id 2023100106) | 401547449 | 190 x 41 |
| `nflverse/2024_04_PHI_TB.parquet` | 2024_04_PHI_TB (old_game_id 2024092907) | 401671740 | 173 x 41 |
| `nflverse/2014_11_MIN_CHI.parquet` | 2014_11_MIN_CHI | 400554340 | 161 x 42 |
| `nflverse/2018_13_IND_JAX.parquet` | 2018_13_IND_JAX | 401030962 | 170 x 42 |
| `nflverse/2021_10_JAX_IND.parquet` | 2021_10_JAX_IND | 401326467 | 180 x 42 |
| `nflverse/play_type_nfl_2024.parquet` | 2024_01_BAL_KC (Shield `fixtures/nfl_shield/2024_01_BAL_KC.json.gz`) + 2024_04_PHI_TB | 401671740 | 351 x 7 |
| `nflverse/espn_nflverse_view.parquet` | 2024_04_PHI_TB + 2014_11_MIN_CHI + 2007_14_SD_TEN + 2019_13_OAK_KC + 2024_01_NYJ_SF | 401671740, 400554340, 271209010, 401128067, 401671696 | 1004 x 266 |
| `nflverse/espn_nflverse_view_schedule.parquet` | the same six games' schedule rows | | 6 x 46 |
| `espn_nflverse_view/play_participants.parquet` | 2024_04_PHI_TB + 2014_11_MIN_CHI + 2019_13_OAK_KC + 2024_01_NYJ_SF | 401671740, 400554340, 401128067, 401671696 | 594 x 116 |
| `espn_nflverse_view/players.parquet` | their athletes | | 272 x 4 |
| `nflverse/espn_nflverse_view_hits.parquet` | the eight oracle games + 2025_06_ARI_IND | | 1510 x 11 |
| `espn_nflverse_view/espn_pbp_401772856.parquet` | 2025_06_ARI_IND | 401772856 | 181 x 543 |
| `espn_nflverse_view/play_participants_401772856.parquet` | 2025_06_ARI_IND | 401772856 | 155 x 116 |
| `espn_nflverse_view/players_401772856.parquet` | its athletes | | 70 x 4 |
| `espn_nflverse_view/espn_pbp_kickoffs_2024.parquet` | every free kick of 2024_01_TEN_CHI, 2024_02_CLE_JAX, 2024_02_NYG_WAS, 2024_12_PHI_LA (`record_kickoff_rows.py`, the `espn_nfl_pbp` release, read 2026-12-15) | | 45 rows |
| `nflverse/espn_nflverse_view_kickoffs_2024.parquet` | nflverse's kickoff rows of the same games (`game_id`, `play_id`, `play_type`, `kickoff_attempt`, `posteam`, `penalty`, `desc`) | | 45 x 7 |

`2023_04_LA_IND.parquet`: the overtime rows' `wp`, `vegas_wp` and `home_wp` were read again on 2026-12-30 from nflverse-data
`play_by_play_2023.parquet`, which nflfastR's overtime model (#644) has rescored since the slice was cut. Every other
value is the first cut's.

`espn_nflverse_view.parquet` is the oracle for `espn_nfl_pbp_nflverse` (`test_nfl_espn_nflverse_view.py`): every
nflverse column the view also emits, for the games of the ESPN captures 401671740 (2024), 400554340 (2014),
271209010 (2007), 401128067 (2019) and 401671696 (2024), cut on 2026-11-24 from the nflverse-data `pbp` release assets
`play_by_play_{2024,2019,2014,2007}.parquet` (`pl.read_parquet(src).filter(pl.col("game_id") == gid).select(<shared
columns>)`, `play_id` cast to Int64, the games stacked). The last two captures are single-rule cases and live in
`espn_nflverse_view/` (`summary_401128067_trimmed.json.gz`, a defensive two-point return; `summary_401671696_trimmed.json.gz`,
split two-point pass and run), outside the whole-game capture set: nfl-raw `nfl/espn/raw/{2019,2024}/<id>.json.gz` (nfl-raw
commits 96b91e56 and f5b5269e, both 2026-09-14) trimmed to the same keys as the captures above. `espn_nflverse_view_schedule.parquet` is the same games' rows of nflverse's schedule, `nflverse/nfldata`
`data/games.csv` as of its 2026-11-24 commit (the table nflverse-data publishes as `schedules/games`), read with
`pl.read_csv(src, infer_schema_length=20000)` and filtered on `game_id`.

The oracle was re-cut on 2026-11-24 for the view's player, text, drive / series and model columns (`players=`,
`enrich=True`): the same release assets, now every column the view with those options emits (846 x 266).
`espn_nflverse_view/play_participants.parquet` is the sportsdataverse-data release `espn_nfl_play_participants`
(assets `play_participants_{2014,2019,2024}.parquet`, read 2026-11-24) filtered on the four ESPN game ids from 2014 on
(the release starts in 2014; the 2007 capture reads the processor's own athlete ids). `espn_nflverse_view/players.parquet`
is nflverse-data release `players` asset `players.parquet` (read 2026-11-24), columns `gsis_id, espn_id, short_name,
display_name`, filtered on the ESPN athlete ids those participants and the processed captures name.

`nflverse/espn_nflverse_view_hits.parquet` (added 2026-11-30) is nflverse-data release `pbp` assets
`play_by_play_{2007,2014,2019,2024,2025}.parquet` (read 2026-11-30), columns `game_id, play_id, qb_hit,
qb_hit_1_player_id/_name, assist_tackle_{3,4}_player_id/_name/_team`, filtered on the eight `espn_nflverse_view.parquet`
games and 2025_06_ARI_IND: the oracle for the view's `qb_hit`, `qb_hit_1` and assist slots 3-4, kept apart so the
every-shared-column floors are unchanged. 2025_06_ARI_IND (401772856) is the one game read as published rather than
processed from a capture: `espn_pbp_401772856.parquet` is its rows of the sportsdataverse-data release `espn_nfl_pbp`
asset `play_by_play_2025.parquet`, `play_participants_401772856.parquet` its rows of `espn_nfl_play_participants`
`play_participants_2025.parquet` (the first season with ESPN's `other` role, where the bracketed QB hitter is listed),
both read 2026-11-30, and `players_401772856.parquet` the nflverse `players` rows of the athletes they name. It was
picked as the 2025 game with the most bracketed (non-sack) hits.

`espn_nflverse_view/summary_401671886_trimmed.json.gz` (2024_20_BAL_BUF, added 2026-11-25) is a single-rule capture: a
rushing touchdown whose text still folds a passing two-point try. Trimmed the same way from nfl-raw
`nfl/espn/raw/2024/401671886.json.gz` (commit f5b5269e, 2026-09-14); its nflverse rows (the same `pbp` release asset)
were appended to `espn_nflverse_view.parquet` and its schedule row to `espn_nflverse_view_schedule.parquet`.

`espn_nflverse_view/summary_401128090_trimmed.json.gz` (2019_09_GB_LAC, added 2026-11-25) is a single-rule capture: an
offside-on-the-kick replay ESPN files as a penalty with the kicking team's ball (play 3203). Trimmed the same way from
nfl-raw `nfl/espn/raw/2019/401128090.json.gz` (commit 96b91e56); its nflverse rows (the same `pbp` release asset) were
appended to `espn_nflverse_view.parquet` and its schedule row to `espn_nflverse_view_schedule.parquet`.

`espn_nflverse_view/summary_401671712_trimmed.json.gz` (2024_01_MIN_NYG, added 2026-11-25) is a single-rule capture: a
defensive touchdown whose split try belongs to the scoring defense (nflverse play 2831). Trimmed the same way from
nfl-raw `nfl/espn/raw/2024/401671712.json.gz` (commit f5b5269e); its nflverse rows were appended to
`espn_nflverse_view.parquet` and its schedule row to `espn_nflverse_view_schedule.parquet`.

`play_type_nfl_2024.parquet` is the oracle for `play_type_nfl` / `aborted_play` (Shield and ESPN) and for the PAT rows `split_pat_rows` builds:
`game_id, play_id, play_type_nfl, aborted_play, desc, extra_point_result, two_point_conv_result`, cut on 2026-11-24 from the nflverse-data `pbp`
release asset `play_by_play_2024.parquet`:
`pl.read_parquet(src, columns=[...]).filter(pl.col("game_id").is_in(["2024_01_BAL_KC", "2024_04_PHI_TB"]))`.

- **Source.** nflverse-data release `pbp`, assets
  `https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_2023.parquet` and
  `.../play_by_play_2024.parquet`, as read by `sportsdataverse.nfl.load_nfl_pbp([season])` and
  written by nfl-data's `python/model_training/play_level/ingest.py:download_pbp` to
  `nflverse-dev/nfl-data/python/data/pbp_2023.parquet` (sha256
  `dd42da597b12a47b00c4ced90888e7b7b16152f0019c8f5a059e9902a571f8a1`) and
  `pbp_2024.parquet` (sha256 `418ceb1b794c61d6f9d23aecc76bb6c8cc2f3a63941a8b5aed0c5ee928591844`),
  downloaded 2026-06-18.
- **Trimmed** 2026-10-11, from the nfl-data checkout root, to one game and the 41 columns the tests read:

```sh
uv run python -c "import sys, polars as pl; src, gid, out = sys.argv[1:]; pl.read_parquet(src).filter(pl.col('game_id') == gid).select(['game_id', 'old_game_id', 'play_id', 'season', 'week', 'home_team', 'away_team', 'posteam', 'defteam', 'qtr', 'down', 'ydstogo', 'yardline_100', 'play_type', 'desc', 'touchdown', 'pass_touchdown', 'rush_touchdown', 'rushing_yards', 'receiving_yards', 'total_home_score', 'total_away_score', 'home_score', 'away_score', 'fixed_drive', 'fixed_drive_result', 'series', 'series_success', 'series_result', 'first_down_penalty', 'ep', 'epa', 'wp', 'vegas_wp', 'home_wp', 'cp', 'air_yards', 'roof', 'pass_location', 'qb_hit', 'complete_pass']).write_parquet(out)" python/data/pbp_2023.parquet 2023_04_LA_IND <sdv-py>/tests/nfl/fixtures/nflverse/2023_04_LA_IND.parquet
# and the same with python/data/pbp_2024.parquet 2024_04_PHI_TB .../2024_04_PHI_TB.parquet
```

- **The three EX-1.5-d slices** (task 2.18, read by the `test_EX_1_5_d_*` tests) come the same way from
  the same release's 2014, 2018 and 2021 assets as downloaded to `nfl-data/python/data/` on 2026-06-18:
  `pbp_2014.parquet` (sha256 `db5f70b59bc6e3cd358b4ff3691738c4fab2f3023a2b792ee8f817f9a326c4a3`),
  `pbp_2018.parquet` (`c9477ef3065e906f5de0e8489f82f4673fd317c8cf84ab3064388027c78f95be`) and
  `pbp_2021.parquet` (`aa8dec05bb188140f08ad56345395a1708e9012c102f90988c76e149e9b9d074`), trimmed
  2026-10-11 with the command above plus a 42nd column, `first_down`, appended to the select list.
- **`espn_overtime_wp.csv`** (read by `test_nfl_espn_overtime_wp.py`): every valued overtime play of ten games whose
  ESPN summaries are committed here, from the `nfl_model_pbp` release read 2026-12-30: ESPN and nflverse game ids,
  `play_id`, `play_type` and the home team's spread-free win probability (`wp`), equal to nflverse's in overtime. 187 rows.
- **`nflverse/end_down_minus_one_epa.csv`** (task 2.3, read by `test_end_down_minus_one_epa_agrees_with_nflverse`):
  nflverse's `epa` on 45 plays of the committed captures, columns `espn_game_id, play_id,
  nflverse_game_id, play_type, epa`: the 21 kickoff returns ESPN ends at down -1 (2015-2024) and every
  unblocked missed field goal (8 from 2005-2013, 16 from 2014-2025; the test reads the 2014+ ones).
  Downloaded 2026-10-12 from the same release's `play_by_play_<season>.parquet` assets (2005-2025;
  the 2014+ field goals from the nfl-data cache of those assets,
  `nflverse-dev/nfl-data/python/.cache/nflverse_pbp/pbp_<season>.parquet`); the ESPN game id is mapped to nflverse's
  `game_id` by the `espn` column of `https://github.com/nflverse/nfldata/raw/master/data/games.csv`, and
  the play by ESPN's play id (the game id followed by the GSIS `play_id`).
- **`nflverse/kickoff_touchback_epa.csv`** (task 2.21, EX-2.3-a, read by
  `test_kickoff_touchback_epa_agrees_with_nflverse`): nflverse's `epa` on 124 plays of the committed
  captures, columns `espn_game_id, play_id, nflverse_game_id, season, epa`: every play the processor
  flags `kickoff_tb` (unscored) that nflverse also has as `play_type == "kickoff"` with `touchback == 1`
  (2006-2025). The other 32 unscored 2006-2007 `kickoff_tb` rows are left out: ESPN describes those kicks only
  as "KickOff", the touchback pattern flags them, and nflverse has every one as a returned kick
  (`touchback == 0`), not a touchback (review R831-2, routed to task 2.19).
  Read 2026-10-12 from the nfl-data cache of the same release's `play_by_play_<season>.parquet`
  assets (`nflverse-dev/nfl-data/python/.cache/nflverse_pbp/pbp_<season>.parquet`), mapped and joined as
  the file above.

## Fourth-down and offline-model fixtures (task 1.5)

| file | rows x cols | read by |
|---|---|---|
| `nfl4th_2022_slice.parquet` | 4,239 x 25 | `tests/nfl/test_nfl_fourth_down.py::test_nfl4th_oracle_2022` (gap-C-125) |
| `nflverse/2022_01_BUF_LA_full.parquet` | 160 x 372 | `tests/nfl/test_models_offline.py` (C-M15) |

- **`nfl4th_2022_slice.parquet`: the oracle.** nfl4th's own published decision values for every 2022
  fourth down: release `nfl4th_infrastructure`, asset
  `https://github.com/nflverse/nfl4th/releases/download/nfl4th_infrastructure/pre_computed_go_boost.rds`
  (all seasons, 50,384 rows; cols `game_id, play_id, go_boost, go_wp, punt_wp, fg_wp`), downloaded
  2026-10-11 00:45 EDT by the live-local check (R 4.6.1, nfl4th 1.0.7; converted to parquet, sha256 prefix
  `8ed65f364ad744c6`), filtered to `game_id` starting `2022_` (4,239 rows) and renamed `nfl4th_*`.
- **Inputs.** The same rows of the nflverse-data release `pbp` asset
  `https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_2022.parquet` (read with
  `sportsdataverse.nfl.load_nfl_pbp([2022])` on 2026-10-11), the 21 columns `get_4th_down_probs` reads:
  `game_id, play_id, season, week, season_type, posteam, defteam, home_team, away_team, roof, qtr,
  quarter_seconds_remaining, ydstogo, yardline_100, score_differential, posteam_timeouts_remaining,
  defteam_timeouts_remaining, home_opening_kickoff, spread_line, total_line, down`; inner join on
  (`game_id`, `play_id`) keeps all 4,239 rows.
- **`nflverse/2022_01_BUF_LA_full.parquet`.** Every column of that same release for one game
  (`game_id == "2022_01_BUF_LA"`, 160 plays, 8 fourth downs), so `enrich_nfl_pbp` runs end to end offline.
- Rebuilt with (sdv-py root, `LIVE` = the live-local check's directory holding the oracle files):

```python
import polars as pl
from sportsdataverse.nfl import load_nfl_pbp
cols = ["game_id","play_id","season","week","season_type","posteam","defteam","home_team","away_team","roof",
        "qtr","quarter_seconds_remaining","ydstogo","yardline_100","score_differential",
        "posteam_timeouts_remaining","defteam_timeouts_remaining","home_opening_kickoff","spread_line",
        "total_line","down"]
pbp = load_nfl_pbp([2022])
o = pl.read_parquet(f"{LIVE}/pre_computed_go_boost.parquet").filter(pl.col("game_id").str.starts_with("2022_"))
o = o.rename({c: f"nfl4th_{c}" for c in ("go_boost", "go_wp", "punt_wp", "fg_wp")})
(pbp.select(cols).with_columns(pl.col("play_id").cast(o.schema["play_id"]))
    .join(o, on=["game_id", "play_id"], how="inner").sort("game_id", "play_id")
    .write_parquet("tests/nfl/fixtures/nfl4th_2022_slice.parquet", compression="zstd"))
pbp.filter(pl.col("game_id") == "2022_01_BUF_LA").write_parquet(
    "tests/nfl/fixtures/nflverse/2022_01_BUF_LA_full.parquet", compression="zstd")
```

### Booster replay (`nfl4th_booster_replay.parquet`)

Read by `tests/nfl/test_nfl_fourth_down.py::test_nfl4th_oracle_replay_2022` through
`tests/nfl/_booster_replay.py`, so the nfl4th oracle runs in CI without the two download-on-demand boosters
(review PR-774 R774-1). It holds the raw outputs of `fd_model.ubj` (605 distinct feature rows, 76 class
probabilities each) and `wp_model.ubj` (57,489 rows, one probability each) for every feature row
`get_4th_down_probs` handed them on every 7th play of `nfl4th_2022_slice.parquet` (606 plays), keyed by the
row's exact float32 bytes. Columns: `model, key, x (list[f32]), pred (list[f32])`.

- **Boosters.** sportsdataverse-data release `nfl_model_artifacts` (nfl-data's gated refits, registrations
  R1 and R2 in its `models/fourth_down/`), as cached 2026-12-03 under `<cache_dir>/models/nfl_model_artifacts/`:
  `fd_model.ubj` sha256 `a14f3e1e71fbed464efa2eb49c3ba1cddaa4591266f14ba956ac903a2c9f0052`, `wp_model.ubj` sha256
  `912dacb9d8c106faac271d600c42d8dc08014561599ee3ed0fc7b66c4b9de21c`. (Until 2026-12-03 these were the
  `nfl_4th_down_models` pair, `74020522…` and `56444fc0…`.) The local-only test
  `test_nfl4th_replay_was_recorded_from_the_cached_boosters_local_only` fails when the cached boosters
  change; re-record then.
- **Recorded** 2026-12-23, for the punt table of #1837 (xgboost 3.3.0, polars 2.2, Python 3.13) from the sdv-py root with
  `PYTHONPATH=. uv run --frozen --all-extras python tests/nfl/fixtures/record_nfl4th_replay.py`. That
  needs the boosters in the local model cache and never downloads them. The replayed scores equal the
  live scores on all 606 plays.

### Overtime fourth downs (`overtime_fourth_downs.parquet`)

Read by `tests/nfl/test_nfl_fourth_down.py` (the `overtime` tests): every overtime row (`qtr > 4`) of the 84
games of 2019-2025 with an overtime fourth-down decision (a run, pass, punt or field goal on 4th down), 1,936
rows, 172 decisions. Overtime rows alone are enough: the possession number reads only them. `game_id` is a
String and `play_id` a Float64, as in nflverse.

- **Two accuracies.** `wp` / `vegas_wp` are nflverse's own, from nflfastR's overtime model (#644);
  `_ot_wp.ot_win_probability` reproduces `vegas_wp` on all 1,684 valued rows to 3e-8. The tests value
  each realized branch at the next snap's spot and clock and compare with that snap's `vegas_wp`: 138
  agree to 7e-9, against a 1e-6 tolerance.
- **Left out by the tests:** the 6 penalty snaps (the spot and the down are the penalty's), three plays that
  ended the game tied on the clock (2019_01_DET_ARI, 2022_13_WAS_NYG, 2025_04_GB_DAL), and go or
  missed-kick outcomes whose next snap nflverse spots elsewhere than the play implies (one turnover on
  downs a yard off; misses away from nfl4th's 8 yards behind the line).
- **Recorded** 2026-12-15 from the nflverse `play_by_play_{season}` releases (`nflverse/nflverse-data`
  tag `pbp`, read through `load_nfl_pbp`) with `uv run python tests/nfl/fixtures/record_overtime_fourth_downs.py`
  (a capture, not a regenerator: a rerun after nflverse republishes may pick up changed values).

### Overtime tries (`overtime_tries.parquet`, `overtime_tries/`)

Read by `tests/nfl/test_nfl_fourth_down.py` (the overtime try tests): every overtime row (`qtr > 4`) of the 4
games of 2019-2025 with an overtime try, 98 rows, 7 tries (2025_09_JAX_LV, 2025_12_NYG_DET, 2025_13_DEN_WAS,
2025_16_LA_SEA). A try follows an overtime touchdown only when the touchdown does not end the game, under the
both-possess rule: the postseason from 2022 (no postseason overtime touchdown has had a try yet) and the regular
season from 2025. `vegas_wp` on a try row is nflverse's own, from nflfastR's overtime model (#644); the tests
reproduce it on all 7 tries to 1e-9.

- **Recorded** 2026-12-15 from the nflverse `play_by_play_{season}` releases (read through `load_nfl_pbp`) with
  `uv run python tests/nfl/fixtures/record_overtime_tries.py` (a capture, not a regenerator).
- `overtime_tries/summary_401772931.json.gz`: ESPN's game summary of 2025_13_DEN_WAS (both teams scored an
  overtime touchdown), fetched 2026-12-15 from `site.api.espn.com/.../nfl/summary?event=401772931` without the
  news, article, video, broadcast, standings and injury keys. It sits in a subfolder so the whole-game oracle
  suite (`tests/nfl/_whole_game.py`, which globs `summary_*`) does not pick it up.

## ESPN Total QBR slice (`espn_qbr_2023_slice.parquet`, task 2.7)

The oracle for the NFL QBR feature order (`tests/nfl/test_qbr_oracle.py`, gap-C-083): 573 rows x 11
columns, one per quarterback-game ESPN rated in 2023 (regular season and playoffs).

- **ESPN Total QBR** (`qbr_total`, `season_type`, `player_id`, `passer`): nflverse's `espn_data` release
  asset `https://github.com/nflverse/nflverse-data/releases/download/espn_data/qbr_week_level.parquet`, as
  read by `load_nfl_espn_qbr([2023], summary_type="week")` on 2026-10-11.
- **Model inputs** (`qbr_epa`, `pass_epa`, `rush_epa`, `sack_epa`, `pen_epa`, `spread`): `NFLPlayProcess` run
  offline (devel-nfl a345c60771 plus the R795-1 empty-group fix, #802) over nfl-raw's 286 committed 2023
  ESPN summaries (`sportsdataverse/nfl-raw` @ 4f85a779, `nfl/espn/raw/2023/<game_id>.json.gz`, added in
  3ecf9147), read back from `advBoxScore["pass"]`. The inputs do not depend on the feature order; 401616889
  (the Pro Bowl Games) has no passing box and is skipped.
- **Join**: ESPN game id plus first initial + last name, case and punctuation folded ("B.Purdy" ==
  Brock Purdy, "C.Stroud" == C.J. Stroud); all 573 ESPN rows matched, one row each.
- **Recorded** 2026-10-11 with `PYTHONPATH=. uv run --frozen --all-extras python
  tests/nfl/fixtures/record_espn_qbr_2023_slice.py <nfl-raw>/nfl/espn/raw/2023` (about 5 minutes on 6
  processes; never loads a download-on-demand model). The first recording (#795, at ece03537a6) is
  superseded: merged PRs had since moved every EPA input.
- **Re-record** whenever a merged PR moves an `exp_qbr` input (the EPA, the weights, the QBR aggregate), and
  re-pin the floor in `test_qbr_oracle.py` to the measured value.

## Other files

- `plays_401872922.json.gz`, `box_401872925_espn_trimmed.json.gz`: see the tests that read them.
- `athlete_refs_401872922.json.gz`: the Core v2 `$ref` payloads (`sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/athletes/<id>`) of the 7 athletes in `plays_401872922.json.gz` that the summary's athlete lookup misses, keyed by `$ref` URL; one request each, 2026-10-11, whole payloads. Read by `tests/football/test_play_participants_resolve.py` (supp-007).
- `fox/`, `nfl_cbs/`, `yahoo_nfl/`: provider captures with their own READMEs where present.
- `kickoff_misfiled_401326517_trimmed.json.gz` (task 2.21, read by `test_kickoff_net_spot_is_the_receivers_next_snap`):
  the ESPN summary of 401326517 (2021 week 13, PHI @ NYJ) from the nfl-raw library
  (`nfl/espn/raw/2021/401326517.json.gz`, nfl-raw commit 5ca32021, 2026-09-14), trimmed to the same keys as the
  whole-game captures. It is NOT one of them (the name keeps it out of the `summary_*` glob): ESPN files the
  touchback kickoff 1442 between two PHI snaps of one drive, the case the kickoff net-spot possession check covers.
- `kickoff_onside_400554238_trimmed.json.gz` (task 2.21 / R810-3, read by
  `test_kickoff_kicking_team_recovery_ends_at_the_kickers_snap[onside]`): the ESPN summary of 400554238
  (2014 week 4, TEN @ IND; nflverse 2014_04_TEN_IND) from the nfl-raw library
  (`nfl/espn/raw/2014/400554238.json.gz`, nfl-raw commit f2d99262, 2026-09-14), trimmed the same way and
  likewise outside the `summary_*` glob. Play 568 is an onside kick IND recovers (nflverse epa -3.798).
- `half_end_try_320923022_trimmed.json.gz` (read by `test_nfl_half_end_try_wp.py`): the ESPN summary of 320923022
  (2012 week 3, PHI @ ARI), fetched live from the URL above on 2026-12-25 and trimmed to the same keys, outside the
  `summary_*` glob. Arizona's fumble-return touchdown ends the first half and Arizona receives the second-half kickoff.
- `kickoff_reversed_recovery_301114003_trimmed.json.gz` (task 2.21 / R810-3, read by
  `test_kickoff_reversed_recovery_stays_the_receivers_ball`): the ESPN summary of 301114003 (2010 week 10,
  MIN @ CHI; nflverse 2010_10_MIN_CHI) from the nfl-raw library (`nfl/espn/raw/2010/301114003.json.gz`,
  nfl-raw commit 56da67ca, 2026-09-14), trimmed the same way. Play 3734 is a kickoff whose fumble recovery by
  the kicking team was REVERSED (nflverse epa 0.399).
- `no_week_200109016_trimmed.json.gz` (read by `test_header_without_week.py`): the ESPN summary of 200109016
  (DAL @ MIN, the 1999 NFC wild card, `season.type` 3), fetched from the Site v2 summary URL on 2026-12-07 18:29 UTC and
  trimmed to the same keys, outside the `summary_*` glob. Its header has no `week` and ESPN charted no plays.

## Overtime rule sets (C-M6)

One committed regular-season overtime capture inside each NFL overtime rule set, cut where the code's
behavior changes (`sportsdataverse/nfl/model_vars.py` `OVERTIME_FORMATS`; the rule ids are
plain labels for the NFL rule changes); `tools/check_ot_era_captures.py` checks them. All are ESPN summaries from
`https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<game_id>`, trimmed
(`summary_<id>_trimmed.json.gz`).

| rule set | rule id | capture | game |
|---|---|---|---|
| <2012, sudden death | before `nfl-2012-overtime-modified-sudden-death-regular-season` | 260917021 | NYG @ PHI, 2006 week 2, 30-24 in overtime |
| 2012-24, modified sudden death | `nfl-2012-overtime-modified-sudden-death-regular-season` | 401547449 | LAR @ IND, 2023 week 4, 29-23 in overtime |
| 2025+, both teams possess | `nfl-2025-overtime-both-possess-regular-season` | 401772636 | ATL @ IND, 2025 week 10, 25-31 in overtime |

Other overtime captures: 271209010 (SD @ TEN, 2007 week 14), 401671835 (DEN @ CIN, 2024 week 17).
`nfl-2017-overtime-ten-minutes` changes only the period length (read by the overtime WP model, not by these captures' checks). The
quality-program ledger wrote the sets as <2017 / 2017-23 / 2024+; the catalog dates the
regular-season both-possess rule 2025 (2024 still played the 2012 rule). The 2012 cut is guarded only at
season granularity: the nearest captures are 2007 and 2023, so moving the boundary anywhere in 2008-2022
changes no capture's set until a 2012-16 overtime capture is committed.

## Games that end on a try (`try_endings/`, task 2.2)

Two untrimmed ESPN Site v2 summaries whose last real play is a scored try, copied from
`nflverse-dev/nfl-raw` `nfl/espn/raw/<season>/<game_id>.json.gz` (nfl-raw commit 4f540c18, 2026-09-14;
source `https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<game_id>`). They sit
in a subdirectory so the whole-game captures above (`summary_*` in this directory) do not pick them up.

| game | last play | why |
|---|---|---|
| 291122008 | `Extra Point Good` ("J.Hanson extra point is GOOD") | R832-3: the try that ends the game keeps its own EPA (nflfastR `sp == 1`) |
| 271021004 | `Two Point Pass` (scoringPlay True) | the same on a two-point try |

## Touchdown-flag residuals (`td_flag_residuals/`, task 2.20)

Five untrimmed ESPN Site v2 summaries, copied from `nflverse-dev/nfl-raw`
`nfl/espn/raw/<season>/<game_id>.json.gz` (nfl-raw commits 044caca9 and, for 271209034 / 291129016, 4f540c18, 2026-09-14; source
`https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<game_id>`), each holding a row
the task 2.5 touchdown rule got wrong (review PR-808, R808-2/3/4) or one task 2.20 must keep (review PR-840, R840-1/2). The oracle is nflverse
(`nflverse-dev/nfl-data` `python/data/pbp_<season>.parquet`, joined on `game_id` + `play_id`).

| game (nflverse) | play | ESPN type / scoringPlay | nflverse `touchdown` / `rush_touchdown` / `epa` | finding |
|---|---|---|---|---|
| 311218002 (`2011_15_MIA_BUF`) | 3112180024175, R.Bush 76-yard run, "TOUCHDOWN NULLIFIED by Penalty" (excessive celebration, enforced on the kickoff) | `Rushing Touchdown` / True; next row the try, a scored `Extra Point Good` | 1 / 1 / 6.450 | R808-2 |
| 291126008 (`2009_12_GB_DET`) | 2911260083341, fumble-return TD reversed on challenge into a safety | `Safety` / True | 0 / 0 / -0.438 (`safety` 1) | R808-3 |
| 401671715 (`2024_12_DAL_WAS`) | 4016717152262 (short of landing zone), 4016717154728 (onside kick) | `Kickoff Return Touchdown` / False | 0 / 0 / 0.926, 1.419 | R808-4 |
| 291129016 (`2009_12_CHI_MIN`) | 2911290162862, C.Taylor 20-yard run, "TOUCHDOWN NULLIFIED by Penalty" (offensive holding); ESPN's score reads 27 the row before and 24 on it | `Rushing Touchdown` / True; next row a `Penalty`, no try | 0 / 0 / 0.474 | R840-2 |
| 271209034 (`2007_14_TB_HOU`) | 2712090341856, A.Davis 97-yard kickoff return TD; ESPN's 2007 text is the bare "Kickoff" | `Kickoff Return Touchdown` / False | 1 / 0 / 6.057 (`return_touchdown` 1) | R840-1 (the 2009 floor) |

## Era play order (`era_play_order/`, task 2.19)

Nineteen ESPN Site v2 summaries from `nflverse-dev/nfl-raw` `nfl/espn/raw/<season>/<game_id>.json.gz` (source
`https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<game_id>`), trimmed to the same keys as
the whole-game captures, read by `tests/nfl/test_nfl_era_play_order.py`. The oracle is nflverse
(`nflverse-dev/nfl-data` `python/.cache/nflverse_pbp/pbp_<season>.parquet`, joined on `game_id` + `play_id`).

| game (nflverse) | nfl-raw commit | play | ESPN | nflverse | finding |
|---|---|---|---|---|---|
| 260910005 (`2006_01_NO_CLE`) | 704bd9ad | 2797 / 2819 / 2843 (Q3, 2:00-1:11) | period 4 / 3 / 4 | `qtr` 3 / 3 / 3 | R832-10 (lower only) |
| 261119022 (`2006_11_DET_ARI`) | 704bd9ad | 1809 / 1838 / 1913 / 1937 | two pairs labelled Q3 on Q2 drives | Q2, punt ends at 4:54 on ARI 14, EPA +1.430044 | #971 |
| 270930001 (`2007_04_HOU_ATL`) | a62f3dfb | 1000, punt at 14:37, next row Q1's late "End Period" | period 2 | `qtr` 2 | R832-10 (End-row guard) |
| 271111013 (`2007_10_CHI_OAK`) | 4f540c18 | 1856, Q3 opening kickoff after "End of Half", before a Q2 timeout | period 3 | `qtr` 3 | R832-10 |
| 281005009 (`2008_05_ATL_GB`) | 4b1d90b6 | 1872, Q3 opening kickoff between two Q2 timeouts | period 3 | `qtr` 3 | R832-10 (clock check) |
| 401030749 (`2018_08_IND_OAK`) | d0480d17 | 906, a Q2 snap whose id sorts among Q1 rows | period 2 | `qtr` 2 | R832-10 (season floor) |
| 301107009 (`2010_09_DAL_GB`) | 56da67ca | 1557, GB recovers DAL's kickoff fumble and scores | `Kickoff Return Touchdown` | `epa` -7.672 | R831-6 |
| 280921001 (`2008_03_KC_ATL`) | 4b1d90b6 | 594, KC's bare "Punt" from its 33 (nflverse: 52 yards to ATL 15, returned to the ATL 8); ESPN's end is 1 yard from ATL's goal | `Punt`, end `yardsToEndzone` 1; ATL's next snap at 92 | `epa` 1.240 | EX-2.19-a (task 2.24: a pre-2009 punt ends at the receiver's next snap) |
| 261113029 (`2006_10_TB_CAR`) | 704bd9ad | 386, CAR's bare "Punt" at 7:26 of Q1 (nflverse: 44 yards to the TB 5, returned to the 17); the next row in id order is TB's 416 at 11:45, a snap from before the punt | `Punt`, end `yardsToEndzone` 83 (TB's next snap, 428 at 7:15) | `epa` -0.119 | EX-2.19-a (task 2.24: a next snap filed earlier in the half is not the punt's end) |
| 281109021 (`2008_10_NYG_PHI`) | 4b1d90b6 | 3307, D.Hixon's 73-yard punt return "TOUCHDOWN NULLIFIED by Penalty" (holding) | `Punt Return Touchdown`, `td_play` false | `touchdown` 0, `epa` -1.690 | R856-1 (`def_score` needs the TD to stand) |
| 271223008 (`2007_16_KC_DET`) | 4f540c18 | 1912, KC's bare "KickOff" at 0:23 of Q2, a touchback; ESPN's end clock (1:08) is a timeout row filed after it | `Kickoff`, start 0:23 / end 1:08 | `touchback` 1, `epa` 0.000 | R856-2 (owner ruling: EP_end at the start clock) |
| 400791544 (`2015_01_MIA_WAS`) | d433655e | 2058, A.Franks kicks into the end zone at 0:27 of Q2, "Touchback."; ESPN's end clock 0:00 | `Kickoff`, end clock 0 (end clamped to the 99) | `touchback` 1, `epa` -0.127 (owner model 0) | R856-15 (text touchback at the spot) |
| 401127996 (`2019_12_DET_WAS`) | 96b91e56 | 1913, M.Prater kicks into the end zone at 0:14 of Q2, "Touchback."; ESPN's end clock 0:00 | `Kickoff`, end clock 0 (end clamped to the 99) | `touchback` 1, `epa` -0.067 (owner model 0) | R856-15 |
| 291203002 (`2009_13_NYJ_BUF`) | 044caca9 | 3741, NYJ's fair-caught punt at 2:39 of Q4; ESPN files "Timeout #3 by BUF at 03:25" after it, then BUF's sack at 2:32 | `Punt`, end clock 205 s (the timeout row's) | next play at `half_seconds_remaining` 152, `epa` -0.458 | R971-3 (task 2.25: a punt ends at its next snap's clock) |
| 271021019 (`2007_07_SF_NYG`) | 4f540c18 | 2661, NYG's punt at 9:01 of Q3, blocked out of its end zone for a safety; the next play is NYG's free kick | `Blocked Punt`, `scoringPlay` false, end `yardsToEndzone` 99 | `safety` 1, `epa` 0.624 | R971-4 (task 2.25: a punt's next play is not a kickoff); task 2.28 (an unscored safety, from the score and the free kick) |
| 251030010 (`2005_08_OAK_TEN`; `notext_` prefix: the 2005 feed carries no play text, which the football source contract vetoes) | a62f3dfb | 1409, OAK's punt at 7:05 of Q2; nflverse: A.Jones' 82-yard return "TOUCHDOWN NULLIFIED by Penalty" | `Punt Return Touchdown`, no text, `scoringPlay` false, score 12-17 before and after, next row a pass | `touchdown` 0, `epa` 1.334 | task 2.28 (a pre-2009 return typed a touchdown with no try after it is not one) |
| 281012016 (`2008_06_DET_MIN`) | 4b1d90b6 | 923, "Dan Orlovsky tackled in end zone by Jared Allen." at 0:21 of Q1 | `Safety`, `scoringPlay` true, text without the word "safety" | `safety` 1, `epa` 0.230 | task 2.28 (a scored "Safety" row takes the -2 overlay whatever its text) |
| 400874522 (`2016_01_TB_ATL`) | eb7830dc | 79, D.Freeman's run to the ATL 20 at 14:20 of Q1 | `Rush`, TB's score 0 -> 2 -> 0 over 58 / 79 / 100; ATL snaps next from its own 20 | `safety` 0, `epa` -0.770 | task 2.28 (an untyped safety needs a free kick next) |
| 271216005 (`2007_15_BUF_CLE`) | 4f540c18 | 961, T.Edwards' pass at 14:15 of Q2; the next row is 996, B.Moorman's intentional safety (ESPN `Safety`, scored) | `Pass`, CLE's score 3 -> 5 on it (a row early); 996 starts at the BUF 24 (`yardsToEndzone` 76) | `safety` 0 (996: 1), `epa` -0.474 | task 2.28 (an untyped safety's free kick is from the kicker's 20) |

## Receiver targets (`box_convention/`)

ESPN Site v2 summaries of two 2026 week-10 games, fetched 2026-11-19 from the URL above (one request each) and trimmed
to the same keys as the whole-game captures: 401873053 (NE @ DET, three interceptions "intended for" a receiver;
"T.DeVito pass incomplete short left.") and 401873055 (CAR @ NO, an incompletion whose text ends "has returned to the
game."). `nflverse_targets_2026_w10.csv` is nflverse's `load_player_stats(2026, "week")` for week 10 (read 2026-11-19),
every player with a target on the four teams: `player_id`, `player_display_name` and `targets`, plus the `game_id`,
the ESPN `team_id` and the box's spelling of the name (`receiver_player_name`), joined by first initial and surname.
Four more are trimmed the same way from `nflverse-dev/nfl-raw` (`nfl/espn/raw/<season>/<game_id>.json.gz` at
`1782be66`): 320909007 (2012 PIT @ DEN, receivers spelled out), 401326443 (2021 TEN @ IND, a fumble on an
interception return), 401326410 (2021 TB @ PHI, a lateral on an interception return) and 321230025 (2012 ARI @ SF,
"Pass intended for A.Roberts" on a completion to S.Kelemete).
`tests/nfl/test_nfl_receiver_targets.py` reads them. They sit in a subdirectory, so the whole-game oracle does not pick
them up.

## Roof without a venue id (`roof/`)

One ESPN Site v2 summary from `nflverse-dev/nfl-raw` (commit c5bc873c) `nfl/espn/raw/2004/240926011.json.gz` (source
`https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=240926011`), trimmed to the same keys as the
whole-game captures, read by `tests/nfl/test_nfl_pbp_game_state.py::test_pre_2006_dome_game_scores_as_a_dome`. It
sits in a subdirectory so the whole-game oracle (which globs `summary_*` at the top level) does not pick it up.

| game (nflverse) | ESPN `gameInfo.venue` | nflverse `roof` / `stadium` | pins |
|---|---|---|---|
| 240926011 (`2004_03_GB_IND`) | absent (no id; ESPN ships venue ids from 2006) | `dome` / RCA Dome | `_nfl_roof` falls back to `model_vars.home_team_roof("IND", 2004)` |

## Box-score conventions (`box_convention/`)

ESPN Site v2 summaries of three 2026 week-10 games, fetched 2026-11-19 from the URL above (one request each) and
trimmed to the same keys as the whole-game captures. `tests/nfl/test_nfl_box_convention.py` reads them, and ESPN's
own `boxscore` in each is the oracle. They sit in a subdirectory, so the whole-game oracle does not pick them up.

| game_id | away @ home | pins |
|---|---|---|
| 401873053 | NE @ DET | R.McCreary's 22-yard return of a T.DeVito interception, out of NE's `off_yards`; four kneels |
| 401873059 | MIA @ IND | Daniel Jones' two kneels on his rushing line |
| 401873060 | MIN @ GB | GB 223 gross / 164 net passing (`pass_yards_net`) |

## Lateral credit names (`lateral_names/`)

Two 2024 games from `nflverse-dev/nfl-raw` (commit f5b5269e): the Site v2 summary `nfl/espn/raw/2024/<game_id>.json.gz`
(source `https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<game_id>`), trimmed to the same keys
as the whole-game captures, and the core play items `nfl/espn/plays/2024/<game_id>.json.gz` (source
`https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/events/<game_id>/competitions/<game_id>/plays`), as
stored. `tests/nfl/test_nfl_lateral_full_names.py` processes them offline the way the nfl-data build does. They sit in a
subdirectory so the whole-game oracle does not pick them up.

| game_id | play | pins |
|---|---|---|
| 401671772 | "B.Purdy pass short left to R.Bell ... Lateral to E.Saubert" | the catcher (R.Bell, 4372063) keeps the credit and reads "Ronnie Bell" |
| 401671642 | "J.Goff pass short left to A.St. Brown ... Lateral to J.Williams" | id 4374302 reads "Amon-Ra St. Brown", not the text's "A.St. Brown" |

## Participant slots (`participant_slots/`)

Three 2025-26 games fetched 2026-11-30 for `tests/nfl/test_nfl_participant_slots.py`. They sit in a subdirectory so
the whole-game oracle does not pick them up. 2026_03_LAC_BUF (ESPN 401872953) carries what the 2014-2024 view captures
lack: holder and snapper participants (4 kicks), and two fumbles the replay reversed, for which ESPN lists no fumbler.

| file | source | shape |
|---|---|---|
| `summary_401872953_trimmed.json.gz` | `https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=401872953`, trimmed to the whole-game captures' keys | |
| `participants_401872953.parquet` | `espn_nfl_play_participants(401872953)` (the live list form: `{role}_player_ids` / `_names` are lists), the `play_id` and `*_player_id(s)` / `*_player_name(s)` columns | 159 x 77 |
| `players_401872953.parquet` | `load_nfl_players()` rows whose `espn_id` the participants list: `gsis_id`, `espn_id`, `display_name`, `short_name` | 74 x 4 |
| `nflverse_2026_03_LAC_BUF.parquet` | `load_nfl_pbp([2026])` rows of the game: `game_id`, `play_id` (Int64), `desc` and the slot `*_player_id` columns | 175 x 13 |
| `summary_401772839_trimmed.json.gz`, `participants_401772839.parquet`, `players_401772839.parquet`, `nflverse_2025_03_LA_PHI.parquet` | 2025_03_LA_PHI (ESPN 401772839), the same four sources: two field goals "is BLOCKED (J.Carter)" with no ESPN blocker; the players rows also cover the box score's athletes | |
| `summary_401772887_trimmed.json.gz`, `participants_401772887.parquet`, `players_401772887.parquet`, `nflverse_2025_12_MIN_GB.parquet` | 2025_12_MIN_GB (ESPN 401772887), the same four sources: a muffed punt the kicking team recovers, which ESPN does not type as a punt | |

## Non-play rows with a stale `posteam` (`nfl_model_pbp/`)

`nonplay_stale_posteam_2026.parquet` (354 x 29), read by `tests/nfl/test_wp_nonplay_stale_posteam.py`: games
2026_01_ATL_PIT and 2026_01_CHI_CAR from the released `sportsdataverse/sportsdataverse-data` asset
`nfl_model_pbp/model_pbp_2026.parquet` (asset updated 2026-11-29T23:44:34Z, read 2026-12-01). Both `END QUARTER 2`
rows carry the first half's last possession team as `posteam` while their filled-up `wp` is the second-half
kickoff's, which belongs to the other team (one stale team is home, one away). Columns: the inputs `_derive_wpa` /
`_add_wp_post` read (`game_id`, `play_id`, `season`, `qtr`, `down`, `play_type`, `desc`, `posteam`, `defteam`,
`home_team`, `away_team`, `home_score`, `away_score`, `sp`, `complete_pass`, `kickoff_attempt`,
`extra_point_attempt`, `two_point_attempt`, `score_differential_post`, `wp`, `vegas_wp`), the released derived values
as `released_home_wp`, `released_vegas_home_wp`, `released_wpa`, `released_home_wp_post`, `released_away_wp_post`,
and nflverse's `home_wp`, `vegas_home_wp`, `wpa` for the same plays as `nflverse_*` (from
`nflverse/nflverse-data` `pbp/play_by_play_2026.parquet`, asset updated 2026-12-01T05:30:59Z; whole-number Float64
`play_id` cast to Int64 before a left join on `game_id`, `play_id`).

## Schedules for `nfl_predict_games` (`market_schedules/`)

Recorded by `record_market_schedules.py`. `nflverse_schedule_2024.parquet` is week 1 of `load_nfl_schedule([2024])`;
`espn_schedule_2024.parquet` is the same week of `espn_nfl_schedule` plus the Pro Bowl (an unrated pairing), with ESPN's
Int64 ids and its `LAR` / `WSH`; `ratings_2024.parquet` is the `nfl_ratings(2024)` columns the predictor reads.

## `old_penalty_wording.json`

Six real 2002–2004 fouls in ESPN's old wording ("5 yard penalty on Carolina.") and a 2021 defensive hold, each
with the rows from the play before it to the next snap, from games parsed at sdv-py abd28b43.

## `same_series_after_holding.json`

Play 4011280842578 (2019, "for 14 yards ... Offensive Holding") on 1st and 10 and the next two plays, from the game parsed at
sdv-py abd28b43.

## `nfl_air_yards_2026_01_CLE_JAX.json`

The NFL's charted air yards of every throw of 401872922 by GSIS play id, null where none was charted: `air_yards` of its
`pass_attempt == 1 and sack == 0` rows in the `nfl_model_pbp` release's 2026 file, read 2026-12-26. Read by
`tests/football/test_usage_adot_rz_share.py`.

## Declined beside enforced (`declined_beside_enforced/`)

Two 2026 games, each with a snap wiped out by an enforced foul while a second foul on it was declined: 401873142 (BUF @ DEN,
play 401873142771) and 401873146 (TB @ ATL, play 4018731461038). Fetched from the summary URL above on 2026-12-31, one
request each, and trimmed to the same keys. Read by `tests/nfl/test_nfl_declined_beside_enforced.py`.

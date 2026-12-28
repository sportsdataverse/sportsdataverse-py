<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [HockeyTech games with their box scores](#hockeytech-games-with-their-box-scores)
  - [2026–27 forward check](#202627-forward-check)
    - [December 2026](#december-2026)
    - [December 15–17, 2026](#december-1517-2026)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# HockeyTech games with their box scores

The shared inventory in `tests/hockeytech/shot_panels.py` pins games by league and game ID.
The original canonical record covers the 17 historical games and 20 season openers.
Each December window has its own 20-game record. To add a window, register its IDs and give its
canonical totals a separate test. The recursive scan checks membership and duplicates.
Each count uses only the IDs assigned to that panel.

Seventeen finished games, one gzipped JSON each (`{league}_{game_id}.json.gz`), saved live on 2026-12-24 by `_capture.py`
through `hockeytech_api`. `tests/hockeytech/test_shot_tables.py` builds the shot, team and goalie tables from the
play-by-play and compares them with the box score; `test_strength.py` replays the penalties of four of them.

| key | feed | what is kept |
|---|---|---|
| `pbp` | `statviewfeed` / `gameCenterPlayByPlay` | every play; birth dates and portrait links dropped |
| `summary` | `gc` / `gamesummary` | the date, season, team ids and team names `enrich_pbp` reads |
| `box` | `gc` / `gamesummary` | `goalies` (each stint), `shotsByPeriod`, `goalsByPeriod`, `penaltyshots`, `shootout` |

| league | game | why |
|---|---|---|
| AHL | 1028742 | penalty shot, short-handed goal, empty-net goal |
| AHL | 1027826 | overtime goal |
| AHL | 1028197 | shootout |
| AHL | 1027696 | 2025 playoffs, three overtimes |
| AHL | 1027260 | no goals until the shootout |
| AHL | 1027384 | a goalie called off early and put back, for 3,211 seconds in all |
| AHL | 1027461 | a regular-season overtime goal at five against four, after two overlapping minors |
| OHL | 28211 | a goalie in for 13 seconds, both changes at one second |
| OHL | 28288 | overtime goal |
| OHL | 28455 | shootout, two penalty shots, one wide |
| OHL | 28209 | a goalie whose shots carry another id than the goalie changes |
| QMJHL | 31937, 31961, 31944 | regulation, overtime goal, shootout |
| ECHL | 24320, 25334, 24823 | regulation, overtime goal, shootout after a seven-minute overtime |

## 2026–27 forward check

The `2027/` subdirectory holds another 20 games captured on 2026-12-25 UTC. For each league, take
the first five finals from the season-ending 2027 schedule ordered by `game_date` and then `game_id`.
The schedule uses the ending year. The enriched `game_season` is the calendar year of the game (2026).
The fixture test pins each feed's season ID and all 20 game IDs. To repeat the selection, run
`uv run python tests/fixtures/hockeytech/shot_games/_capture.py --forward`.

Shots and goals match in every period for all 40 team boxes. Each goalie’s seconds, shots and goals
also match. The 1,180 shots include six goals into an empty net, which carry a fixed value. The 1,174
remaining shots were scored with the shipped booster trained through the season ending in 2026.
There were no penalty shots. Five AHL and five QMJHL shootout attempts fall outside the box totals.
The 114 separate goal records describe the scoring shots and are never counted twice.

| League | Season ID | Shots | Empty-net goals | Model rows | Goals on model rows | xG | Brier | Log loss |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AHL | 94 | 288 | 3 | 285 | 25 | 32.425380 | 0.077941 | 0.275374 |
| ECHL | 78 | 288 | 3 | 285 | 27 | 25.993111 | 0.085406 | 0.316009 |
| OHL | 88 | 286 | 0 | 286 | 24 | 28.590023 | 0.069457 | 0.248254 |
| QMJHL | 214 | 318 | 0 | 318 | 32 | 32.848231 | 0.083026 | 0.282719 |

Every scored shot had coordinates. The AHL had 16 and ECHL 15 missing values in each of
`seconds_since_last`, `distance_from_last`, `last_x`, `last_y` and `last_same_team`. The OHL had 164
and QMJHL 213 missing values in `last_same_team` alone. No other model input was null. The booster
handles missing features directly, so no shots were dropped for missing inputs.

Run `uv run pytest tests/hockeytech/test_shot_tables.py` to replay the boxes, missing-input counts and
per-shot losses (natural log). Five early games per league do not establish full-season calibration or
replace the training gate's league-specific baseline comparison. No coefficients were fitted here.

### December 2026

The `2027/december/` panel contains the first five December finals in each league, ordered by
`game_date` and `game_id` before reading the boxes. The schedule and capture fields match the
opening panel. Captured 2026-12-26 UTC via the same public endpoints. Repeat the selection with
`uv run python tests/fixtures/hockeytech/shot_games/_capture.py --december`.

All 20 games matched the published period totals and goalie stints. Of 1,196 shots, 11 empty-net
goals took the fixed value. The remaining 1,185 all entered the booster. No games or model shots
were excluded. The four prior-event fields listed above were missing together in the
counts below. Only `last_same_team` had additional missing values.

| League | Shots | Empty net | Model rows | Goals | xG | Brier | Log loss | Prior event missing | Same team missing |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AHL | 290 | 2 | 288 | 37 | 28.654039 | 0.107399 | 0.359434 | 16 | 16 |
| ECHL | 301 | 1 | 300 | 36 | 28.487854 | 0.097899 | 0.332142 | 16 | 16 |
| OHL | 330 | 4 | 326 | 28 | 34.507898 | 0.075923 | 0.274698 | 1 | 193 |
| QMJHL | 275 | 4 | 271 | 33 | 28.850708 | 0.095604 | 0.309376 | 0 | 174 |

For example, the AHL went from 25 goals against 32.43 expected in the opening sample to 37
against 28.65 expected in December. All four Brier scores increased. Five games per period are
too few to conclude a season-wide change or to recalibrate the model.

### December 15–17, 2026

The third window uses the first five 2026–27 finals in each league from
December 15 onward, in the same schedule order. The window was selected
before scoring. All 20 boxes and goalie stints reconcile. The 1,212 shots
include nine empty-net goals at fixed value and no penalty shots. All
1,203 remaining shots entered the shipped booster. Captured 2026-12-28 UTC.
Use the same command with the `--late` flag to reproduce the captures.

| League | Dates | Empty net | Model shots | Goals | xG | Brier | 95% interval | Log loss |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| AHL | Dec 15 | 4 | 273 | 30 | 27.017 | 0.089793 | 0.057469–0.125965 | 0.313408 |
| ECHL | Dec 15–16 | 1 | 258 | 21 | 23.259 | 0.071723 | 0.058034–0.083638 | 0.251750 |
| OHL | Dec 16–17 | 1 | 351 | 35 | 38.021 | 0.086048 | 0.060585–0.118860 | 0.297162 |
| QMJHL | Dec 16–17 | 3 | 321 | 41 | 36.514 | 0.104582 | 0.083286–0.126269 | 0.347233 |

The percentile intervals enumerate all 3,125 ordered five-game bootstrap
draws per league. Each draw divides total squared error by total model
shots. Relative to early December the Brier score improved in the AHL and
ECHL and worsened in the OHL and QMJHL. These short windows describe
game-to-game variation and provide no basis for changing model weights.

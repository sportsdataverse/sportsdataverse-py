---
title: Migrating to 0.2.0
sidebar_label: Migrating to 0.2.0
sidebar_position: 2.5
description: "The breaking changes in sportsdataverse-py 0.2.0, with before and after code and how to migrate."
---

# Migrating to 0.2.0

0.2.0 is the first stable release since 0.1.4 (0.1.5 was never published; its changes ship in 0.2.0); the
`0.2.0b1` pre-release came before it. Upgrade with `pip install -U sportsdataverse`. The sections below take the
breaking changes most code meets one at a time: what changed, who is affected, a before/after snippet and how
to migrate. [Since the beta](#since-the-beta) lists the ones 0.2.0 made after `0.2.0b1`. The full lists are the
**Breaking changes** groups of the [0.2.0 release notes](https://py.sportsdataverse.org/CHANGELOG) and the
[0.2.0b1 release notes](https://py.sportsdataverse.org/changelog-archive#020b1-release-october-26-2026), which
are the source of record.

Most code is affected by at most two of them: the [Int64 ids](#ids-are-int64-at-the-parser-boundary)
and the [polars 2 floor](#polars-2-is-required). Read those first.

In the snippets, `# 0.1.x` marks code that shows the old behavior (it is not meant
to be run against 0.2.0) and `# 0.2.0` marks the replacement.

## Since the beta

0.2.0 made these breaking changes after `0.2.0b1`. Each bullet says what to change.

- **ESPN basketball pbp:** `espn_mbb_pbp()`, `espn_nba_pbp()`, `espn_wbb_pbp()` and `espn_wnba_pbp()` return the
  release play-by-play frame; see [the section below](#espn-mbb--nba--wbb--wnba-pbp-return-the-release-frame).
  (#1045, #1048)
- **PWHL / HockeyTech pbp:** live `pwhl_pbp` and every `<league>_pbp` return `x_coord` / `y_coord` in feet; the raw
  600x300 canvas stays in `x_coord_original` / `y_coord_original`. Drop any manual `/3 - 100` conversion. (#1049)
- **NFL Shield pbp (`nfl_model_pbp`):** `drive_start_yard_line` / `drive_end_yard_line` are nflverse's text
  (`"BAL 20"`), drive transitions use nflverse's codes, team columns name LV / LAC / LA in every season and playoff
  weeks run 18-22. Republish every season together; never mix them. (#1028)
- **Basketball RAPM:** plain RAPM fits at one ridge penalty per league (`RAPM_PENALTY`: NBA 2,683, WNBA 1,931), so
  values fit before are not comparable with these. (#1121)
- **CFB playoff seeds:** `cfb_playoff_seeds` without `season`, and `sim`-keyed standings, use the 2026 CFP rule and
  the current conference tiebreakers; pass `season=2025` for the previous ones. `CONFERENCE_TIEBREAKERS` values are
  season-scoped epoch lists (`{"from", "rungs", "pool"}`), not rung lists. (#1058)
- **CFB ratings:** `efficiency_ratings` / `cfb_ratings` run the `cfb_adjusted_epa` fit and leave score-margin garbage
  time out (the input needs `period` and `pos_score_diff_start`); `CFB_CONSTANTS` are refit and
  `RatingsConfig.min/max_competitive_wp` are removed. (#1296, #1300)
- **NBA draft model:** `nba_draft_model` and `nba_rookie_projection` project from the draft pick, one row per
  drafted pick; combine data is no longer read, `draft_prob` is gone and a non-NBA `league` raises. (#1322)
- **NCAA basketball scrapers:** a custom `fetcher=` passed to the play-by-play drivers must accept
  `fetch_game_pbp(id, force=True)`. (#1406)
- **NBA / WNBA raw store:** read-only mode with no store root raises `RawStoreMissError` instead of fetching live,
  and a read-only `compile_nba_season` with no captured leaguegamelog raises. (#1406)
- **NBA / WNBA / G League stats pbp:** `enhanced_pbp_from_payload` orders rows within a clock tick by v3 `actionId`,
  not `actionNumber`, so row order and `order_index` change in every season until it is republished. A substitution
  typed between a trip's free throws moves just before the last one and is flagged in the new `order_repair`
  column; a few other rows go back to the position they were typed in. Don't join old and new rows on
  `order_index`. (#1473, #1485, #1494, #1498)
- **ESPN Core v2 injuries:** `espn_<league>_player_injuries` takes a required `season`, requests the seasoned path
  (the unseasoned one answered 404) and returns one row per report ESPN currently lists. Pass `season=`. (#1484)
- **ESPN Core v2 injuries, removed:** `espn_<league>_player_injuries` is gone for mls, ligamx, ucl, uel, nwsl, wc,
  wwc, college_baseball, college_softball and cfl, whose route answered HTTP 500 or lists no athletes.
  `espn_<league>_injuries` (the league's feed) remains, but on 2026-12-05 it returned no entries for the CFL and
  soccer, and HTTP 500 for college baseball and softball. (#1508)
- **ESPN Core v2 teams:** `espn_<league>_teams_core` names its team URL column `$ref`, not `team_$ref`, adds
  `count` and `page_count`. Rename `team_$ref` in your code. (#1484)
- **ESPN HTTP 400s:** a 400 whose message names a "query param" as not supported raises `ValueError`, like any bad
  request; it was `NoDataError` (#1526, #1540). A 400 saying a resource is "not supported" (probabilities for an NHL,
  soccer or unstarted game; all-time leaders outside the four pro leagues) raises `NoDataError`, not `ValueError`
  (#1224): catch each where you caught the other. `espn_<league>_players_index(active=True)` in the 30
  league prefixes that reject `active` is one case: catch `ValueError`, or drop `active`.
- **CFB / NFL processed pbp:** `yds_penalty` is `Int64`, like the other yardages; it was a numeric `String`. Drop
  any cast you applied. The NFL `PIPELINE_VERSION` change makes cached `build_nfl_season` frames rebuild. (#1544)
- **NHL in-game win probability:** `in_game_features` and `nhl_in_game_win_prob` need a `period` column and raise
  `ValueError` without one; `in_game_features` adds `reg_sec_remaining` and `is_overtime`. Pass `period`. (#1622)
- **ESPN basketball release ids:** `load_{mbb,nba,wbb,wnba}_game_rosters` `game_id`, `load_{mbb,nba,wnba}_rosters`
  and `player_core` `athlete_id`, and the crosswalk and `load_ncaa_{mbb,wbb}_*` `espn_*` ids are Int32 (they were
  String or Int64); the NBA and WNBA crosswalks' NBA / WNBA Stats ids are Int64. Drop the casts you added, and cast
  before concatenating with frames saved from 0.2.0b1. (#1044, #1047, #1186)
- **Football dtypes:** `fixed_drive`, `series` and `series_success` are Int64 in the ESPN NFL and CFB processors and
  the Shield pbp (they were Int32); `load_cfb_pbp` returns `id` and `sequenceNumber` as Int64 in every season. Cast
  saved frames before concatenating. (#1568, #1569, #1606)
- **NBA player props:** `player_rates` returns `games` as Int64 (it was UInt32). (#1122)
- **NFL ESPN `cpoe`:** in percentage points, `100 * (completion - cp)`, as nflfastR has it; it was a 0-1 difference.
  Multiply stored 0.2.0b1 values by 100 before comparing. (#1261)
- **MLB Statcast models:** `mlb_expected_stats`, `mlb_expected_home_runs`, `mlb_stuff_plus`, `mlb_command_plus`,
  `x_era`, `siera_like`, `mlb_pitch_era`, `mlb_fielding_oaa` and `mlb_catcher_framing` score the regular season only
  by default; pass `season_type="postseason"` for the playoffs. A frame without `game_type` (a Savant pull cached
  before 0.2.0) raises `ValueError`: re-pull it. (#1621)
- **Yahoo editorial feed, removed:** `yahoo_editorial_scoreboard`, `yahoo_editorial_boxscore` and
  `parse_yahoo_editorial` are gone (the feed answers 404); use `yahoo_scoreboard_game` and `yahoo_playbook_boxscore`.
  (#1250)
- **Yahoo errors:** `yahoo_cfb_scoreboard` raises `AssetFetchError` where it returned an empty frame, and
  `yahoo_cfb_player_season_stats` raises `ValueError` unless `qualified=False`. (#1516)
- **Release uploads:** `sportsdataverse_upload(..., overwrite=False)` raises when a data file already exists instead
  of replacing it; pass `overwrite=True` to replace. (#1399)

## Ids are Int64 at the parser boundary

**What changed.** The ESPN, NHL and HockeyTech parsers emit every `id` / `*_id`
column as `Int64`. Those columns used to be String, Int32, or Float64 where a
missing value passed through pandas. This covers the generated `espn_<lg>_<short>`
wrappers, the hand-written `espn_<lg>_schedule` / `espn_<lg>_teams` /
`espn_<lg>_game_rosters`, the ESPN injury and depth-chart snapshots, the ESPN
content parser, the NCAA ESPN crosswalks, the NFL processor (`*_player_id`,
`pos_team` and its lags and leads), the NHL API parsers, `nhl_player_props` /
`pwhl_player_props`, and every HockeyTech frame (PWHL and the 19 other leagues).
With `return_as_pandas=True` the same columns are pandas' nullable `Int64` (or
`int64[pyarrow]` for the Arrow-backed frames). A few ids are text by design and stay
String: ESPN's `now_id`, NHL stats-rest `formatted_season_id`, and NFL.com gsis ids
such as `"00-0034796"`. An id column holding a value that is not an integer keeps
its dtype and warns `SchemaDriftWarning`.

**Not yet covered:** the soccer leagues' `scoreboard`, `standings`, `summary`,
`teams_site` and `team_roster` wrappers and the cricket leagues' `scoreboard`,
`standings` and `summary` wrappers keep String ids in this release.

**Who is affected.** Anyone who compares an id to a string, joins a parser frame to
a String id, or stores these frames.

```python
# 0.1.x
props.filter(pl.col("player_id") == "8478402")
```

```python
# 0.2.0
import polars as pl
from sportsdataverse.nba import espn_nba_scoreboard

games = espn_nba_scoreboard(dates="20240317")
print(games.schema["game_id"])                      # Int64
games.filter(pl.col("home_id") == 19)               # compare to an int, not "19"
```

**How to migrate.**

- Compare ids to ints. If you need text, cast back with
  `pl.col("team_id").cast(pl.String)` (pandas: `.astype("string")`); an `Int64` id
  stringifies as `"123"`, never `"123.0"`.
- **Release loaders keep their published dtypes.** Several release files still
  carry String ids:
  `load_pwhl_pbp` (`team_id`, `player_team_id`, `home_team_id`, `away_team_id`,
  `game_season_id`), the PWHL box scores' `player_id`,
  `load_{mbb,nba,wbb,wnba}_rosters` (`position_id`, `status_id`) and `load_wbb_rosters`
  (`athlete_id`). Joining one of those to live parser output raises `SchemaError`, so
  cast first: `release.with_columns(pl.col("athlete_id").cast(pl.Int64))`. An Int32 id joins an
  Int64 one as it is. [IDs and joins](ids-and-joins.md) has a worked example.
- **`build_nfl_season` cache:** `PIPELINE_VERSION` went to 2 for this change (later
  changes raise it again), so per-game frames cached by an earlier version are rebuilt
  rather than mixed into a season with the new Int64 ids. Nothing to do.
- **Producers that store or republish these frames** should move the published ids
  to Int64 now, not back to String, and rewrite the stored history in one pass:
  - Deploy order: update (or pin) every producer that writes these frames first,
    then upgrade.
  - Stored history: cast the stored ids once (`pl.col(c).cast(pl.Int64)`) or rebuild
    every season before the first post-upgrade run. Otherwise `pd.concat` /
    `to_parquet` of the master fails on a mixed column, and
    `pl.concat(how="diagonal_relaxed")` silently turns the ids back into String.
  - RDS: `pyreadr.write_rds` cannot write a nullable `Int64` with a missing value.
    For that write only, cast the id columns to pandas' nullable `Int32` when every
    id fits in 32 bits (`df[id_cols] = df[id_cols].astype("Int32")`), otherwise to
    `float64`. The parquet stays Int64.
  - R packages: releases rebuilt from these parsers carry integer ids where hoopR,
    wehoop and fastRhockey document some of them as character. Republish every
    season in the same pass and update the R documentation.

## polars 2 is required

**What changed.** The runtime pin is `polars>=2.0,<3`. polars 1.x is no longer
supported, and the package may use 2.x-only API.

**Who is affected.** Environments that pin polars below 2.

```bash
# 0.1.x
pip install "sportsdataverse" "polars<2"
```

```bash
# 0.2.0
pip install -U "sportsdataverse" "polars>=2,<3"
```

**How to migrate.** Upgrade polars, then check your own code against the polars 2
upgrade guide. The changes that bite most often: `explode()` turns an empty list
into zero rows (pass `empty_as_null=` explicitly), casting a String column with
`.cast(pl.Date)` raises (use `str.to_date()`), `is_in` raises on an Int column
against a float list, and `pl.read_parquet` on a GitHub release URL fails with
HTTP 501 (pass `use_pyarrow=True`).

## Basketball pbp coordinates use the hoopR / wehoop frame

**What changed.** In `espn_{nba,wnba,mbb,wbb}_pbp` plays, `coordinate.x` /
`coordinate.y` keep their names but change meaning and dtype. They were ESPN's raw
feet (hoop at (25, 0)); they are now the full-court frame the hoopR / wehoop files
use (`x = y - 41.75`, `y = x - 25`, both negated on home-team plays), always
Float64. ESPN's values move to `coordinate.x.raw` / `coordinate.y.raw`
(`coordinate_x_raw` / `coordinate_y_raw` once snake-cased). On the NBA / WNBA free
throws that hoopR / wehoop's "Free Throw" match finds, the raw pair holds the pinned
(25, 13.75), as in the published files. The release converters
(`helper_<lg>_play_by_play`) rebuild from the raw pair, so a processed payload
converts once.

**Who is affected.** Shot charts and anything that reads `coordinate.x` /
`coordinate.y` as ESPN feet.

```python
# 0.1.x: ESPN feet
shots = plays.filter(pl.col("shootingPlay") == True).select("coordinate.x", "coordinate.y")
```

```python
# 0.2.0: ESPN feet are the .raw pair; filter out the missing-location sentinel
import polars as pl
from sportsdataverse.nba import espn_nba_pbp, nba_game_page

plays = pl.from_dicts(espn_nba_pbp(game_id=401585607, return_parsed=False)["plays"], infer_schema_length=None)
shots = plays.filter(
    (pl.col("shootingPlay") == True) & (pl.col("coordinate.x.raw") > nba_game_page.COORD_SENTINEL)
).select("coordinate.x.raw", "coordinate.y.raw", "coordinate.x", "coordinate.y")
```

**How to migrate.** Read the `.raw` pair where you wanted ESPN feet, or use the new
columns directly if you were converting to the hoopR frame yourself. ESPN's
missing-location sentinel reads about ±2.1e8 after the transform; filter on
`coordinate_x_raw > nba_game_page.COORD_SENTINEL` (the snake-cased name in the
processed frames).

## ESPN leaders return one row per athlete

**What changed.** `espn_<league>_leaders()` returns one row per athlete and stat
category (#1018). It used to return a single envelope row whose `pagination_*`,
`league_*` and `current_season_*` columns described the request, with the
athletes packed into one cell. Leagues without a leaderboard return zero rows.

**Who is affected.** Callers that read the envelope columns, or that unpacked the
`athletes` / `categories` cells themselves.

```python
# 0.2.0
from sportsdataverse.nba import espn_nba_leaders

leaders = espn_nba_leaders()                     # one row per athlete
raw = espn_nba_leaders(return_parsed=False)      # pagination and per-stat ranks
```

**How to migrate.** Drop the unpacking step. Read page counts and ESPN's
per-stat ranks from `return_parsed=False`.

## ESPN game rosters honor `raw=True`

**What changed.** `espn_<lg>_game_rosters(raw=True)` (mbb, wbb, nba, wnba, nfl, nhl,
cfb) returns the Core v2 competitors payload, a dict. `raw=` used to be accepted
and ignored, so it returned the parsed frame.

**Who is affected.** Callers that passed `raw=True` and used the result as a frame.

```python
# 0.1.x: raw=True returned the frame anyway
roster = espn_nba_game_rosters(game_id=401585607, raw=True)
```

```python
# 0.2.0
from sportsdataverse.nba import espn_nba_game_rosters

roster = espn_nba_game_rosters(game_id=401585607)               # the parsed frame
payload = espn_nba_game_rosters(game_id=401585607, raw=True)    # the raw dict
```

**How to migrate.** Drop `raw=True` where you want the frame.

## ESPN MBB / NBA / WBB / WNBA pbp return the release frame

**What changed.** `espn_mbb_pbp()`, `espn_nba_pbp()`, `espn_wbb_pbp()` and `espn_wnba_pbp()` return the
play-by-play frame the release publishes, the one `load_<lg>_pbp()` reads: snake_case columns, Int32
team / athlete / game ids, the Int64 play `id`, `game_date`, the hoopR / wehoop shot coordinates,
`athlete_name_{1,2,3}`, the rebuilt running score with `score_source`, columns in the release's
order, and a zero-row frame with the release's columns for a game with no play-by-play
(`playByPlaySource == "none"`) or 10 or fewer plays. They used to return a dict whose `plays` were dotted camelCase
records with String ids. The dict is still there with `return_parsed=False`, and `raw=True` is
unchanged. The WBB release's season-level win-probability columns are not added per game.

**Who is affected.** Callers that index the result (`["plays"]`, `["boxscore"]`, ...) or pass it
to `game_page_frames()` or a `helper_<lg>_play_by_play` / `_team_box` / `_player_box` converter.

```python
# 0.1.x
plays = pl.from_dicts(espn_mbb_pbp(game_id=401638637)["plays"], infer_schema_length=None)
```

```python
# 0.2.0
from sportsdataverse.mbb import espn_mbb_pbp

plays = espn_mbb_pbp(game_id=401638637)                        # the release frame
game = espn_mbb_pbp(game_id=401638637, return_parsed=False)    # the dict

from sportsdataverse.wnba import espn_wnba_pbp

plays = espn_wnba_pbp(game_id=401620238)                       # same for WBB / WNBA
```

**How to migrate.** Use the frame's snake_case columns, or add `return_parsed=False` where you
want the dict.

## ESPN schedules filter by season type

**What changed.** The six schedule copies that sent `seasonType` (NFL, NHL, WNBA,
NBA, MBB, WBB) now send `seasontype`. ESPN ignored the camelCase key, so
`season_type=` with `dates=YYYY&week=N` never filtered; it does now.

**Who is affected.** Callers passing `season_type=` to those schedules. The same
call returns different rows: only that season type.

```python
# 0.2.0: season_type=2 now really returns the regular season only
from sportsdataverse.nfl import espn_nfl_schedule

week1 = espn_nfl_schedule(dates=2024, week=1, season_type=2)
```

**How to migrate.** If you relied on the unfiltered rows, drop `season_type=`.

## Fox pbp splits the team from the player

**What changed.** In `fox_nfl_pbp` / `fox_cfb_pbp`, `play_team` is the club code of
the drive group the play is filed under (for example `"NYG"`). It used to hold the
name of the player Fox credits the play to, which moves to the new `play_player`
column.

**Who is affected.** Anyone reading `play_team` from the Fox pbp.

```python
# 0.1.x: play_team held a player name
pbp.select("play_team")
```

```python
# 0.2.0
from sportsdataverse.nfl import fox_nfl_pbp

pbp = fox_nfl_pbp("11052")               # a Fox Bifrost event id
pbp.select("play_team", "play_player")   # club code ("BUF"), credited player
```

**How to migrate.** Rename your `play_team` reads to `play_player` where you meant
the player.

## Helpers report failed fetches

**What changed.** Two helpers no longer hide a failure:

- `nfl_players_crosswalk()` raises `AssetFetchError` when the nflverse players master
  cannot be fetched. It used to return a zero-row frame, which nulled every id in a
  join. An absent asset still gives zero rows, and a failed DynastyProcess load now
  warns (the yahoo / cbs ids are null).
- `nfl.update_config(cache_mode=...)` raises `ValueError` for a mode other than
  `"memory"`, `"filesystem"` or `"off"`. An unknown mode used to switch caching off
  silently.

**Who is affected.** Pipelines that called either and relied on the silent fallback.

```python
# 0.1.x: "disk" switched the cache off without a word
update_config(cache_mode="disk")
```

```python
# 0.2.0
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.nfl import nfl_players_crosswalk, update_config

update_config(cache_mode="filesystem")   # "memory", "filesystem" or "off"; anything else raises ValueError
try:
    xwalk = nfl_players_crosswalk()
except AssetFetchError:
    xwalk = None                          # the fetch failed: retry later, do not join on nulls
```

**How to migrate.** Catch `AssetFetchError` where you can retry, and fix any cache
mode string that was not one of the three.

## stats.ncaa.org failures raise the shared vocabulary

**What changed.** The stats.ncaa.org fetch layer raises `NoDataError` on a real 404
after one request, and `AssetFetchError` (naming which) for a banned or exhausted
proxy pool, an uncleared bm-verify challenge or the Terms gate. Both used to be
`RuntimeError`. A missing proxy configuration is still `RuntimeError`.

**Who is affected.** Code that caught `RuntimeError` around stats.ncaa.org calls.

```python
# 0.1.x (not run here: stats.ncaa.org bans cloud IPs)
try:
    pbp = ncaa_mbb_play_by_play([5254137])
except RuntimeError:
    ...
```

```python
# 0.2.0 (not run here: stats.ncaa.org bans cloud IPs)
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mbb import ncaa_mbb_play_by_play

try:
    pbp = ncaa_mbb_play_by_play([5254137])
except NoDataError:
    pbp = None          # the game page does not exist
except AssetFetchError:
    raise               # banned, challenged or out of proxies: the answer is unknown
```

**How to migrate.** Catch `AssetFetchError` (and `NoDataError` where a missing page
is expected) instead of `RuntimeError`.

## NCAA basketball scrapes raise instead of dropping games

**What changed.** `ncaa_{mbb,wbb}_play_by_play` and `ncaa_{mbb,wbb}_box_scores`
raise `AssetFetchError` when a fetch fails (a ban, an exhausted pool, an uncleared
challenge) instead of dropping that game, which made a ban read as a smaller season.
`errors="skip"` keeps going and adds a `scrape_status` column with one row per
dropped game saying why.

**Who is affected.** Season scrapes that expected a partial frame on failure.

```python
# 0.2.0 (not run here: stats.ncaa.org bans cloud IPs)
import polars as pl
from sportsdataverse.mbb import ncaa_mbb_box_scores

box = ncaa_mbb_box_scores([5254137, 5254138], errors="skip")
dropped = box.filter(pl.col("scrape_status").is_not_null())
```

**How to migrate.** Pass `errors="skip"` and read `scrape_status` if you want the
old keep-going behavior, with the drops now visible.

## NFL and CFB processed plays keep their documented Float64

**What changed.** Processed NFL and CFB plays keep the documented Float64 for the
EP/WP family, `first_down_prob`, `prob_2pt` and `drive_start`; they were Float32
when a model scored. No value changes. NFL `teamParticipants` has one struct field
order, and `create_box_score(plays_frame)` still reproduces `advBoxScore` exactly.

**Who is affected.** Code that asserted Float32 on those columns or concatenated
them with frames written by an earlier version.

```python
# 0.2.0
import polars as pl
from sportsdataverse.nfl import build_nfl_season

plays = build_nfl_season(game_ids=[401671889])
print(plays.schema["home_wp_before"])       # Float64
```

**How to migrate.** Cast stored Float32 history to Float64 before concatenating it
with new frames.

## The NFL QBR model checks its feature order

**What changed.** `sportsdataverse.nfl.model_vars.qbr_vars` is in the QBR trainer's
order (`qbr_epa`, `pass_epa`, `rush_epa`, `sack_epa`, `pen_epa`, `spread`), and
`nfl/models/qbr_model.ubj` is re-saved with those feature names (same trees). A frame
in the old column order raises instead of scoring permuted inputs.

**Who is affected.** Code that scores the bundled QBR model directly.

```python
# 0.2.0
from sportsdataverse.nfl.model_vars import qbr_vars

print(qbr_vars)   # ['qbr_epa', 'pass_epa', 'rush_epa', 'sack_epa', 'pen_epa', 'spread']
```

**How to migrate.** Select features with `qbr_vars` (`frame.select(qbr_vars)`)
rather than a hand-written column list.

## The current NFL season follows nflreadr's rule

**What changed.** The current season flips on the Wednesday after Labor Day, and
week 1 starts on the Thursday after it (nflreadr's rules). Earlier code read the week
one high in 2015-16, 2020-22 and 2026-27. `most_recent_nfl_season` and
`get_current_week` are now that one rule, so from September 1 to that Wednesday they
give the previous season (week 22), not the new one.

**Who is affected.** Jobs that run in early September and default to the current
season.

```python
# 0.2.0
from sportsdataverse.nfl import get_current_week, most_recent_nfl_season

print(most_recent_nfl_season(), get_current_week())
```

**How to migrate.** Pass the season explicitly in jobs that run between September 1
and the Wednesday after Labor Day.

## Provider jerseys and padded codes stay String

**What changed.** Columns whose values are codes, not numbers, keep their text:

- Basketball-Reference: `bref_team_roster()` returns `number` as String (was
  Float64), so Robert Parish's `"00"` is no longer `0.0`.
- Bart Torvik: `torvik_player_stats()` / `parse_torvik_player_stats()` return
  `number` as String (was Int64), so the `"00"` jerseys no longer merge into the `0`
  rows.
- 247Sports site pages: `primary_color`, `jersey` and `postal_code` are String (were
  Int64 when every value was digits); a (0, 0) `latitude` / `longitude` pair, 247's
  no-location sentinel, is null.
- KenPom: the jersey column is String on every page and renamed to `jersey`
  (`column_0` on the team pages, `column_0_rk` on the box pages).

**Who is affected.** Code that does arithmetic on jerseys or reads the old KenPom
column names.

```python
# 0.1.x
kenpom_team.select("column_0")
```

```python
# 0.2.0 (not run here: the KenPom pages need a subscription login)
kenpom_team.select("jersey")
```

**How to migrate.** Treat jerseys as text, and rename the KenPom column reads.

## PWHL player box returns skaters and goalies

**What changed.** `pwhl_player_box(game_id)` returns
`{"skaters": DataFrame, "goalies": DataFrame}`, as fastRhockey's `pwhl_player_box`
does. It used to return a single DataFrame, which was always empty.

**Who is affected.** Every caller of `pwhl_player_box`.

```python
# 0.1.x
box = pwhl_player_box(game_id)          # one (empty) frame
```

```python
# 0.2.0
from sportsdataverse.pwhl import pwhl_player_box, pwhl_schedule

game_id = int(pwhl_schedule(season=2025)["game_id"][0])
box = pwhl_player_box(game_id)
skaters, goalies = box["skaters"], box["goalies"]
```

**How to migrate.** Index the result by `"skaters"` or `"goalies"`.

## Spring football EP/WP refuses the CFL

**What changed.** `build_spring_football_pbp(..., league="cfl")` and
`enrich_spring_football_pbp(..., league="cfl")` raise `ValueError`. They used to
score CFL plays with the NFL EP/WP boosters, whose support is `yardline_100` 1-99
while a CFL field is 110 yards with three downs. No CFL pipeline ships.
`get_sf_constants("cfl")` still returns the descriptive CFL rule constants.

**Who is affected.** Anyone who built CFL EP/WP through these functions. Those
numbers were not meaningful.

```python
# 0.2.0
from sportsdataverse.football.spring_football_constants import get_sf_constants

cfl = get_sf_constants("cfl")    # the rule constants still work
```

**How to migrate.** Drop CFL from spring-football EP/WP runs. The UFL and XFL are
unchanged.

## Deprecations are removed in 0.4.0

Nothing deprecated in 0.2.0 breaks yet. Each name below still works, warns
`DeprecationWarning` naming its replacement, and is removed in 0.4.0, two minor releases on:

- the old package paths moved under `sportsdataverse.basketball`, `sportsdataverse.providers` and
  `sportsdataverse.analytics`;
- the 12 old `*_espn_ext` names of the wrappers renamed to `*_site`;
- 29 unread `sportsdataverse.config` release URLs;
- `dl_utils.ESPNHTTP` / `ESPNResponse`, the `df.janitor` case methods and
  `decorators.record_mem_usage` / `record_time_usage`;
- `espn_<lg>_teams.cache_clear()` and `sportsdataverse.scrape.ncaa.league_config`;
- `pwhl_team_ratings(league=...)`;
- the `load_nba_stats_*_v3` and four `load_wnba_stats_*` loader shims;
- `nba_rapm(alphas=)` (pass `alpha=`, or let `league_id=` pick the league penalty);
- the 40 `espn_<league>_player_news` wrappers, the 82 Core v2 cricket wrappers and the Site v2 team routes
  `espn_<league>_team_record`, `_team_injuries`, `_team_news`, `_team_transactions`, `_team_leaders` and
  `_team_history`.

The player-impact loaders' `darko_filtered_skill`, `darko_projected_rating` and `darko_projected_sd` columns are
aliases of the `boban_*` columns. Column aliases can't warn, so the recipe below won't flag them: rename them to
`boban_*` before 0.4.0 removes them.

**How to migrate.** Run your code with `python -W error::DeprecationWarning` (or
`pytest -W error::DeprecationWarning`) and follow each message.

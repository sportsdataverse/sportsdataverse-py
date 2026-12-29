---
title: Migrating to 0.3.0
sidebar_label: Migrating to 0.3.0
sidebar_position: 2
description: "The breaking changes in sportsdataverse-py 0.3.0, the defaults that move numbers, and how to migrate."
---

# Migrating to 0.3.0

0.3.0 follows 0.2.0 (December 11, 2026). Upgrade with `pip install -U sportsdataverse`. Coming from 0.1.x or the
0.2.0b1 beta? Read [Migrating to 0.2.0](migration-0-2-0.md) first; everything there still applies.

This page has two parts: what your [code has to change](#code-that-has-to-change), and the
[defaults that move numbers](#defaults-that-move-numbers) without an error. The full list is in the
[0.3.0 release notes](https://py.sportsdataverse.org/CHANGELOG), which are the source of record.

Comparing the eight largest leagues' namespaces with 0.2.0, no public function is gone, and one family of functions needs
its calls rewritten (`espn_*_game_propbets`, below). The other breaks are in what functions return.

In the snippets, `# 0.2.0` marks the old code and `# 0.3.0` its replacement.

## Code that has to change

### Whole numbers stay whole

**What changed.** A missing value no longer turns a whole-number column into decimals. The column is `Int64` with
nulls in polars, and nullable `Int64` in pandas. This covers the JSON and HTML parsers, the game, schedule and roster
readers, and the football extra-point, penalty and catch yardage. Release loaders, Statcast and the analytics
functions are unchanged. ([#1880](https://github.com/sportsdataverse/sportsdataverse-py/pull/1880))

**Who is affected.** Code that casts these columns from float, tests for `NaN`, or appends to frames saved with 0.2.0.

```python
# 0.2.0, pandas: a gap made the column float64
df["home_score"].isna() | (df["home_score"] == 21.0)

# 0.3.0, pandas: nullable Int64
df["home_score"].isna() | (df["home_score"] == 21)

# appending to a frame saved with 0.2.0
pl.concat([saved, new], how="vertical_relaxed")
```

### More ids are Int64

**What changed.** 0.2.0 left a few readers with text ids. These now return `Int64`:

- every `id` / `*_id` column of the ESPN soccer and cricket functions, and the ESPN ids of the three
  `soccer_espn_*_crosswalk` tables ([#2094](https://github.com/sportsdataverse/sportsdataverse-py/pull/2094));
- `event_id` and `player_id` in `espn_golf_leaderboard()` and `espn_golf_scoreboard()`
  ([#1859](https://github.com/sportsdataverse/sportsdataverse-py/pull/1859));
- `venue_id` in `load_mlb_park_dimensions()`. The published file changed, so this one applies to every version of the
  package ([#1812](https://github.com/sportsdataverse/sportsdataverse-py/pull/1812));
- `id_play` in `load_cfb_pbp_r()`, which was `Float64`
  ([#1926](https://github.com/sportsdataverse/sportsdataverse-py/pull/1926)), and `home_team_id` and
  `away_team_id`, which its files now store as text ([#2231](https://github.com/sportsdataverse/sportsdataverse-py/pull/2231));
- the ids, counts and indexes of `mlb_statcast_leaderboard_park_factors()`, which were text
  ([#1879](https://github.com/sportsdataverse/sportsdataverse-py/pull/1879)).

```python
# 0.2.0
matches.filter(pl.col("home_team_id") == "359")

# 0.3.0
matches.filter(pl.col("home_team_id") == 359)
saved = saved.with_columns(pl.col("home_team_id").cast(pl.Int64))  # a frame stored with text ids
```

### `espn_*_game_propbets` takes a sportsbook

ESPN's route is now one book's. `provider_id` comes before `cid`, so an old positional call sends the wrong value.
([#1676](https://github.com/sportsdataverse/sportsdataverse-py/pull/1676))

```python
# 0.2.0
espn_nba_game_propbets(event_id, cid)

# 0.3.0
espn_nba_game_propbets(event_id, provider_id=provider_id, cid=cid)
```

### Functions that return a different shape

| Function | 0.2.0 | 0.3.0 |
| --- | --- | --- |
| `espn_mlb_pbp()` | ESPN's summary dict | one row per pitch and play event; `raw=True` gives the dict ([#2022](https://github.com/sportsdataverse/sportsdataverse-py/pull/2022)) |
| `espn_*_player_bio()` | one frame | a dict of two, `team_history` and `awards` ([#1676](https://github.com/sportsdataverse/sportsdataverse-py/pull/1676)) |
| `espn_*_game_team_record()` | one row | one row per record: overall, home, road ([#1676](https://github.com/sportsdataverse/sportsdataverse-py/pull/1676)) |
| `espn_*_season_qbr()`, `_season_qbr_week()`, `_player_vs_player()`, `_game_leaders()` | stats in a string | one row per stat, or per category and leader ([#1676](https://github.com/sportsdataverse/sportsdataverse-py/pull/1676)) |
| Yahoo's tennis functions | one row per tournament | one row per match; `return_parsed=False` gives the payload ([#1881](https://github.com/sportsdataverse/sportsdataverse-py/pull/1881)) |
| `yahoo_playbook_league_odds(league="ncaaf")` | one row, every game in one cell | one row per game ([#2104](https://github.com/sportsdataverse/sportsdataverse-py/pull/2104)) |
| `yahoo_playbook_golf_tournament()` | a frame of stat types | a dict, `stat_types` and `events` ([#1879](https://github.com/sportsdataverse/sportsdataverse-py/pull/1879)) |
| `mlb_play_by_play()` and other Stats API tables | lists as Python text | lists as JSON text: `json.loads`, not `ast.literal_eval` ([#1951](https://github.com/sportsdataverse/sportsdataverse-py/pull/1951)) |

### College football penalty yards have a sign

`yds_penalty` and `penalty_yards_signed` are positive when the defense committed the foul and negative when the offense
did. The yards themselves do not change. Take the absolute value for the old meaning, and don't mix rows from both
versions in one sum. ([#1676](https://github.com/sportsdataverse/sportsdataverse-py/pull/1676))

```python
# 0.3.0: yards walked off, whichever side fouled
plays.with_columns(pl.col("yds_penalty").abs())
```

### MLB baserunning needs the whole Statcast row

`advancement_opportunities()` and `mlb_baserunning_value()` raise `ValueError` when the inning, outs or score columns
are missing, naming them. Keep those columns when you prune the feed. The first returns six kinds of play instead of
three, and every baserunning and stolen-base value changes: `sb_run_value` is now what the runner's attempts came to,
outs included, and `sb_runs_above_expected` compares that with the odds.
([#1763](https://github.com/sportsdataverse/sportsdataverse-py/pull/1763))

### One constant is gone

`mbb_college_season.FIELD_SIZE` (68) is removed, because the size of the NCAA tournament field depends on the season.
([#2138](https://github.com/sportsdataverse/sportsdataverse-py/pull/2138))

```python
from sportsdataverse.mbb.mbb_college_season import tournament_field_size

tournament_field_size(2027, "mens")   # or "womens"
```

### Saved win expectancy tables have to be rebuilt

`leverage_index()` and the other readers of a `build_we_table()` table raise `ValueError` on one saved with 0.2.0, because
the table now keeps seven-inning games and extra innings apart. Build it again. For a season with seven-inning games, pass
`results=` to `leverage_index()` too. ([#2154](https://github.com/sportsdataverse/sportsdataverse-py/pull/2154))

## Defaults that move numbers

These change values without asking you to change code. Compare or store the numbers only with others from the same version.

**Hockey**

- **Shot model:** the RAPM, WAR, special-teams, unit-rating and goals-saved functions and `nhl_shot_value()` score shots
  with `nhl_shot_quality()`. Pass `xg_model="v1"` for `nhl_xg()`. The new model needs more play-by-play columns and names any that are
  missing. The PWHL doesn't change. (#2070)
- **Goals per win:** `nhl_skater_war()` divides by 6.081, not 6.596, so every `war` is 8.5% larger. (#2133)
- **Pregame tables:** the settings behind `nhl_predict_games()` are refitted, and `nhl_player_projection()` now reads age.
  (#2125, #2132)
- **HockeyTech clocks** (PWHL, AHL and the others): `clock` was a minute low on whole minutes, and `sec_from_start` started
  over at the third overtime. Frames you saved won't match new ones. (#1929)
- **PWHL levels:** `pwhl_predict_games()` and `pwhl_game_total()` expect 4.84 goals a game, not 5.20, and the ratings of
  `pwhl_team_ratings()` shift by a constant. `pwhl_player_props()` moves by about 0.01. `home_win_prob` stays. (#2183)
- **Lines and pairs:** `nhl_unit_ratings()` and `pwhl_unit_ratings()` count 5-on-5 only. `strength_states=None` counts
  every situation. (#1929)

**Basketball**

- **NBA win probability during a game:** `nba_in_game_win_prob()` and `score_win_prob(league="nba")` use a formula of the
  lead, the clock and the pregame chance, not boosted trees. The biggest changes are in games with a heavy favorite,
  where the old model all but ignored the score. Excitement and win probability added change with it. (#2222)
- **NCAA tournament field:** `project_bracket()` and `season_bracketology()` use the season's own field size, 76 teams in
  2027, not always 68. Pass `field_size=68` for the old one. (#2138)
- **College season win probability:** `build_mbb_season_wp()` and `build_wbb_season_wp()` start from the prior-blended
  projection. `pregame="weekly"` keeps the old number. (#2167)
- **College play-by-play files:** the win probabilities in `load_mbb_pbp()` and `load_wbb_pbp()` start from the
  prior-blended pregame number too, in every version of the package. Download again any file from before December 29,
  2026. (#2215)
- **Older NBA and WNBA games:** `nba_rated_priors()` and `nba_pregame_projections()` now rate 1,373 games that had no
  probability, because two sources spelled a team differently. (#2207)
- **Tempo and pace:** college `adj_tempo` is per 40 minutes, and NBA and WNBA `adj_pace` per regulation game: overtime is
  scaled out. (#1677)
- **College possessions:** `ncaa_mbb_possessions()` and `ncaa_wbb_possessions()` keep a possession whose five players are
  not all known, with nulls. `drop_unknown_players=True` drops it. (#1783)
- **Dated ratings:** `nba_decay_rapm(asof=...)` fits at the league's fixed penalty.
  `alphas=oracle_rapm_alphas(n)`, from `sportsdataverse.nba.nba_rapm_variants`, restores the grid. (#2109)
- **Player value:** college player WAR no longer counts overtime minutes twice, and `proj_soph_value` in
  `nba_rookie_projection()` is 4.68% higher for every pick. (#1677, #1676)
- **Point spread:** `game_spread` is ESPN's home line in every season, negative when the home team is favored. Newer
  seasons had stored it without a sign. (#1675)

**Football**

- **Rebuilt college files:** every season of `load_cfb_pbp()` and of the tables built from it was rebuilt on December 28,
  2026, and `load_cfb_pbp_r()` for 2014 to 2025 on December 29. This applies to every version of the package: download
  saved files again. (#2231)
- **First downs:** `first_down_created` marks the play that gained the first down, as ESPN's box score counts it. It used
  to mean that the next snap was a first down, so it missed touchdowns. (#1681)
- **Third downs:** the curves behind `third_down_expected` are refitted. An NFL third and one is now expected to convert
  69% of the time, not 63%. (#1681)
- **NFL passing box:** `xComp`, `xCompPct` and `CPOE` are null when the feed gives air yards on completions only, as ESPN's
  does. (#1677)
- **College résumé:** `cfb_resume()` prices its reference teams with a margin width of 15.11 points, not 17.04, which moves
  `wins_above_bubble`, `win_quality`, `loss_quality`, `sos_*` and `record_difficulty_*`. (#1984)
- **Wins above a fixed rating:** `cfb_resume()` returns it as `wins_above_fixed_rating`. The old name, `wab`, is a copy
  that the next release drops. (#1675)
- **NFL punts:** the fourth-down punt table is fitted on 2010 to 2025, so punting looks slightly better, and every
  punter's net over expected falls by about a yard. (#1837)

**Baseball**

- **Win probability:** `mlb_win_expectancy()` starts every game at 0.5, and in `mlb_win_probability_added()` a game's last
  row is null. (#1796)
- **Postseason:** `load_mlb_wpa()` returns the postseason too, in every version of the package. Join `load_mlb_pbp()`'s
  `game_type` to tell the games apart. (#2142)
- **SIERA:** `siera_like` uses fitted coefficients; the old ones ran 0.86 runs low. (#2133)
- **College play types:** `parse_college_baseball_ncaa_pbp()` types runner outs `caught_stealing` or `pickoff`, not
  `out`. (#1844)

**Other**

- **ABA League:** `plus_minus` in `aba_box_teams()` is a decimal, as the site prints it. (#2030)
- **Proxies:** if you set `SDV_PY_PROXY`, the international basketball readers use it too. (#2014)

## Deprecations

Each of these answers with an error, or with no rows, at its source, so the function warns `DeprecationWarning` instead of
failing silently:

- **ESPN**, in every league: `espn_<league>_calendar`, which is `espn_<league>_calendar_site` in the leagues with their
  own calendar function (use `_league_calendar`), `_player_info` (use `_player_core`), `_season_draft_round_picks` (use
  `_season_draft_rounds`), `_game_scoringplays` (use `_summary`), `_season_freeagents` (use `_transactions`), and
  `_player_notes`, `_player_records` and `_league_notes`, which have no replacement.
- **NHL and MLB:** `nhl_where_to_watch`, `nhl_records_skater_career_leaders` and ten Stats API routes.
- **Yahoo:** `yahoo_common_pills` and `yahoo_consensus_rankings_php`.
- **Swiss hockey and Turkish basketball:** every `sihf_*` and `tbf_*` function. Both sites now refuse outside readers.

Everything deprecated in 0.2.0 still works and is [removed in 0.4.0](migration-0-2-0.md#deprecations-are-removed-in-040).

**How to migrate.** Run your code with `python -W error::DeprecationWarning` (or
`pytest -W error::DeprecationWarning`) and follow each message.

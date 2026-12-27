<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Validation harness, domain 2: scraping (`-raw` repos)](#validation-harness-domain-2-scraping--raw-repos)
  - [Goal](#goal)
  - [Sources (config, not code)](#sources-config-not-code)
  - [Checks (Tier 1, deterministic; `tools/validation/checks/raw_capture.py`)](#checks-tier-1-deterministic-toolsvalidationchecksraw_capturepy)
  - [Cost bounds](#cost-bounds)
  - [Baselines and the refresh guard](#baselines-and-the-refresh-guard)
    - [nhl_raw, 2026-12-16: the first 2026-27 sample](#nhl_raw-2026-12-16-the-first-2026-27-sample)
  - [CLI and cron](#cli-and-cron)
  - [Out of scope / follow-ups](#out-of-scope--follow-ups)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Validation harness, domain 2: scraping (`-raw` repos)

Register: ACC-2026-0253. Owner decision 2026-12-15: the next validation-harness
domain is scraping / `-raw`. The design was pre-approved, so this is the build
spec. (Earlier domains keep their specs in the gitignored `dev/specs/`; this one
lives next to the code so the cron's readers can find it.)

## Goal

Validate the committed per-game captures in the `-raw` repos for integrity,
completeness, schema drift and freshness, on the real captures, cheaply enough
for the weekly `validation-cron` (under about 15 minutes for every source).

## Sources (config, not code)

`tools/validation/raw_sources.json` registers each source: GitHub repo, local
checkout path under `$SDV_VALIDATION_RAW_ROOT`, league, the repo's own schedule
or manifest (path, format, id / season / date columns, the completed predicate)
and one or more capture families (directory, suffix, where the game id sits
inside a capture). A directory may contain `{season}` for season-partitioned
layouts; `schedule_id` and `inner_id_column` cover families keyed on another
schedule column (nfl-raw's Shield files are named by the nflverse id but carry
the Shield uuid). Adding a source is a config entry plus a baseline refresh.

Registered on 2026-12-15 (7 repos, 4 sports):

| source | repo | schedule | families |
|---|---|---|---|
| nba_raw | hoopR-nba-raw | `nba/nba_schedule_master.parquet` | `nba/json/final`, `nba/json/raw` |
| mbb_raw | hoopR-mbb-raw | `mbb/mbb_schedule_master.parquet` | final, raw |
| wnba_raw | wehoop-wnba-raw | `wnba/wnba_schedule_master.parquet` | final, raw |
| wbb_raw | wehoop-wbb-raw | `wbb/wbb_schedule_master.parquet` | final, raw |
| cfb_raw | cfbfastR-cfb-raw (the live repo; cfbfastR-raw's data stopped in Oct 2026) | `cfb/cfb_schedule_master.parquet` | final, raw |
| nfl_raw | nfl-raw | `nfl/espn/crosswalk/games.json` | `nfl/espn/raw/{season}/*.json.gz`, `nfl/raw/{season}/*.json` (Shield) |
| nhl_raw | fastRhockey-nhl-raw | `nhl/nhl_schedule_master.parquet` (R-written; loaded through pyarrow when polars rejects its metadata) | final, raw |

Added on 2026-12-22:

| source | repo | schedule | families |
|---|---|---|---|
| pwhl_raw | fastRhockey-pwhl-raw | `pwhl/pwhl_schedule_master.parquet`; `game_date` has no year (`"Wed, Nov 26"`), so `yearless_date_start_month` takes it from the END-year season and checks the weekday | final, raw |
| mlb_raw | baseballr-mlb-raw | `mlb/raw/manifest/{season}.csv`, one file per season; `keep` drops the game types the scraper never captures (spring training, exhibitions, All-Star) | `mlb/raw/statsapi/{season}/*.json.gz` |

Added on 2026-12-26 (ACC-2026-0416):

| source | repo | schedule | families |
|---|---|---|---|
| nba_stats_raw | hoopR-nba-stats-raw | `nba_stats/json/scheduleleaguev2/{season}.json`, regular season, playoffs, play-in and NBA Cup final | `playbyplayv3`, `boxscoretraditionalv3`, `boxscoretraditionalv3_period`, `boxscoresummaryv2`, `gamerotation`, `hustlestatsboxscore`, each `nba_stats/json/{endpoint}/{season}` |
| wnba_stats_raw | wehoop-wnba-stats-raw | `wnba_stats/json/scheduleleaguev2/{season}.json`, regular season and playoffs | the first four of those |

- The repos' own `*_stats_schedule_master.parquet` is not used: it is built from the game log, so it
  holds played games only, and a scraper that stopped would read as the off-season.
- A family's `ids` pattern leaves out captures of the game types `keep` drops. NBA preseason and
  All-Star games are saved in some seasons only (none of 2026-27's 67 preseason games).
- The WNBA's `gamerotation` (68 games of 2025 and 2026) and `hustlestatsboxscore` (310) have real gaps,
  so a completeness check would fail every week; neither is registered. Nor is the Commissioner's Cup
  final (`105...`), which the scraper has never saved.

Added on 2026-12-27:

| source | repo | schedule | families |
|---|---|---|---|
| ncaa_mbb_raw | ncaa-mbb-hoops-raw | `mbb/xwalk/espn_game_id/{season}.json` (contest ids and their ESPN game ids), linked to `mbb_raw` | `mbb/raw/{season}` (page bundles), `mbb/json` (parsed games) |
| ncaa_wbb_raw | ncaa-wbb-hoops-raw | the same under `wbb/`, linked to `wbb_raw` | the same under `wbb/` |
| ncaa_mfb_raw | ncaa-mfb-football-raw | `mfb/schedules/parquet/{season}.parquet`, linked to `cfb_raw` (`season_shift` 1: stats.ncaa.org calls the 2026 season 2027) | `mfb/raw/{season}`, `mfb/json` |

- **Why a second source.** The basketball repos refresh a season's schedule files before it starts, so during the
  season those hold neither contest ids nor results; the list that is current (`schedule_master.parquet`) has no
  dates, and is written by the scraper itself. A scraper that stopped would read as the off-season. A schedule's
  `link` takes dates and results from the ESPN schedule of a source registered here, by ESPN game id, and
  adds that schedule's games with no contest as rows without an id. Freshness then compares captures with games
  ESPN says were played. A `link` reads the other source's checkout, so the cron must have cloned it.
- **Games ESPN has and the store does not** (`raw_completeness`, kind `unlinked`), older than `freshness_days`.
  In season the basketball crosswalk is built from the parsed games, so a game the scraper never reached is
  usually not in it and the per-family completeness check cannot see it; this check can. ERROR for a lost day
  (a date with 5 or more games, half or more of them missing) and for a season total above `max_unlinked`
  (never below `UNLINKED_FLOOR`, 15 games); anything less is a WARN, because a few games never match between
  two sources. Season totals measured on 2026-12-27: men's 0 of 6,300 in 2025-26 and 8 of 2,757 in 2026-27,
  women's 12 of 6,030 and 0 of 2,622 (limit 1%; 0% to 0.55% in every season since 2009-10 but one), football
  26 of 1,677 and 4 of 1,659 (limit 2.5%; the ones looked up are crosswalk misses: the store holds the game without an ESPN id).
  The exception is real: 340 women's contests of 2024-25 have no ESPN id (5.8%). Football's schedule files carry
  no ESPN ids before 2025-26, so an `--as-of` before August 2026 reports that season as unlinked.
- **`known_missing`** names the completed games that can never be captured, each with its reason. Three men's
  games of 2025-26 have pages without a box score, which the scraper rightly refuses.
- `freshness_days` is 5 for basketball: between November 20 and December 23, 2026 the men's scraper took up to 4
  days to reach a game (one took 6), because each night has a cap.
- Until a season's first capture, `raw_freshness` counts the lag from that season's first game instead of last
  season's final, for every source: football's scraper can take three or four days to reach a game, so the Monday
  after Week 0 would otherwise report a lag of over 200 days.
- Known WARN: women's 2009-10 has no crosswalk, so its 5,399 parsed games read as not in the schedule.
- Not registered: `raw_tabs/` (its backfill is still running), `ncaa-softball-raw` (first capture under way, no
  game list yet), and the empty hockey and soccer repos.

## Checks (Tier 1, deterministic; `tools/validation/checks/raw_capture.py`)

Scope: the `scan_seasons` (2) latest seasons with a completed game on or before
`as_of` (default today, UTC).

1. **`raw_integrity`**. Every listed capture is non-empty, from the listing alone
   (git's empty-blob id), so this covers every file. Each sampled capture must
   parse (`.json` / `.json.gz`), not be an empty payload, and carry the id its
   filename names (or the schedule's `inner_id_column` value). ERROR.
   A family with a `final` config (`path` to the game state inside the capture,
   `in` its finished values) also gets an ERROR for a completed game whose
   capture was saved before the game ended; such a capture is left out of the
   drift check and of baselines. On 2026-12-22 this found MLB game 849817, a
   playoff game saved as a pregame shell; a scan of the whole 2026 season found
   two more (823543, 824785).
2. **`raw_completeness`**. Completed games of the scanned seasons dated before
   `as_of - grace_days` with no capture in a family: ERROR with the count and up
   to `missing_sample` ids. Captures newer than the whole schedule: ERROR (the
   schedule fell behind the scraper). Flat layouts compare numeric ids with the
   largest scheduled id; season-partitioned layouts flag every capture in a
   season directory newer than the newest scheduled season, which covers
   non-numeric ids such as nfl-raw's Shield `2026_18_TEN_HOU`. A flat layout
   with non-numeric ids cannot be ordered, so it gets no such check (no
   registered source has one). Other captures the schedule
   lacks, and completed games captured in one family but not its sibling: WARN,
   needs judgment (exhibitions, pre-schedule history and re-keyed games are real
   cases).
3. **`raw_schema_drift`**. Per family, top-level keys and, per object or list
   section, its child keys, each with JSON types (`number` merges int and float;
   `{}` and `[]` are `empty`; digit-only child keys such as
   `timeouts.{team_id}` collapse to `{id}`; for a list section a child is
   required of every element if every element always carried it, and of the list
   as a whole if some element always did). Compared with the committed
   baseline `tools/validation/checks/raw_baselines/<source>.json`:
   - a required key (present in every baseline file, baseline of at least 20
     files) that is missing, or a non-null value of a type the baseline never saw
     for that key: **ERROR when it persists**, that is, in at least half of the
     newest `sample_newest` sampled captures; otherwise WARN. Why the split: an
     upstream API or scraper change hits every capture after it, so it shows up
     in the newest captures, while ESPN's game-to-game variance (a game with no
     odds has no `pickcenter[].spread`, a game with no three-player play has no
     `participants.2.*` column) is scattered. On 2026-12-15 the scattered kind
     was the only kind present, in 3 sources, and gating on it would have filed
     an issue every week for data nobody can fix.
   - a key whose every baseline value had a concrete type that now holds only
     `null`, `{}` or `[]` (a section that emptied out): same persisting-ERROR /
     scattered-WARN rule.
   - a new key, or a first concrete type for a key the baseline only saw null or
     empty: WARN, needs judgment (nothing downstream reads it yet).

   Both the check sample and the baseline sample hold only completed games dated
   on or before `as_of`: a pregame capture (a preview with no plays or box
   score) would otherwise head the newest-first sample and read as missing keys.

   `tools/codegen/schemas/` was considered as the baseline and does not fit: it
   holds the column schemas of the *parsed* frames (`summary/<league>.yaml`
   lists `boxscore_player` columns and so on), not the key sets of the raw
   payloads the `-raw` repos commit (the `final` payloads are scraper output with
   their own keys such as `advBoxScore`, `game_rosters`, `processing_version`).
4. **`raw_freshness`** (every family). In season means some scheduled game
   is dated in `[as_of - freshness_days, as_of - grace_days]`. Off-season: INFO
   only, never an alarm. In season: if none of those games is marked completed,
   ERROR (the schedule stopped updating); otherwise ERROR when the newest
   captured completed game lags the newest completed game by more than
   `freshness_days` (3 for basketball and hockey, 8 for football). Two cases
   stop an empty window reading as the off-season:
   - captures newer than the whole schedule (check 2's schedule-behind
     signal): the schedule lost the current season (fastRhockey-nhl-raw on
     2026-12-15). Check 2 already reports that cause as an ERROR, so freshness
     reports INFO pointing at it: one cause, one ERROR. Per-family
     schedule-behind ERRORs of one source are merged into one for the same
     reason.
   - more days since the last completed game than the league's
     `max_offseason_days`: a scraper that builds its game list from the
     schedule stops with it, and both would otherwise read "off-season" forever.
     ERROR. The caps sit above the longest normal gap between consecutive
     completed-game dates in each repo's own schedule, 2015-2026, COVID-2020
     restarts excluded: NBA 133 -> 150, NHL 121 -> 150, MBB 220 and WBB 222 ->
     240, WNBA 253 -> 270, CFB 228 -> 245, NFL 222 -> 240 (the reasoning is
     repeated in `raw_sources.json`).

Each run ends with an INFO `raw_coverage` finding (commit, seasons, files
listed and read per family).

## Cost bounds

- Listings come from `git ls-tree HEAD` (trees only). In the cron each repo is
  a `git clone --depth 1 --filter=blob:none --sparse` with sparse-checkout in
  no-cone mode, so only the schedule and the sampled captures are fetched, in
  one batch each (`RawRepo.materialize`). Per-object lazy fetches measured
  2-5 s each on a residential link, so they are avoided.
- Reads per family: `sample_newest` (20) newest captures by game date plus
  `sample_random` (20) seeded by `as_of`, so successive runs rotate through the
  scanned seasons. The largest capture is a CFB `final` at about 4.7 MB, so a
  full run reads at most about 7 sources x 2 families x 40 files.
- Local wall time over all 7 checkouts on 2026-12-15: about 45 s.

## Baselines and the refresh guard

`python -m tools.validation.checks.raw_capture --refresh <source|all>` measures
`baseline_sample` (150) captures per family (the 20 newest plus 130 from a fixed
seed) and writes through `_refresh_guard.write_guarded` with the
`baseline_worse` comparator. Three kinds of change block the write until each
is explained and accepted with `--accept-worse[=families/<family>/top/<key>,...]`:

- a key or type the committed baseline has and the new measurement lacks;
- a gated share that falls from 1.0 (a key `present` or `always` in every file,
  or a concrete type seen in every file), because below 1.0 the drift check
  stops treating that key as required;
- a type added under a key the baseline already has (`added_types`), because a
  mixed-type key that gains a type stops flagging it as a type change, and a
  key that gains `null` or `empty` stops being checked for emptying out. A key
  new to the baseline is not blocked: it only silences its own "new key" WARN.

Changes in shares already below 1.0 gate nothing and move with every
re-sample, so they are written. A refresh therefore cannot silently drop a
field, stop checking one, or loosen one.

The 2026-12-15 re-measure after the completed-only sampling change was refused
for cfb_raw (17 values) and nfl_raw (46). Each removal was then checked against
every completed game of the scanned seasons (cfb raw 1,876 captures, nfl espn
543, nfl Shield 542):

| source / family | removed | completed games carrying it | decision |
|---|---|---|---|
| cfb raw | `predictor` (object) and its children | 0 | accepted: pregame-only |
| cfb raw | `standings.groups` as `empty` | 0 | accepted: pregame-only |
| cfb raw | `drives` as `empty` | 2 (401754622, 401778314) | restored (share 2/1,876) |
| cfb raw | `winprobability` as `empty` | 2 (401754622, 401778314) | restored (2/1,876) |
| cfb raw | `scoringPlays` as `empty` | 1 (401756879) | restored (1/1,876) |
| cfb final | `advBoxScore.st_returners` as `empty` | 3 of 200 sampled 2025-26 finals (401864524, 401858214, 401858316; round-2 review) | restored (0.015) |
| nfl espn | `predictor`, `ticketsInfo`, `lastFiveGames` and children; `gameInfo` as `empty` | 0 | accepted: pregame-only |
| nfl Shield | `summary`, `driveChart` as `null` | 0 | accepted: pregame shells only |

The four shares that fell from 1.0 are real game variance in completed games
and were accepted: cfb raw `scoringPlays[].scoringType` (0.9933); nfl espn
`pickcenter[].overOdds` / `overUnder` / `underOdds` (0.9908).

### nhl_raw, 2026-12-16: the first 2026-27 sample

Once the schedule master listed 2026-27 again (fastRhockey-nhl-raw #17), the check
read that season for the first time and raised three ERRORs. The NHL API had not
changed; the capture writer had. 2025-26 was captured by the R scraper, which padded
`details` and (in nearly every game) `pptReplayUrl` onto every play and turned the team stats into strings.
The Python scraper has written 2026-27 from its first game and stores the payload as
served. Evidence: the API today serves 2025021200 (an R capture) in the 2026-27 shape,
and so did `tests/fixtures/nhl_api_web/` on 2026-05-24.

The refresh from `1620dc7c` was refused for 8 values, each accepted by path:

| family | change | evidence | decision |
|---|---|---|---|
| final, raw | `team_box[].awayValue` / `homeValue` gain `number` | all 535 2026-27 raw captures; 0 of 1,394 2025-26 | accepted: as served |
| raw | `all_plays[].details` in every play: 1.0 -> 0.6467 | absent only on `period-start`, `period-end`, `shootout-complete`, `game-end`, which carry no details | accepted: as served |
| raw | `all_plays[].pptReplayUrl` in every play: 1.0 -> 0.6467 | served only on plays with a replay; null on 98% of 2025-26 plays | accepted: as served |
| final | `all_plays[].home_on_7` gains `string`, `home_on_7_id` gains `number` | 32 of 1,394 2025-26 finals, 13 of 535 2026-27 | accepted: rare in both seasons, missed by the first sample |

The two lowered `always` shares would have stopped the check noticing either key vanish from
raw plays altogether, because a list section gated only on `always`. It now also requires a
key with `present` 1.0 (some element carried it in every baseline file) somewhere in the list.
Two limits: a key that vanishes from most plays but stays on one still passes, and
`pptReplayUrl` is missing from every play of 4 of 1,929 captures, so it raises a scattered
WARN now and then.

No consumer breaks on the new shape. sdv-py's play-by-play, boxscore, landing and
right-rail parsers read 100 captures (40 of 2025-26, 60 of 2026-27) without an error, a
lost play or a nulled stat. fastRhockey-nhl-raw's parser rebuilds the committed final of
2026020535 exactly. The 2027 datasets published by fastRhockey-nhl-data have the same
types as 2026 in every shared column, and none lost values to the change.

## CLI and cron

- `python -m tools.validation.cli raw --source <name|all> [--as-of YYYY-MM-DD]
  [--root DIR] [--json]`; exit 1 on any ERROR, like `run`.
- `validation-cron.yml` clones each source sparsely, runs the CLI per source
  into `findings_<source>.json`, writes a `run_error` sentinel when the CLI
  leaves no valid JSON and a gated `run_skipped` WARN when the clone fails, and
  adds the sources to the aggregation step's list. The `-raw` sources are
  not ingested to the platform.

## Out of scope / follow-ups

- The `final` config is set for PWHL and MLB only; the other sources need their
  state path and finished values measured first.
- `raw_tabs/` in the NCAA basketball repos and `ncaa-softball-raw`: register them once their first capture is done.
- The `pff-*` repos are config entries once their manifest is mapped.
- A Tier-2 reviewer for the needs-judgment WARNs (orphans, scattered drift)
  could reuse `sdv-harness-triage`.

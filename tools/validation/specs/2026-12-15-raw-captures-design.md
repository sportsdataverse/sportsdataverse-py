<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Validation harness, domain 2: scraping (`-raw` repos)](#validation-harness-domain-2-scraping--raw-repos)
  - [Goal](#goal)
  - [Sources (config, not code)](#sources-config-not-code)
  - [Checks (Tier 1, deterministic; `tools/validation/checks/raw_capture.py`)](#checks-tier-1-deterministic-toolsvalidationchecksraw_capturepy)
  - [Cost bounds](#cost-bounds)
  - [Baselines and the refresh guard](#baselines-and-the-refresh-guard)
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

## Checks (Tier 1, deterministic; `tools/validation/checks/raw_capture.py`)

Scope: the `scan_seasons` (2) latest seasons with a completed game on or before
`as_of` (default today, UTC).

1. **`raw_integrity`**. Every listed capture is non-empty, from the listing alone
   (git's empty-blob id), so this covers every file. Each sampled capture must
   parse (`.json` / `.json.gz`), not be an empty payload, and carry the id its
   filename names (or the schedule's `inner_id_column` value). ERROR.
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
   required only if every element carries it). Compared with the committed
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
   `freshness_days` (3 for basketball and hockey, 8 for football). An empty
   window with captures newer than the whole schedule (check 2's
   schedule-behind signal) is an ERROR, not the off-season: the schedule lost
   the current season (fastRhockey-nhl-raw on 2026-12-15).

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
`baseline_worse` comparator. Two kinds of change block the write until each is
explained and accepted with `--accept-worse[=families/<family>/top/<key>,...]`:
a key or type the committed baseline has and the new measurement lacks, and a
gated share that falls from 1.0 (a key `present` or `always` in every file, or
a concrete type seen in every file), because below 1.0 the drift check stops
treating that key as required. Shares already below 1.0 gate nothing and move
with every re-sample, so their changes are written. A refresh therefore cannot
silently drop a field or stop checking one.

The 2026-12-15 re-measure after the completed-only sampling change was refused
for cfb_raw (17 values) and nfl_raw (46) and accepted after review: every
removed key was pregame-only (`predictor`, `ticketsInfo`, `lastFiveGames`,
empty `drives` / `scoringPlays` / `winprobability`, null Shield `summary` /
`driveChart`), and the four shares that fell from 1.0 were real game variance
in the new sample (cfb `scoringPlays[].scoringType` 0.9933; nfl
`pickcenter[].overOdds` / `overUnder` / `underOdds` 0.9908).

## CLI and cron

- `python -m tools.validation.cli raw --source <name|all> [--as-of YYYY-MM-DD]
  [--root DIR] [--json]`; exit 1 on any ERROR, like `run`.
- `validation-cron.yml` clones each source sparsely, runs the CLI per source
  into `findings_<source>.json`, writes a `run_error` sentinel when the CLI
  leaves no valid JSON and a gated `run_skipped` WARN when the clone fails, and
  adds the sources to the aggregation step's list. The platform-ingest step is
  untouched (another branch is editing it).

## Out of scope / follow-ups

- Checked 2026-12-15 and not registered, because each needs new code (the
  owner allowed config-only additions):
  - fastRhockey-pwhl-raw: `pwhl/pwhl_schedule_master.parquet` stores
    `game_date` without a year (`"Fri, Apr 3"`), so due dates and freshness
    need a season-aware date parser. Its layout (`pwhl/json/{final,raw}/{id}.json`)
    and `game_status` values (`Final`, `Final OT`, `Final SO`, ...) fit otherwise.
  - baseballr-mlb-raw (mid-migration by lane G; read only from `origin/main`):
    there is no single schedule file. The manifest is one CSV per season
    (`mlb/raw/manifest/{season}.csv`, columns `game_pk`, `game_date`, `season`,
    `status_code`, `statsapi_path`, ...), so it needs CSV and multi-file
    schedule support. Captures are `mlb/raw/statsapi/{season}/{game_pk}.json.gz`,
    which the season-partitioned family config already handles. Measure its
    baselines only from seasons already pushed to `origin/main`.
- hoopR-nba-stats-raw and the `ncaa-*` and `pff-*` repos are config entries once
  their schedule or manifest is mapped.
- A Tier-2 reviewer for the needs-judgment WARNs (orphans, scattered drift)
  could reuse `sdv-harness-triage`.

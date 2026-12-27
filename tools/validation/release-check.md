<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Offline release checks](#offline-release-checks)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Offline release checks

Use this for two-team games, on one league, season and level at a time. It reads local, aligned
Parquet files and writes a new report directory. It has no release or database
credentials and makes no network requests.

Run from the repository root. Supply the actual full commit IDs of the
producer and installed library. The model identifier is optional.

```sh
python -m tools.validation.release_check \
  --dataset mbb-2026 --producer "$PRODUCER_SHA" --library "$SDV_SHA" \
  --baseline previous.parquet --candidate candidate.parquet \
  --official independent-box.parquet --finals completed-schedule.parquet \
  --stats fgm fga --out reviews/mbb-2026-team
```

- Use one game_id per completed game in finals. An independent schedule
  catches games missing from both the play feed and the box feed.
- Align team counts on game_id and team_id. For player counts add player_id
  and pass --player. Use the same identifier types throughout. Account for
  DNPs and team-only events in the source adapter. Never fill missing counts
  with zeros. Count fields must be ordinary column names.
- Supply the previous and candidate play-derived aggregates separately.
  Both are checked against the same independently sourced official counts.
  Keep the input schema stable. The command records the full schema but
  compares values only for keys and selected counts. Producer, library and
  model are caller-provided metadata. Verify them against the running job.
- After an independently authorized publication, optionally add --readback
  with a fresh local download of the exact candidate asset and use a new
  output directory. A byte mismatch is a finding even if the rows agree.
  This option only applies when the checked candidate itself is published.

A missing baseline identity or a game without exactly two candidate teams
requires review, even when the candidate and official inputs share the same
gap. See lost-keys.parquet and team-counts.parquet when emitted.

The exit code is 0 for a clean candidate, 1 for review and 2 for invalid
input or output. Previous findings are shown even when the candidate fixes
them. The two findings files contain individual keys, fields and values.
Require manifest.json before consuming the report. No manifest means the
check did not finish. Never reuse an output directory or infer success from
the absence of a findings file. A clean report covers only the supplied
files, statistics and schedule. Existing validation floors and the separate
decision to publish still apply.

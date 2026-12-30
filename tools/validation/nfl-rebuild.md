<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Review an NFL rebuild before publication](#review-an-nfl-rebuild-before-publication)
  - [Before processing](#before-processing)
  - [Compare a season](#compare-a-season)
  - [Regression evidence](#regression-evidence)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Review an NFL rebuild before publication

The producer can install sdv-py from a moving Git branch after dependency setup.
Record the installation that actually processes the season. A lockfile, a current
branch tip and a released eight-character stamp cannot establish the full build
revision by themselves.

## Before processing

Use the interpreter and checkouts selected for the build. The three paths below
name the sdv-py source, the NFL producer and the NFL raw checkout respectively.
Each input tree must be clean and kept at the recorded revision. Capture the
pins once before processing and retain the file with the build evidence. The
producer's jobs move its lock to the newest sdv-py first, so capture after that
step and the installation. `PY` is the absolute path of the producer's
interpreter.

```sh
AUDIT="$SDV_SOURCE/tools/validation/nfl_rebuild.py"
"$PY" "$AUDIT" pin \
  --producer "$(git -C "$NFL_DATA" rev-parse HEAD)" \
  --raw "$(git -C "$NFL_RAW" rev-parse HEAD)" \
  --schema-rev "$(cd "$NFL_DATA/python" && "$PY" -c 'from nfl_espn_build.config import SCHEMA_REV; print(SCHEMA_REV)')" \
  > nfl-pins.json
```

Run the command outside an editable sdv-py checkout. The package must have
Git installation metadata. Keep the producer interpreter fixed, including its
installed package and models. Repeat the capture into a second file after
processing, saving it as `nfl-pins-after.json`. Stop if either capture fails or the files differ. The punt digest
is the one approved for the two exceptions on the 606-play sample. A different
table needs a new review. The 4,239-play limits stay in force.

## Compare a season

Use the previous release and the complete staged season for the same year.
Keep both input files so the digests can be checked again.

```sh
"$PY" "$AUDIT" compare nfl-pins.json \
  previous/model_pbp_2024.parquet staged/model_pbp_2024.parquet \
  --after-pins nfl-pins-after.json > nfl-2024-review.json
```

The comparison checks season metadata, row seasons, the candidate stamp,
column order, types and unique non-null game and play keys. Review a schema
failure separately before trying a play comparison. Each changed play carries
zero-based row positions. A missing position identifies an addition or removal.
The changes map gives the old and new values for each changed field. An empty
map on a moved row means its position alone changed. Values are printed
without rounding. Keys and row counts stay visible even when all shared
values match. The summary separates missing plays and position changes from
changed cells, including counts of fields lost or filled. Without
`--after-pins`, the report records that only one capture was checked.

Use `--expected-games finals.txt` with an independently verified list of final
game IDs for the season, one per line (for example `2024_01_ARI_BUF`).
The schedule digest and missing or unexpected candidate games are recorded
even when the two files agree. Without that list, `coverage.schedule` is
null. Compare added and removed games separately from changes in play count.

The quality section reports each file's team and week conflicts, inconsistent
regulation clocks and invalid model values. Overtime rows are counted, with
no regulation offset applied. Null model outputs can be legitimate. Check
valid counts and absent columns before claiming coverage. A game without
any valid win probability requires review even if the omission is shared. Inspect the first
three play keys for each issue and the total rows affected per game.

Exit zero means no differences or findings in the available evidence.
Differences or quality findings exit one with the JSON report.
An invalid input exits two and prints no report. A matching short
stamp cannot prove the producer or raw revision. Check the full captures and
season manifest alongside the play report. The command does not publish data.

## Regression evidence

Run these from sdv-py with the real booster cache available. A skipped full
slice does not establish the 4,239-play result.

```sh
python -m pytest tests/tools/test_nfl_rebuild.py
python -m pytest tests/nfl/test_nfl_whole_game_oracle.py
python -m pytest tests/nfl/test_nfl_fourth_down.py -k 'nfl4th_oracle or nfl4th_replay_was_recorded' -rs
```

The historical 13 disputed snap keys cover 12 college games. Run
`tests/cfb/test_cfb_release_snap_replay.py` separately for that cross-check.

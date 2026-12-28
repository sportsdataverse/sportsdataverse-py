<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN basketball publication readback](#espn-basketball-publication-readback)
  - [Test evidence](#test-evidence)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN basketball publication readback

Run once per league and season with an independent annual ESPN schedule and a
fresh download of the release assets. Freeze the expected SHA-256 values from
approved staging **before** downloading. Comparing to hashes calculated from
the downloads themselves cannot establish freshness.

```sh
python -m tools.validation.basketball_readback \
  --manifest expected.json --schedule mbb_schedule_2027.parquet \
  --releases downloaded --mirrors producer-copy --require-rosters \
  --out mbb-2027-readback.json
```

Replace each placeholder with the corresponding lowercase 64-digit digest.

```json
{
  "league": "mbb",
  "season": 2027,
  "files": {
    "pbp": {"path": "play_by_play_2027.parquet", "sha256": "<digest>"},
    "team_box": {"path": "team_box_2027.parquet", "sha256": "<digest>"},
    "player_box": {"path": "player_box_2027.parquet", "sha256": "<digest>"},
    "game_rosters": {"path": "game_rosters_2027.parquet", "sha256": "<digest>"},
    "rosters": {"path": "rosters_2027.parquet", "sha256": "<digest>"}
  }
}
```

Supported leagues are `mbb`, `wbb`, `nba` and `wnba`. Relative paths apply
under both roots. Omit `--mirrors` if no independent copy exists. For
historical seasons without rosters, omit both roster entries and
`--require-rosters`. A daily roster check needs all five assets.

Every scheduled final counts, including games with no advertised play feed.
The report checks file digests, expected game and team coverage, team UID,
player keys, final scores, play sequence and roster membership. Each side
must have at least five distinct participants. Their points must add up to
the schedule score. Only an explicit did_not_play flag permits null points.
An athlete on both sides of a game or a difference between the player box
and game roster in either direction requires review. A player on
a game roster but absent from that team's season snapshot needs review for
transfers or trades. Findings count affected rows per check and show up to
ten examples. Findings can overlap.

Exit 0 means clean for the supplied inputs. Exit 2 means review the JSON or
resolve the input error on stderr and rerun with a new output path. Reconcile
the schedule's freshness and the release timestamp separately. Keep the
producer's cell-level correction audit and the box-stat reconciliation
checks in the release process. File coverage alone cannot validate a changed
assist, technical free throw or other individual event. This tool has no
publication, rebuild or database operations.

## Test evidence

The existing 2026 `tests/contracts/fixtures/bball_box_parity` captures supply
the plays and boxes. The eight finals in `readback_finals.csv` come from
the corresponding hoopR and wehoop producer schedules under
`<league>/schedules/parquet/<league>_schedule_2026.parquet`, selected by
captured game ID. Each row includes the parent file digest. The MBB roster
CSV columns are the original season, team and athlete IDs from
`mbb/rosters/parquet/rosters_2026.parquet` for those four teams and the
same keys plus game ID from `mbb/game_rosters/parquet/game_rosters_2026.parquet`
for the two captured games.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Release verification on 27 December 2026](#release-verification-on-27-december-2026)
  - [College football](#college-football)
  - [Historical NBA scoring](#historical-nba-scoring)
  - [Independent release comparison](#independent-release-comparison)
  - [College basketball](#college-basketball)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Release verification on 27 December 2026

These comparisons cover published files and captured games. Recheck the bytes
before treating a provider correction as a reason to lift a hold.

## College football

- All six seasonal and weekly ratings files for 2024 through 2026 lack
  `ratings_engine`. Check the SHA-256 of each file against its release asset,
  then run `python -m tools.validation.cfb_ratings_release 2024 2025 2026 --directory DIR`.
  A label inferred from the filename cannot establish the fit's training scale.
- On the 28-game review panel, all 81 original findings remain in the published
  play data. Reprocessing the same 75 play IDs clears 52 findings. Another 22
  lack a unique passer, three have unknown distance and four cannot be paired.
  The unpaired IDs are `400869336101849907`, `401249031102868503`,
  `401249031102895002` and `401249031103849924`. Keep them in the comparison.
  Use the college-only key report in `tools.validation.football_snapshot` and
  demand one replacement per play with independent identity or distance evidence.
- All 43 games without eligible prices in the [590-game comparison](../cfb-line-replay.md)
  still lack dated receipts. The valid 401874417 capture predates its own kickoff.
  It cannot establish an observation time for any of the 43 games.

## Historical NBA scoring

Run `python -m tools.nba_disputed_games DIR --v2 tests/fixtures/nba_disputes`
with the 1997 and 2004 possession, schedule, play, team and player files.
The current play and possession totals agree on both sides in all four games.
The differences from official scores remain after matching 433 scoring events
against the historical archive.

| Game | Official home–away | Possessions home–away |
| --- | --- | --- |
| 0029600070 | 108–79 | 101–86 |
| 0029600332 | 123–83 | 123–81 |
| 0029600370 | 93–79 | 91–76 |
| 0020300778 | 120–98 | 120–101 |

The `--v2` report groups `disputed_credits` by team and player. The event
numbers below identify observed baskets only. Missing points have no
verified clock or possession.

| Game | Side | Player | Observed | Official | NBA v2 events |
| --- | --- | ---: | ---: | ---: | --- |
| 0029600070 | Home | 36 | 0 | 7 | None |
| 0029600070 | Away | 36 | 7 | 0 | 317, 320, 330 |
| 0029600332 | Away | 957 | 3 | 5 | 376, 380 |
| 0029600370 | Home | 88 | 2 | 4 | 448 |
| 0029600370 | Away | 45 | 20 | 23 | 14, 37, 61, 213, 217, 218, 237, 278 |
| 0020300778 | Away | 2407 | 8 | 5 | 414, 423, 437, 462 |

Grouping player 36 by ID alone would conceal the team discrepancy. The
[archive notes](../../tests/fixtures/nba_disputes/README.md) document the
independent contradictions, including the ESPN ending for 0020300778.

Keep the explicit refusals for 1997 and 2004. Require agreement on all four
traces, complete game coverage, and a fit card naming the aligned digests.
The other 28 completed seasons passed the live release check.

## Independent release comparison

We replayed [#2181](https://github.com/sportsdataverse/sportsdataverse-py/pull/2181)
at `b4562b547fa3` using the four schedule finals above. We compared the sum
of NBA v2 score changes with possession points by team and processed score
changes by player. Official team logs and positive-point player logs
provided the reference. The two play sources agreed on all aggregate keys
and counts. Neither agreed with the independent logs.

- The existing parity check matched two of eight team scores. Both the
  existing audit and the proposed reader flagged the same six differences.
- Of 82 official scorer keys, 77 matched. Four matched keys had different
  totals. One key was missing from each side for player 36.
- Both saved reports matched the existing audit after Parquet readback.
  Removing a game and duplicating a retained key in local copies flagged
  the missing final, duplicate credit, lost keys and changed digest.

These are local controls on captured files. Keep the candidate out of weekly
decisions until the counts reconcile and the published bytes are verified.

## College basketball

The six proposed release tags in [the loader draft](https://github.com/sportsdataverse/sportsdataverse-py/pull/2178)
returned HTTP 404. Check both `mbb` and `wbb` for each suffix below on
[sportsdataverse-data](https://github.com/sportsdataverse/sportsdataverse-data/releases).
After publication, compare digests and column types with the candidate revision,
read the first and latest seasons and verify the missing-season response.

| Suffix | First men's season | First women's season | File layout |
| --- | --- | --- | --- |
| adjusted_breakdowns | 2005 | 2017 | One file per completed season |
| head_coaches | 2010 | 2011 | One file per league |
| assistant_coaches | 2013 | 2024 | One file per league |

Keep the coaching tables' Wikipedia attribution and CC BY-SA 4.0 notice with
both public readers. A warning and an empty frame do not verify a release.

We separately replayed the six three-row samples from draft `283e564ebccd`
with the proposed loaders. The local file reader supplied only the captured
assets. Polars and Arrow-backed pandas agreed on every field, type, null
and key. The adjusted rates retained 2026 rows and warned for missing
2027. Each coach loader credited Wikipedia under CC BY-SA 4.0.

| Table | Men's sample year / columns | Women's sample year / columns |
| --- | --- | --- |
| Adjusted rates | 2026 / 23 | 2026 / 28 |
| Head coaches | 2010 / 15 | 2011 / 15 |
| Assistant coaches | 2013 / 11 | 2024 / 11 |

Use season and team ID as the rate key. Include stint order for head
coaches or coach order for assistants. Sample hashes identify only these
slices. Full-file hashes and season coverage remain unverified.

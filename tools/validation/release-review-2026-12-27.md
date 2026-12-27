<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Release verification on 27 December 2026](#release-verification-on-27-december-2026)
  - [College football](#college-football)
  - [Historical NBA scoring](#historical-nba-scoring)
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

Keep the explicit refusals for 1997 and 2004. Require agreement on all four
traces, complete game coverage, and a fit card naming the aligned digests.
The other 28 completed seasons passed the live release check.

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

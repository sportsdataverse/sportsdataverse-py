<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [College football evidence, December 27, 2026](#college-football-evidence-december-27-2026)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# College football evidence, December 27, 2026

Use the six ratings assets and 23 annual model play files from the
[release review](release-review-2026-12-27.md). The producer revisions are
[cfbfastR-cfb-data 0f0298fdb536](https://github.com/sportsdataverse/cfbfastR-cfb-data/tree/0f0298fdb536)
and [cfbfastR-cfb-raw 1b2d45a4b63d](https://github.com/sportsdataverse/cfbfastR-cfb-raw/tree/1b2d45a4b63d).
All comparisons are read-only.

**Ratings.** Run `python -m tools.validation.cfb_ratings_stage PUBLIC` with
the six public files and the repository's frozen candidate and independent
holdout. The command reports the full digests. In the table each cell shows
the first 12 hex characters of SHA-256 for the public and producer files.
Compare the latter at `cfb/PRODUCT/parquet/PRODUCT_YEAR.parquet`.

| Product | Season | Public | Producer |
| --- | --- | --- | --- |
| cfb_ratings | 2024 | e81093a41a2a | 1a358420040d |
| cfb_ratings | 2025 | 5401188e92a1 | 4ad2cc0e5a56 |
| cfb_ratings | 2026 | 83f18c139af1 | 83f18c139af1 |
| cfb_ratings_weekly | 2024 | 59586569284a | 59586569284a |
| cfb_ratings_weekly | 2025 | 007dcd5e3f59 | 007dcd5e3f59 |
| cfb_ratings_weekly | 2026 | 4e92a47c7f8a | 4e92a47c7f8a |

The differing tables compare equal after converting the producer's string
team IDs to the public integer type. The producer manifest names an on-demand
ratings artifact without per-file engine attestations. All six public files
lack an engine ID. The 2025 weekly inputs differ from frozen values in 549
of 607 games by at most 7.78e-16. Keep the exact comparison and refuse the
release until the producer supplies verified identities and matching inputs.

**Play identity.** Run
`python -m tools.validation.football_snapshot ROOT --college-only --college-error-keys`
and join each key to its own game in `cfb/json/raw`, `cfb/play_participants/json`
and `cfb/game_rosters/json`. All 81 findings match exactly one raw drive play
each, including the four keys that disappeared during local processing.
For the 62 passer findings, 42 have participant IDs, four have a participant
row without a passer ID and 16 lack that row. An ID alone cannot resolve a
player. These four keys have conflicting sources.

| Play | Participant | Sole passer in offense's box |
| --- | --- | --- |
| 400869336101849907 | 4075537 (- 15) | 3915468 (Riley Neal) |
| 401249031102868503 | 4708731 (- 1q) | 4572387 (Jordon Brookshire) |
| 401249031102895002 | 4708731 (- 1q) | 4572387 (Jordon Brookshire) |
| 401249031103849924 | 4708731 (- 1q) | 4572387 (Jordon Brookshire) |

The Ball State roster lists 4075537 as a placeholder with no jersey. Neal's
two jersey fields disagree (6 and 15). The San Diego State roster omits
4708731 and lists Brookshire as 4. Do not transfer credit from the box alone.
The three unknown distances at 322522026125, 322522026133 and 322802247118
are −155, −48 and −44 in both the numeric feed and the displayed down label.
Leave all 29 unresolved findings open pending independent records and
verified replacement bytes.

**Second overtime.** The [possession audit](../../tests/cfb/fixtures/wp_overtime/README.md)
keeps scoring-event IDs by team for all 60 games. It still lacks independent
opening plays for 20 sides across 16 games. No scorebook or original list
of 36 games was available to fill those gaps.

**Prices.** The [line replay](../cfb-line-replay.md) now checks receipt
times against the raw schedule master when supplied. The real 01:41 UTC
December 25 capture for 401874417 agrees with the 17:00 UTC December 26
kickoff and selects DraftKings current at −2.5 and 42.5. This is a separate
capture from the 06:54 observation. Neither recovers the 43 missing historical
quotes. Keep the 22 missing-drive games, three postponements and two
cancellations out of the scored comparison.

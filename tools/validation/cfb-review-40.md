<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [College football release checks, December 27, 2026](#college-football-release-checks-december-27-2026)
  - [Second overtime](#second-overtime)
  - [Play attribution](#play-attribution)
  - [Pregame inputs](#pregame-inputs)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# College football release checks, December 27, 2026

These checks supplement the [earlier ESPN trace](cfb-release-trace.md).
All release checks are read-only. No fitted parameters or published rows changed.

## Second overtime

The [NCAA drive ledger](../../tests/cfb/fixtures/wp_overtime/ot2_ncaa_drives.csv)
identifies drives for all 20 missing ESPN openings across 16 games. Eight
of these possessions ended on an interception or downs, plus a fumble,
two field goal attempts and nine touchdowns. The NCAA and ESPN linescores
agree for every side after an independent team check. At the Peach Bowl,
NCAA contest 6081032, the archive maps Arizona State to ESPN 251 (Texas).
The ESPN summary identifies Arizona State as 9. Its four-play drive from
the Texas 25 ended with an interception. Keeping both IDs exposes the
conflict instead of assigning Texas's touchdown to Arizona State.

The NCAA drives have no corresponding play rows in the archive. The
[fixture notes](../../tests/cfb/fixtures/wp_overtime/README.md) give the
source revisions and the command to reproduce the ledger. The opening
snap IDs remain unknown. Keep the calibration sample unchanged.

The original NCAA pages at `ncaa-mfb-football-raw` revision `4c6d30fee721`
show an empty drives block under `2nd OT` before parsing in all 16 games.
Two were in 2022, six in 2023, three in 2024 and five in 2025. Add
`--check-empty-pages "$NCAA_RAW/mfb/raw"` to the ledger command to verify
the original pages. The check distinguishes new content requiring review
from a missing or ambiguous section. Add
`--openings tests/cfb/fixtures/wp_overtime/ot2_2022_2025.csv` to require
all missing sides exactly once with the correct scores. Repeating both
checks at NCAA raw revision `4b846db4e5d4` reproduced the 20 rows.

`python -m tools.validation.cfb_overtime_cohorts` reports occupied prediction
deciles within each rule category. The independent 2026 fixture has one
ordinary start in the 60–70% bin (a loss) and five in the 80–90% bin
(all wins). The game bootstrap only reflects the observed games. There
are no eligible forced-try or shootout starts in that holdout, and no
independent test of the separate shootout API.

## Play attribution

The 23 annual ESPN model files still matched the recorded GitHub release
asset IDs and digests. Rechecking `football_snapshot --college-only
--college-error-keys` reproduced all 81 findings byte for byte, including
missing values. These findings concern individual plays. The separate
`check_box_invariants` audit checks aggregate drive and situational counts
on the processed game box. The earlier local replay
left 29 open. Compare those four disputed keys with
`ncaa-mfb-football-data` at `e95e035c0e9eea6805ec6d25010d276bfe10a3ed`.
Match `mfb/pbp/parquet` to `mfb/drives/parquet` by contest and drive,
then check offense, period, down, distance, starting spot and result.

- For 400869336101849907, NCAA contest 200562, drive 1, play 6 records
  Riley Neal completing to Darian Green for a two-yard loss from midfield
  on third and nine, ending at BALLST48. This supports the Ball State
  box attribution independently of the unnamed ESPN participant.
- For 401249031102868503, 401249031102895002 and 401249031103849924,
  contest 1977250 records no San Diego State pass from the Colorado State
  15 on third and seven or the 19 on second and twelve. Its completion
  to Givan on drive 4, play 11 gained 14 yards from the 29 to the 15.
  The original sheet mentions Givan only once elsewhere, on the punt
  on drive 2, play 9. This cannot support
  credit for the reported 12-yard loss.

Run `python -m tools.validation.cfb_passer_trace ESPN/cfb/json/raw NCAA/mfb/json`
at ESPN `1b2d45a4b63d` and NCAA `4b846db4e5d4` for all 15 unresolved
passer keys within the archive years. It compares named passes on drives
confined to the recorded period, matching offense, down, distance, field
position, completion and signed gain. Only the Ball State play has a
candidate. None of Sacramento State's five disputed passes in contest
61559, USC's four in 1521810 or San Diego State's five in 1977250
qualify. In 61559, drive 24 plays 7 and 18 record Eastern Washington
gaining 12 and 30 yards from EWU29 and SAC36. The disputed Sacramento
State completions from those spots lose 12 and 30 yards. Matching yard
markers alone would attribute passes to the wrong offense.

NCAA coverage in this archive starts in 2013, too late for the three
negative distances in 2012. Keep the uncorroborated passers and distances
unknown. Even the Ball State candidate needs a source correction and
verification on replacement bytes.

## Pregame inputs

All six ratings assets still matched the recorded GitHub digests and
still lacked engine IDs. The published and producer 2025 weekly bytes
match at SHA-256 prefix `007dcd5e3f59`. Running
`python -m tools.validation.cfb_ratings_stage PUBLIC` identified 849
changed team inputs in 549 of 607 games. The first reported discrepancy
is team 8, through week 3, game 401752708. The frozen away input is
0.37762296410857593 and the weekly value is 0.3776229641085759. They
already differ before evaluation, upstream of public file delivery.
The same check on the overlapping 2024 training season finds 767
changed team inputs in 514 of 595 games (maximum 6.66e-16). Ordered by
time instead of game ID, both seasons show differences in ratings
through week 2. The input generation step still needs provenance. Keep exact equality.

The [opening replay](../cfb-line-replay.md) lists 43 missing prices.
All 43 game IDs matched the schedule master at raw revision
`1b2d45a4b63d`, but none of their betting JSON files supplied a valid
dated processor receipt. Using the same schedule, the archived 401874417
control passed with a December 25 observation at 01:41 UTC before the
December 26 kickoff at 17:00 UTC. It selected DraftKings current at
−2.5 and 42.5. Keep the 22 missing-drive games, three postponements and
two cancellations separate from the 563 scored changes.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Published 2027 NBA regular-season snapshot](#published-2027-nba-regular-season-snapshot)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Published 2027 NBA regular-season snapshot

Captured 2026-12-23 from sportsdataverse/sportsdataverse-data. Files are
unchanged GitHub release assets. The nba_player_impact tag supplied the
impact parquet and card. The nba_stats_possessions and nba_stats_schedules
tags supplied their corresponding parquets.

The release API gave SHA-256
ef6c958df2a4954b0590f51833c2390e9eb0cf330898ec93cdd1b0c232495c59
for the card. Its alignment entry gives the remaining digests and identifies
producer revision 8b9e0010a2df2e32430e98d313612e12634c6a2c.

Run `python -m tools.verified_nba_release tests/fixtures/nba_stamp 2027 --published`.
The reader verifies game dates, possessions, points and per-player counts.
The 434 games through December 21 have 85,433 possessions. Four rows with
partial lineups drop out of the design matrix. A separate offline replay
with nba_rapm matched all 501 players' offense and defense counts exactly.
The maximum absolute coefficient difference was 2.23e-15 or less.

For new snapshots download all four files again and verify the producer
card digest independently. Without --published the reader also accepts
staged local rehearsals. A passing check does not authorize an upload.


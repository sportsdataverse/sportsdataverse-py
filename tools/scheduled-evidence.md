<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Scheduled checks and football release evidence](#scheduled-checks-and-football-release-evidence)
  - [Nightly and live](#nightly-and-live)
  - [Box scores](#box-scores)
  - [Football validation](#football-validation)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Scheduled checks and football release evidence

Use a full checkout and an authenticated GitHub CLI with read access to Actions. All four commands are read-only against GitHub. Run the commands from the repository root. Keep the reports outside the source tree.

## Nightly and live

`python -m tools.nightly_status` reads the latest scheduled quality run on main. It matches the tested registry at that exact revision, the job matrix, artifact attempts, coverage, case identifiers and definition hashes. A missing observation cannot count as a killed mutation. Run 51367127801 on December 23 included 1,725 kills and one survivor, `cfb-fumble-teams-kicker`. The independent coverage job failed. The captured test slice retains one real case per shard.

`python -m tools.live_status` checks the latest scheduled live run, including the raw notebook summary. In run 51378869830 both Torvik steps passed, the remaining tests had two failures and the notebook log had one failure in 32 notebooks. The notebook step reported success because it continues on error. The reader rejects ambiguous retries and missing logs. The 44.85-second local notebook replay provides separate evidence.

Both verifiers return 1 for an unmet condition and require the scheduled revision to include #1898. An older successful run cannot clear either issue.

## Box scores

`python -m tools.validation.box_history /path/to/archive` verifies the last four scheduled validation artifacts and prints per-feed observations. Exit 2 means the review window is incomplete. A changed season, statistic set or missing week interrupts the series. Inspect denominators, coverage gaps and the example classification before attributing differences to the parser. This check cannot set a floor.

No box report was available from the last four scheduled runs on December 24. The independent [December 24 capture](../tests/fixtures/ci/box-2026-12-24.json) came from `python -m tools.validation.box_report --out box.json`. It covers 437 NBA games, 353 WNBA games, 600 NHL games, 29 PWHL games, 8,515 NCAA baseball games and 273 NFL games. No scheduled week is inferred from that capture.

## Football validation

The [December 21 run](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/50892489224) completed successfully with 45 gated findings. See the [case ledger](validation/reports/football-drift-50892489224.csv) and [76 asset hashes](validation/reports/football-pins-2026-12-24.json). The ledger lists an observed key and affected counts by season. Violations of different rules can overlap. The five CFB rules span 26 season and rule pairs. The four advanced-team schema findings no longer reproduce across the 25 files on the updated contract.

- NFL producer replay resolved 18 of the 36 archived checks on the affected inputs. Ten concern descriptions, six require credit checks and two concern dual rush/pass classification. The replay alone cannot establish that published data changed.
- Current CFB replay passed four rules on the reported keys. Of 62 missing passers, 36 now have a supported name, 22 remain unnamed and four lack an exact key. Preserve ambiguous records.

Prepare two directories with the three tag folders listed in `tools.validation.football_drift.RELEASES`. Keep identical season inventories and the same validator revision. Use the first directory for the files before the rebuild and the second for its outputs after clearance.

```sh
python -m tools.validation.football_snapshot /path/to/before > before.json
python -m tools.validation.football_snapshot /path/to/after --before before.json > after.json
```

Compare the before hashes with the pinned manifest. Check each changed asset, lost rows and rule evidence. A missing season, a changed validator on unchanged bytes or a shorter file requires investigation. A replacement scheduled report over published assets remains necessary for issue #415.

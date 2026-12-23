<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Weekly box-score evidence](#weekly-box-score-evidence)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Weekly box-score evidence

Download the validation workflow's `box-report-*` artifacts to separate week folders. Pass their JSON paths to `python -m tools.validation.box_report --history week*/box_report.json --out history.json`. The history retains missing game counts on each side, unreadable sources, the nonzero agreement rate and a concrete example for each level that differs. The example picks the most frequently missed statistic, breaking ties alphabetically, then the first game, team and player by key. A null rebuild is scored as zero, as in the existing comparison.

The following is a **single** local observation from December 23, 2026, replayed twice against the same downloaded release files. Both passes produced the same graded counts and rates. The source tags are in `box_report.SOURCES`. Read the final column as official value → value rebuilt from plays.

| Source | Season | Games graded at this level | Example |
| --- | ---: | ---: | --- |
| NBA.com | 2027 | 434 | Game 0022600265, team 1610612737, assists 32 → 0 |
| WNBA.com | 2026 | 353 | Game 1022600001, player 1629566, assists 1 → 0 |
| NHL.com | 2027 | 600 | Game 2026020065, VGK, goals 4 → 3 |
| PWHL | 2027 | 27 | Game 374, team 5, goals 3 → 2 |
| NCAA baseball | 2026 | 8,515 | Game 6437865, Cal Poly, at bats 39 → 38 |
| ESPN NFL | 2026 | 273 | Game 401872657, player 4696044, rushing yards 65 → 66 |

These observations do not establish causes. Repeated weekly misses can include the same game. Four consecutive weekly reports with comparable graded levels and statistics qualify a source for **manual stability review**. Inspect the distribution of misses and the games missing from each side before proposing any floor. An incomplete report, unreadable input, stalled feed, absent week or season change interrupts the series. No threshold changes here.

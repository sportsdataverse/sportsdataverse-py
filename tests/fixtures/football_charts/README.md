<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Football Charts fixtures](#football-charts-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Football Charts fixtures

From version 2026.10 (record 23348754) of the open dataset at <https://doi.org/10.5281/zenodo.22295583>, downloaded
2026-12-30. CC BY 4.0. The credit its publisher asks for: Devetak, D. (2026). Football Match Results and Goal Timing, 92
Leagues. Zenodo. Data by football-charts.com.

- `football_charts_matches.csv`: 16 rows, values copied unchanged: the first two, a goalless match, one with no
  half-time score, one with no kickoff time, the match that is listed twice (Bourg en Bresse v Le Puy-en-Velay) and the nine
  Primavera 1 matches with a decimal `first_goal_time`.
- `record.json`: Zenodo's answer for that version, cut to the ids, title, version, license and file list. Its md5 is the
  full file's, so the 16-row file fails it: the checksum test uses that.

Used by `tests/soccer/test_soccer_football_charts.py`.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Ruff bugbear audit](#ruff-bugbear-audit)
  - [Remaining zip calls](#remaining-zip-calls)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Ruff bugbear audit

At `19048bf5cfb` the scoreboard counted 151 findings in handwritten files.
Use `python tools/quality_scoreboard.py --check --baseline baseline/scoreboard-devel.json` for the aggregate and
`ruff check sportsdataverse --select B --no-fix` for call sites. The
scoreboard excludes generated code.

| Rule | Before | Remaining | Decision |
| --- | ---: | ---: | --- |
| B905 | 134 | 110 | Require equal lengths at 22 fitted coefficient, paired column and fixed-shape sites. Two adjacent-element scans deliberately stop at the shorter input. |
| B007 | 7 | 3 | Remove unused bindings. The BNXT and CEBL route variables are consumed after a loop exits on the matching pattern. |
| B023 | 5 | 2 | Pass the unmatched crosswalk index directly and bind the LKL player. The KHL transport calls its closure within the same retry iteration. |
| B008 | 4 | 3 | Allocate each missing-key fallback independently. The remaining Elo and GS configuration instances are frozen dataclasses. |
| B009 | 1 | 0 | Read an optional HTTP code once. |
| Total | 151 | 118 | The scoreboard still enforces the repository baseline. |

## Remaining zip calls

Review provider tables separately from internal numerical arrays. Header and
cell counts can differ on partial captures. Compare dropped cells and missing
trailing values before requiring equality. For event streams, check whether a
final event has a successor before enforcing equal lengths. For model and
crosswalk code, establish a common row order as well as equal length before
tightening the contract. Do not bulk-apply a non-strict flag.

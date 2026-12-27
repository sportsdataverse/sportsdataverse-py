<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball release checks, December 27, 2026](#basketball-release-checks-december-27-2026)
  - [NBA scoring credits](#nba-scoring-credits)
  - [Men's and women's college basketball](#mens-and-womens-college-basketball)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball release checks, December 27, 2026

## NBA scoring credits

Run `python -m pytest tests/tools/test_nba_disputed_games.py` to replay
the [four archived finals](../../tests/fixtures/nba_disputes/README.md).
The disputed years remain 1997 and 2004. This replay on the same captured
inputs, before and after typing the comparison, produced identical findings
and release decisions.

| Comparison | Keys on each side | Exact | Different | Missing from one side |
| --- | ---: | ---: | ---: | ---: |
| Team points | 8 | 2 | 6 | 0 |
| Positive player points | 82 | 77 | 4 | 2 |

The player key includes the team. In game 0029600070, player 36 has seven
points on different teams in the two sources. Joining on player alone
would mask both missing keys. The new test also checks a recorded zero
for player 1002 against the same log with that row absent. A missing
scorer does not count as an exact zero.

Both the original and damaged comparisons returned review status.
Removing one final and duplicating a retained credit also triggered
the lost-key and readback controls. The v2 scoring changes agree with
the event trace. They do not establish corrected official totals.
Retain both release refusals until the [release checks](release-review-2026-12-27.md)
pass on corrected, independently verified assets.

## Men's and women's college basketball

The six public tag lookups still returned 404 for the
[draft readers](https://github.com/sportsdataverse/sportsdataverse-py/pull/2178)
at `283e564ebccd`. Replaying each three-row capture on both backends
matched keys, types and nulls. These SHA-256 prefixes identify the
sample files, not full-season releases.

| Suffix | Men's sample | Women's sample |
| --- | --- | --- |
| head_coaches | `bc0abf512e3b` | `fb8035a25b5c` |
| assistant_coaches | `1cb6a5815d8d` | `1d24fdc752dd` |
| adjusted_breakdowns | `25442cc6c683` | `5fb13b7eef52` |

Both adjusted-rate readers retained the 2026 sample and warned for
missing 2027. The four coach readers credited Wikipedia under CC BY-SA 4.0.
Verify full file digests, season spans and both backends against published
files before treating these checks as release evidence.

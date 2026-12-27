<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball possession starts](#basketball-possession-starts)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball possession starts

The two ESPN finals come from `sportsdataverse/hoopR-mbb-raw` at
`b4d6e5e1a24d86ee446d853d711d49a063ff8275`, under
`mbb/json/final/<game_id>.json`. Retain the original header, plays and
pickcenter if present. Gzip the compact JSON. The remaining three inputs
are existing ESPN and stats.ncaa.org captures listed in
`tests/test_basketball_possession_starts.py`.

- ESPN 280382739 has 13 steals and no turnover rows. At 16:53 of
  the first half Jake Diebler steals the ball. His layup three seconds
  later is the first play recorded on possession 11. Two technical free
  throws at 12:28 in the second half leave the shooting team in
  possession 84. The third period is overtime.
- ESPN 280362633 has free throws for both sides at 9:18 of the second
  half, with a technical foul at that clock.
- ESPN 400578575 includes a jump ball, a technical free throw and overtime.
- NCAA 6388905 includes two technical free throws. In overtime the held
  ball at 1:09 ends possession 155. The timeout at 1:05 belongs to 156.
- NCAA 5733807 covers four quarters and two overtimes.

`starts.parquet` records 2,262 events across 848 possessions and rows
with no assigned possession. It preserves sdv-py `7e551d91e7d` output
in the original order, including ties on the clock. ESPN identifies
an event by play ID. NCAA uses its description. To reproduce the table,
run the following from the test module with that package revision.
Review changes against the feeds before accepting new expected values.

```python
pl.concat([_replay(game) for game in GAMES]).write_parquet(STARTS / "starts.parquet")
```

# The same question, with the words of the play text

Written December 26, 2026, after the first part (`PLAN.md`) failed and before any number below was computed.

The situation alone fails: CPOE built on it says no more about a passer's game than plain completion percentage. But
ESPN's NFL play text says more than the situation, on every pass, caught or not: "pass incomplete short right to M.Brown
[N.Smith]". It gives short or deep, left, middle or right, and, in square brackets, a defender who hit the passer. Our
ESPN processor already reads all three (`pass_length`, `pass_middle`, `qb_hit`).

Checked before writing this: read by the processor's patterns, the words in nflverse's `desc` equal nflverse's own columns on
99.98% to 100% of passes in 2007, 2012, 2019 and 2022, and all 59 throws in our one stored ESPN game carry them.

## Data

The same files and rows, plus 2026 through December 26 (nflverse's `play_by_play_2026.parquet`). A pass whose
text has no length or side keeps a missing value.

- **Choose:** 2018 to 2022, as before.
- **Test, scored once:** 2026, which nobody has read for this question. 2023 to 2025 were already scored by the weaker
  model, so they count only where this plan says so.

Every season is scored by a model fitted on the seasons before it.

## Models

The same settings. Two contenders, both with the eight situation inputs and the season groups the first part chose:

- **Words:** plus deep or short, and middle or not.
- **Words and hit:** plus whether the passer was hit.

**Choice:** contender and number of trees with the lowest log loss over 2018 to 2022.

Three rivals: the completion percentage of the season before; the first part's model; and a **words table**, the completion
percentage by length, middle and hit in the five seasons before. If a table of eight numbers does as well, the
model isn't needed.

## Rule

The model passes if all four hold. Ranges are 95% from 1,000 resamples of whole games.

1. **It beats all three rivals** on 2026: each log loss difference has a range below zero.
2. **It is honest** on 2023 to 2026 together: within 2.5 points in each tenth of its chances, each down, quarter, home and
   away, fifth of the field, short and deep, middle or not, and hit or not; within 1.5 points overall. A slice
   needs at least 1,000 passes to count. The first part had no such floor and was failed by overtime too, on 300 passes, where chance
   alone moves the number by 2.7 points. Smaller slices are printed all the same.
3. **It is steady:** each of 2023, 2024, 2025 and 2026 is within 2 points overall.
4. **It earns its place in the box** on 2026: over games in which a passer threw at least 15 times, its CPOE agrees with
   nflverse's CPOE, which knows the depth of each throw, by at least 0.02 more correlation than plain completion percentage
   does, and the range of that difference is above zero.

The limits in `PLAN.md` on what a pass means hold here too: nothing ships, and our own rebuilt ESPN plays come first.

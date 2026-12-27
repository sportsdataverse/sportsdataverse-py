# How sure is a college fourth-down recommendation? The result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result.json`. Nothing here ships, and
`get_4th_down_probs` does not change.

## Answer: the range is honest, but "clear" is not clear enough, so it fails

Three splits of the 2014 to 2023 games, scored on 4,692 fourth downs of 2024 (300 games). The multiplier picked on 2025 is 1.0: the
resampled spread needed no correction.

| Rule | Needed | Pooled | Smallest and largest split | Holds |
|---|---|---|---|---|
| The other half's lead is inside the range | 75% to 85% | 78.3% | 76.2% to 80.0% | yes |
| Same, by size of lead (small, middle, large) | 70% to 90% each | 75.6%, 80.9%, 78.4% | 70.1% to 81.7% | yes |
| Same, quarters 1 to 3 and quarter 4 | 70% to 90% each | 79.3%, 75.7% | 72.3% to 81.0% | yes |
| Where the call is clear, the other half makes the same one | at least 90% | 87.4% | 86.8% to 88.2% | **no** |

## What it says

- **Two models fitted on different games agree on go or kick for 73% of fourth downs.** Where the call is not clear they agree 61%
  of the time, where a coin would give 50%.
- **With models fitted on all ten seasons, 52% of the 2024 calls are clear** and the 80% range is typically 0.8 points of win
  probability each way. As the third rule failed, "clear" there means less than it should.
- **Many leads are tiny.** In 45% of the calls the best option leads by under half a point, and only 26% of those are clear.

| Lead, points of win probability | Share of calls | Clear, all ten seasons | The two halves agree |
|---|---|---|---|
| under 0.5 | 45% | 26% | 63% |
| 0.5 to 1 | 16% | 36% | 70% |
| 1 to 2 | 17% | 75% | 79% |
| 2 to 3 | 10% | 97% | 87% |
| 3 to 5 | 8% | 99% | 92% |
| 5 and more | 4% | 100% | 97% |

The last column was looked up after the scores, from the test splits (rows by the first half's own lead), so it is a guide and not
a tested claim. It suggests plain words
for a page: a lead under 1 point is a toss-up, and one of 3 points or more holds up on other games.

## Was 90% out of reach?

Looked up after the scores too. If both halves missed the all-games lead by exactly the spread the range claims, they would agree on 90.3% of
the clear calls. So the bar sat almost at the best an honest 80% range can do, and 87.4% is a real, small shortfall. A 90% or 95% range would
call fewer plays clear and be right about them more often. That is a new rule, and needs games not used here.

## Limits

- The two halves have five seasons' worth of games each. A model on all ten seasons has twice that, so its lead moves less than theirs.
- The range covers the luck of which games the win probability model saw. Errors in expected points, yards gained, field goals and
  punts, and any fault all such models share, are left out. The real uncertainty is larger.
- No result of a 2024 or 2025 game was used: this is about how steady a recommendation is, not whether it is right.
- 2024 and 2025 fourth downs are now used up for this question.

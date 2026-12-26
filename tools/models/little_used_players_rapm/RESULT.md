# Little-used players in plus-minus ratings: the result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result.json`. Nothing here ships and no
rating changes.

## Answer: the NBA and WNBA pass the written rule, and the pass should not be acted on

The flags cut the miss on late-season margins in both pro leagues by more than the rule asked. Looked at afterwards, the gain does
not come from better ratings. It comes from what the real lineups give away about a team's day. Men's college gains far less
than asked, women's nothing.

| League | Games | Own columns (shipped), miss in points | Left out | Flags | Gain, squared points (95% range) | Seasons won | Share of own's gain | Written rule |
|---|---|---|---|---|---|---|---|---|
| NBA, 2011 to 2025 | 4,411 | 13.44 | 13.45 | 13.29 | 3.94 (1.88 to 5.97) | 13 of 15 | 9.6% | pass |
| WNBA, 2009 to 2025 | 865 | 12.96 | 13.00 | 12.78 | 4.74 (1.36 to 8.12) | 15 of 17 | 11.7% | pass |
| Men's college, 2014 to 2025 | 15,286 | 11.45 | 11.45 | 11.42 | 0.79 (0.44 to 1.12) | 11 of 12 | 1.5% | fail (too small) |
| Women's college, 2014 to 2025 | 14,548 | 12.11 | 12.11 | 12.12 | -0.11 (-0.32 to 0.12) | 6 of 12 | -0.1% | fail |

Tuned lines and multiples: under 20% of possessions in the NBA, WNBA and men's college, 10% in women's; flags barely shrunk in the
pros (0.05 times the players' penalty), heavily in college (5 times). Both are ends of the list.

## Where the gain comes from (looked up after the scores)

A game's miss is the sum of two halves: possessions without a left-out player on the floor, and possessions with one. So the
squared miss has three parts, and so does the gain (standard error in brackets):

| League | Possessions without one | Possessions with one | Between the two halves |
|---|---|---|---|
| NBA | 0.07 (0.08) | -0.16 (0.94) | **4.03** (0.55) |
| WNBA | 0.41 (0.26) | -0.88 (1.48) | **5.21** (1.26) |
| Men's college | 0.15 (0.05) | -1.13 (0.15) | **1.76** (0.15) |
| Women's college | 0.12 (0.02) | -0.09 (0.07) | -0.14 (0.10) |

- **The regulars' ratings hardly change for the better.** On possessions without a left-out player the pro gain can't be told
  from zero. In college it is real and tiny.
- **The little-used players are not predicted better either**, and in men's college worse.
- **The whole pro gain sits between the halves.** The test uses the players who were really on the floor, and how many little-used
  players a team sends out goes with how it does in the *rest* of the game. A one-off look-up, not in `study.py`: on the possessions
  without any left-out player, NBA teams did worse than their ratings when they used more of them in the *last quarter* of the game,
  which is a losing team emptying its bench. In the WNBA and men's college it was their use in the *first three quarters* that went
  with doing worse: a team short of its regulars, or behind early. The plays can't say which.

So the rule in `PLAN.md` had a hole: a margin measured over the real lineups rewards anything that marks a bad day, which nobody knows
before the game. The paper's comparison (flags against left out, here 13 of 15 NBA seasons) has the same shape. Whether its result has
the same cause can't be said from here.

## What follows

- Keep a column for every player. Leaving little-used players out silently is no better in the pros (won 3 of 15 and 6 of 17 seasons).
- Any later test of ratings on held-out games with the real lineups should report these three parts, or compare possession by
  possession. A total margin alone can be won by knowing who had a bad day.
- Little-used players do play worse, which is a fair use for a flag as a *starting value* for them: NBA offenses with one of them and none on
  the other side scored 106.0 points per 100 possessions, against 110.1 with none (training games).

## Limits

- The scored seasons are used up for this question; the NBA, WNBA and college seasons ending in 2026 were not read.
- The split into halves was added after the scores. It explains the result and is not a second verdict.

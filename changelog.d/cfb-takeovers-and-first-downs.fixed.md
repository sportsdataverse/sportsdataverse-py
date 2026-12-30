- **College football:** a lost fumble, return or punt ends at the new offense's 1st down. The 2025 feed often
  left the old offense's next down there, so EPA was wrong on 1,342 released plays, 1,020 of them in 2025 and 2026.
  A few kickoffs filed in the other half of the field end where the receiver snaps. (#2253)
- **College football:** `downs_turnover` is true when a carry is fumbled out of bounds on fourth down (no longer
  `fumble_lost`), or the feed stores a fourth-down loss as a gain and the other team takes over there. A fumble
  lost on a fourth-down run or pass counts for the team that recovered it. (#2253)
- **College football:** `first_down_penalty` counts accepted defensive fouls in the 2005 to 2013 wording ("penalty 15
  yard personal foul accepted"), those that reach the line to gain and automatic first downs short of it.
  `first_down_yards` no longer counts a call that a review reversed. (#2253)
- **College football and NFL:** a run or pass fumbled away is no longer a `success_yards` or `explosive_yards` play
  when it keeps the type "Rush" or "Pass" (102 released college plays). (#2253)

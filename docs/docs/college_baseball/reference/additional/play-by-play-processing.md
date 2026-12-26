---
title: "College baseball — additional Python functions — Play-by-play processing"
sidebar_label: "Play-by-play processing"
sidebar_position: 3
description: "College baseball — additional Python functions — Play-by-play processing — function reference in sdv-py, the SportsDataverse Python package."
---
# College baseball — additional Python functions — Play-by-play processing

### decompose_college_baseball_plays {#decompose_college_baseball_plays}

`decompose_college_baseball_plays(rows: "'list[dict]'", *, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Decompose pre-extracted play rows into the full `PBP_SCHEMA` frame.

The row-level half of `parse_college_baseball_ncaa_pbp` -- the play-text
decomposition engine without the HTML extraction. This is the entry point
for sources that already hold the base play fields, e.g. the legacy R-era
`baseballr-data` trees (2012-2023: `description`/`inning`/
`inning_top_bot`/`batting`/`fielding`/`score`), so legacy and
freshly captured games resolve into IDENTICAL pbp columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rows` | `list[dict]` |  | One dict per play. Recognized keys (all optional except `description`): `contest_id`, `inning` (int), `inning_top_bot` (`"top"`/`"bot"`), `batting`, `fielding`, `play_number`, `score_away`/`score_home` (ints) or a combined `score` string (`"3-2"`, away-home), and `description`. Unrecognized keys are ignored; `play_number` defaults to the 1-based position in *rows*. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of `polars`. |

**Returns**

One row per input play with every text-derivable `PBP_SCHEMA` column populated (`play_type`, hit/out flags, `rbi`, `pitch_sequence`, runner movement, ...). Empty input returns a zero-row frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier of the game the play belongs to, stored as a string; null when the input row did not carry one. |
| `inning` | Int64 | Inning the play occurred in, counting from 1. |
| `inning_top_bot` | String | Half of the inning as supplied with the input row, "top" or "bot"; null when not supplied. |
| `batting` | String | Name of the team at bat on the play, as supplied with the input row. |
| `fielding` | String | Name of the team in the field on the play, as supplied with the input row. |
| `play_number` | Int64 | Sequence number of the play within the game; defaults to the 1-based position of the row in the input when none is supplied. |
| `score_away` | Int64 | Away team's score on the row, taken from score_away or parsed from the first half of a combined "away-home" score string (e.g., "3-2"). |
| `score_home` | Int64 | Home team's score on the row, taken from score_home or parsed from the second half of a combined "away-home" score string (e.g., "3-2"). |
| `batter` | String | MLBAM player id of the batter. |
| `play_type` | String | Play category parsed from the description text, e.g. "single", "strikeout", "groundout", "walk", "stolen_base", "caught_stealing", "pickoff" or "substitution"; "other" for a row that is not a play (a mound visit, a replay review, inning totals) and "unknown" when no pattern matches. A sacrifice keeps the type of the out, with is_sacrifice true. |
| `hit_trajectory` | String | Batted-ball trajectory implied by the out verb: "ground", "fly", "line", "pop" or "foul"; null for plays not described as one of those outs. |
| `fielded_position` | String | Short code of the fielder who starts the play (the first of a chain such as "ss to 1b", or the one after "putout by"), or the field location the ball was hit to when the text names no fielder; on a hit, where the ball went, not who made a later throw; never a base a runner reached. Nearly always null when the batter reached on an error, whose fielder is in `error_position`. |
| `is_hit` | Boolean | True when the batter got a hit (single, double, triple or home run). |
| `is_out` | Boolean | True when the player in batter was put out, including strikeouts, double plays and a runner thrown out on a row of their own. |
| `strikeout_type` | String | Kind of strikeout, "swinging" or "looking", when the text says which; null otherwise. |
| `is_sacrifice` | Boolean | True when the description marks the play as a sacrifice (the scorer's "SAC" or "SF" tag, or "sacrifice fly" / "sacrifice bunt"). |
| `sac_type` | String | Kind of sacrifice, "bunt" or "fly"; null when the play is not one. |
| `is_double_play` | Boolean | True when the batter's own clause says double play, including a strikeout or a hit that ends in one. |
| `rbi` | Int64 | Runs batted in credited on the play, parsed from the RBI notation in the text (1 when RBI appears without a number, 0 when absent). |
| `count_balls` | Int64 | Balls in the count on the final pitch, parsed from the parenthesized count in the description (e.g., 1 from "(1-2 KBFX)"); null when no count is given. |
| `count_strikes` | Int64 | Strikes in the count on the final pitch, parsed from the parenthesized count in the description (e.g., 2 from "(1-2 KBFX)"); null when no count is given. |
| `pitch_sequence` | String | Pitch-by-pitch letter code following the count in the description (e.g., "KBFX"); null when no count is given. |
| `error_position` | String | Position charged with an error on the play, parsed from the error notation in the text; null when no error is described. |
| `unearned` | Boolean | True when the description marks a run on the play as unearned. |
| `runs_scored` | Int64 | Number of runs that scored on the play, counted from the play text: runner clauses that show a runner scoring or reaching home safely, a steal of home, and the batter on a home run or when the batter comes all the way around to score. |
| `scoring_runners` | List | List of names of the runners who scored on the play, including the batter on a home run. |
| `runners_advanced` | List | List of bases gained on the play without scoring, each formatted "<runner>-><base>" (e.g., "Smith->second"), including the batter's own extra bases, steals of second and third, and every base of a runner who moves twice. |
| `outs_on_play` | Int64 | Number of outs recorded on the play, counting the batter's out (also one made after reaching base) and any runner outs in later clauses. |
| `is_scoring_play` | Boolean | Flag indicating that the play put points on the board (1 = scoring play, 0 = not). |
| `description` | String | Raw play-by-play text of the play from which the other fields are parsed (e.g., "Jack Moss singled to left field (1-2 KBFX)."). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import decompose_college_baseball_plays
df = decompose_college_baseball_plays(
    [{"inning": 1, "inning_top_bot": "top", "score": "0-0",
      "description": "Jack Moss singled to left field (1-2 KBFX)."}]
)
print(df.select("play_type", "is_hit", "pitch_sequence").row(0))
```

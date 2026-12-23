---
title: Cricket tutorial
description: "sportsdataverse.cricket reads ESPN's scorecards: every batter, bowler and partnership of a match, the points table, and the day's scores."
sidebar_label: Cricket
sidebar_position: 13
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/14_cricket_intro.ipynb
---

# 🏏 Cricket

> This page is the executed notebook [`14_cricket_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/14_cricket_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/14_cricket_intro.ipynb) to run it yourself.

`sportsdataverse.cricket` reads ESPN's scorecards: every batter, bowler and partnership of a match, the points table,
and the day's scores. It also ships a win probability model for T20 and one-day matches.

The first half of this page is a tour of the functions. The second half is a
[recipe](#recipe-who-really-won-the-final): a final where the scorecard's star isn't the player who won it.

## Cricket in 30 seconds

| Term | Meaning |
|---|---|
| **Innings** | One team's turn to bat. In T20 each team gets one, 20 overs long |
| **Over** | Six balls bowled by one bowler. `4.3` overs is four overs and three balls, not 4.3 |
| **Wicket** | A batter is out. Ten wickets end the innings |
| **Partnership** | The runs two batters add together before one of them is out |
| **Target** | What the team batting second needs. They win as soon as they reach it |

So `161/5 (18/20 ov, target 156)` is 161 runs for the loss of 5 wickets, after 18 of 20 overs, chasing 156: a win with
two overs to spare.

## The toolbox

Every ESPN function returns **polars** by default. Pass `return_as_pandas=True` for pandas, or `return_parsed=False` for
the JSON exactly as ESPN sent it.

| Function | What it gives you |
|---|---|
| [`espn_cricket_scoreboard`](../cricket/reference/site/other.md#espn_cricket_scoreboard) | Today's matches in a league |
| [`espn_cricket_summary`](../cricket/reference/site/other.md#espn_cricket_summary) | One match: scorecards, partnerships, squads, table |
| [`espn_cricket_standings`](../cricket/reference/site/other.md#espn_cricket_standings) | The points table, while a season is on |
| [`espn_cricket_news`](../cricket/reference/site/other.md#espn_cricket_news) | Latest headlines for a league |
| [`cricket_match_state`](../reference/python-helpers/models-and-calculators.md#cricket_match_state) | The state of a chase, from a match summary |
| [`cricket_win_probability`](../reference/python-helpers/models-and-calculators.md#cricket_win_probability) | The batting team's chance of winning from that state |
| [`cricket_wpa`](../reference/python-helpers/models-and-calculators.md#cricket_wpa) | How much each step changed that chance |

## Setup

```sh
pip install sportsdataverse matplotlib
```

No API key is needed. ESPN identifies cricket leagues by number; the Indian Premier League (IPL) is `8048`.


```python
import polars as pl
import sportsdataverse.cricket as cricket

IPL = "8048"
FINAL = 1535465  # the 2026 IPL final, Royal Challengers Bengaluru v Gujarat Titans
```

## Finding a match

On a match day, the scoreboard has one row per match and the `event_id` that opens it:

```python
cricket.espn_cricket_scoreboard(league=IPL).select("event_id", "home_team", "home_score", "away_team", "away_score")
```

It covers the current day only, and is empty between seasons. For an older match, take the number from the end of its
address on [espncricinfo.com](https://www.espncricinfo.com/): it is the same id.

## One match

`espn_cricket_summary` returns a dict of frames, one per section of the match page.


```python
match = cricket.espn_cricket_summary(league=IPL, event_id=FINAL)
{section: frame.shape for section, frame in match.items()}
```




    {'header': (1, 15),
     'matchcards_batting': (11, 12),
     'matchcards_bowling': (6, 10),
     'matchcards_partnerships': (6, 10),
     'rosters': (24, 9),
     'game_info': (1, 7),
     'leaders': (0, 0),
     'standings': (10, 14)}




```python
match["header"].select("league_name", "season_year", "competition_date", "status_description", "neutral_site")
```




    shape: (1, 5)
    ┌───────────────────────┬─────────────┬───────────────────┬────────────────────┬──────────────┐
    │ league_name           ┆ season_year ┆ competition_date  ┆ status_description ┆ neutral_site │
    │ ---                   ┆ ---         ┆ ---               ┆ ---                ┆ ---          │
    │ str                   ┆ i64         ┆ str               ┆ str                ┆ bool         │
    ╞═══════════════════════╪═════════════╪═══════════════════╪════════════════════╪══════════════╡
    │ Indian Premier League ┆ 2026        ┆ 2026-05-31T14:00Z ┆ Result             ┆ true         │
    └───────────────────────┴─────────────┴───────────────────┴────────────────────┴──────────────┘



### Batting

One row per batter, for the last innings of the match: this is Bengaluru's chase. ESPN sends every number in a
scorecard as text, so cast the ones you sort or add up. A batter who never came in has no runs at all, not zero.


```python
batting = match["matchcards_batting"].with_columns(
    pl.col("runs", "balls_faced", "fours", "sixes").cast(pl.Int64, strict=False)
)
batting.drop_nulls("runs").select("player_name", "dismissal", "runs", "balls_faced", "fours", "sixes")
```




    shape: (7, 6)
    ┌─────────────┬───────────┬──────┬─────────────┬───────┬───────┐
    │ player_name ┆ dismissal ┆ runs ┆ balls_faced ┆ fours ┆ sixes │
    │ ---         ┆ ---       ┆ ---  ┆ ---         ┆ ---   ┆ ---   │
    │ str         ┆ str       ┆ i64  ┆ i64         ┆ i64   ┆ i64   │
    ╞═════════════╪═══════════╪══════╪═════════════╪═══════╪═══════╡
    │ VR Iyer     ┆ caught    ┆ 32   ┆ 16          ┆ 4     ┆ 2     │
    │ V Kohli     ┆ not out   ┆ 75   ┆ 42          ┆ 9     ┆ 3     │
    │ D Padikkal  ┆ caught    ┆ 1    ┆ 4           ┆ 0     ┆ 0     │
    │ RM Patidar  ┆ caught    ┆ 15   ┆ 13          ┆ 1     ┆ 1     │
    │ KH Pandya   ┆ lbw       ┆ 1    ┆ 2           ┆ 0     ┆ 0     │
    │ TH David    ┆ caught wk ┆ 24   ┆ 17          ┆ 3     ┆ 1     │
    │ JM Sharma   ┆ not out   ┆ 11   ┆ 14          ┆ 1     ┆ 0     │
    └─────────────┴───────────┴──────┴─────────────┴───────┴───────┘



### Bowling

`conceded` is the runs scored off each bowler, and `economy_rate` is runs per over: under 8 is good in T20.


```python
bowling = match["matchcards_bowling"].with_columns(
    pl.col("conceded", "wickets").cast(pl.Int64), pl.col("overs", "economy_rate").cast(pl.Float64)
)
bowling.sort("economy_rate").select("player_name", "overs", "conceded", "wickets", "economy_rate")
```




    shape: (6, 5)
    ┌───────────────────┬───────┬──────────┬─────────┬──────────────┐
    │ player_name       ┆ overs ┆ conceded ┆ wickets ┆ economy_rate │
    │ ---               ┆ ---   ┆ ---      ┆ ---     ┆ ---          │
    │ str               ┆ f64   ┆ i64      ┆ i64     ┆ f64          │
    ╞═══════════════════╪═══════╪══════════╪═════════╪══════════════╡
    │ Rashid Khan       ┆ 4.0   ┆ 25       ┆ 2       ┆ 6.25         │
    │ M Prasidh Krishna ┆ 1.0   ┆ 7        ┆ 0       ┆ 7.0          │
    │ JO Holder         ┆ 2.0   ┆ 16       ┆ 0       ┆ 8.0          │
    │ Arshad Khan       ┆ 4.0   ┆ 32       ┆ 1       ┆ 8.0          │
    │ Mohammed Siraj    ┆ 4.0   ┆ 36       ┆ 1       ┆ 9.0          │
    │ K Rabada          ┆ 3.0   ┆ 44       ┆ 1       ┆ 14.66        │
    └───────────────────┴───────┴──────────┴─────────┴──────────────┘



### Partnerships

One row per stand, in the order they happened. A `*` in `fow_type` marks the stand that was still going at the end.


```python
match["matchcards_partnerships"].select(
    "wicket_name",
    "partnership_runs",
    "partnership_overs",
    "player1_name",
    "player1_runs",
    "player2_name",
    "player2_runs",
    "fow_type",
)
```




    shape: (6, 8)
    ┌────────────┬────────────┬────────────┬────────────┬───────────┬───────────┬───────────┬──────────┐
    │ wicket_nam ┆ partnershi ┆ partnershi ┆ player1_na ┆ player1_r ┆ player2_n ┆ player2_r ┆ fow_type │
    │ e          ┆ p_runs     ┆ p_overs    ┆ me         ┆ uns       ┆ ame       ┆ uns       ┆ ---      │
    │ ---        ┆ ---        ┆ ---        ┆ ---        ┆ ---       ┆ ---       ┆ ---       ┆ str      │
    │ str        ┆ str        ┆ str        ┆ str        ┆ str       ┆ str       ┆ str       ┆          │
    ╞════════════╪════════════╪════════════╪════════════╪═══════════╪═══════════╪═══════════╪══════════╡
    │ 1st        ┆ 62         ┆ 4.3        ┆ V Kohli    ┆ 29        ┆ VR Iyer   ┆ 32        ┆          │
    │ 2nd        ┆ 1          ┆ 0.4        ┆ V Kohli    ┆ 0         ┆ D         ┆ 1         ┆          │
    │            ┆            ┆            ┆            ┆           ┆ Padikkal  ┆           ┆          │
    │ 3rd        ┆ 26         ┆ 3.1        ┆ V Kohli    ┆ 10        ┆ RM        ┆ 15        ┆          │
    │            ┆            ┆            ┆            ┆           ┆ Patidar   ┆           ┆          │
    │ 4th        ┆ 2          ┆ 0.3        ┆ V Kohli    ┆ 1         ┆ KH Pandya ┆ 1         ┆          │
    │ 5th        ┆ 41         ┆ 5.1        ┆ V Kohli    ┆ 17        ┆ TH David  ┆ 24        ┆          │
    │ 6th        ┆ 29         ┆ 4.0        ┆ V Kohli    ┆ 18        ┆ JM Sharma ┆ 11        ┆ *        │
    └────────────┴────────────┴────────────┴────────────┴───────────┴───────────┴───────────┴──────────┘



### Captains and venue

`rosters` lists both squads; `captain` picks out one row per team.


```python
match["rosters"].filter(pl.col("captain") == True).select("home_away", "athlete", "winner")
```




    shape: (2, 3)
    ┌───────────┬───────────────┬────────┐
    │ home_away ┆ athlete       ┆ winner │
    │ ---       ┆ ---           ┆ ---    │
    │ str       ┆ str           ┆ bool   │
    ╞═══════════╪═══════════════╪════════╡
    │ home      ┆ Rajat Patidar ┆ true   │
    │ away      ┆ Shubman Gill  ┆ false  │
    └───────────┴───────────────┴────────┘




```python
match["game_info"].select("venue_full_name", "venue_city", "venue_country")
```




    shape: (1, 3)
    ┌─────────────────────────────────┬────────────┬───────────────┐
    │ venue_full_name                 ┆ venue_city ┆ venue_country │
    │ ---                             ┆ ---        ┆ ---           │
    │ str                             ┆ str        ┆ str           │
    ╞═════════════════════════════════╪════════════╪═══════════════╡
    │ Narendra Modi Stadium, Motera,… ┆ Ahmedabad  ┆ India         │
    └─────────────────────────────────┴────────────┴───────────────┘



## The points table

A match summary carries the table as it stood, which is also how to read a finished season. `netrr` is net run rate,
the tiebreaker: runs scored per over minus runs allowed per over.


```python
match["standings"].select("rank", "team", "matches_played", "matches_won", "matches_lost", "match_points", "netrr")
```




    shape: (10, 7)
    ┌──────┬─────────────────────┬────────────────┬─────────────┬──────────────┬──────────────┬────────┐
    │ rank ┆ team                ┆ matches_played ┆ matches_won ┆ matches_lost ┆ match_points ┆ netrr  │
    │ ---  ┆ ---                 ┆ ---            ┆ ---         ┆ ---          ┆ ---          ┆ ---    │
    │ i64  ┆ str                 ┆ i64            ┆ i64         ┆ i64          ┆ i64          ┆ f64    │
    ╞══════╪═════════════════════╪════════════════╪═════════════╪══════════════╪══════════════╪════════╡
    │ 1    ┆ Royal Challengers   ┆ 14             ┆ 9           ┆ 5            ┆ 18           ┆ 0.783  │
    │      ┆ Bengaluru           ┆                ┆             ┆              ┆              ┆        │
    │ 2    ┆ Gujarat Titans      ┆ 14             ┆ 9           ┆ 5            ┆ 18           ┆ 0.695  │
    │ 3    ┆ Sunrisers Hyderabad ┆ 14             ┆ 9           ┆ 5            ┆ 18           ┆ 0.524  │
    │ 4    ┆ Rajasthan Royals    ┆ 14             ┆ 8           ┆ 6            ┆ 16           ┆ 0.189  │
    │ 5    ┆ Punjab Kings        ┆ 14             ┆ 7           ┆ 6            ┆ 15           ┆ 0.309  │
    │ 6    ┆ Delhi Capitals      ┆ 14             ┆ 7           ┆ 7            ┆ 14           ┆ -0.651 │
    │ 7    ┆ Kolkata Knight      ┆ 14             ┆ 6           ┆ 7            ┆ 13           ┆ -0.147 │
    │      ┆ Riders              ┆                ┆             ┆              ┆              ┆        │
    │ 8    ┆ Chennai Super Kings ┆ 14             ┆ 6           ┆ 8            ┆ 12           ┆ -0.345 │
    │ 9    ┆ Mumbai Indians      ┆ 14             ┆ 4           ┆ 10           ┆ 8            ┆ -0.584 │
    │ 10   ┆ Lucknow Super       ┆ 14             ┆ 4           ┆ 10           ┆ 8            ┆ -0.74  │
    │      ┆ Giants              ┆                ┆             ┆              ┆              ┆        │
    └──────┴─────────────────────┴────────────────┴─────────────┴──────────────┴──────────────┴────────┘



During a season, `espn_cricket_standings(league=IPL)` returns the current table. Tournaments with groups put them all
in one frame, told apart by the `group` column.

## Recipe: who really won the final?

**The brief:** you're writing the report on the 2026 final. The scorecard says Virat Kohli, 75 not out. Your editor wants
to know if that is the story, or just the biggest number.

A run is worth more when the match is close and less when it is nearly won. So don't count runs: ask how much each
partnership changed Bengaluru's chance of winning.

### 1. The list you were handed

Runs, sorted.


```python
batting.drop_nulls("runs").sort("runs", descending=True).select("player_name", "runs", "balls_faced").head(4)
```




    shape: (4, 3)
    ┌─────────────┬──────┬─────────────┐
    │ player_name ┆ runs ┆ balls_faced │
    │ ---         ┆ ---  ┆ ---         │
    │ str         ┆ i64  ┆ i64         │
    ╞═════════════╪══════╪═════════════╡
    │ V Kohli     ┆ 75   ┆ 42          │
    │ VR Iyer     ┆ 32   ┆ 16          │
    │ TH David    ┆ 24   ┆ 17          │
    │ RM Patidar  ┆ 15   ┆ 13          │
    └─────────────┴──────┴─────────────┘



Kohli has more than twice anyone else. He also batted through the whole innings, so his 75 is spread over six different
partnerships, some of them after the result was hardly in doubt.

### 2. Rebuild the chase

The partnerships have everything needed: add up the runs and balls, and count a wicket at the end of each stand except
the last. Overs need care. `4.3` means 4 x 6 + 3 = 27 balls, so summing the column as a decimal would be wrong.


```python
overs = pl.col("partnership_overs").str.split_exact(".", 1)
stands = (
    match["matchcards_partnerships"]
    .select(
        stand=pl.col("wicket_name"),
        batters=pl.col("player1_name") + " & " + pl.col("player2_name"),
        stand_runs=pl.col("partnership_runs").cast(pl.Int64),
        stand_balls=overs.struct.field("field_0").cast(pl.Int64) * 6 + overs.struct.field("field_1").cast(pl.Int64),
        fell=(pl.col("fow_type") != "*").cast(pl.Int64),
    )
    .with_columns(
        runs=pl.col("stand_runs").cum_sum(),
        balls_bowled=pl.col("stand_balls").cum_sum(),
        wickets=pl.col("fell").cum_sum(),
    )
)
stands.select("stand", "batters", "stand_runs", "stand_balls", "runs", "wickets", "balls_bowled")
```




    shape: (6, 7)
    ┌───────┬──────────────────────┬────────────┬─────────────┬──────┬─────────┬──────────────┐
    │ stand ┆ batters              ┆ stand_runs ┆ stand_balls ┆ runs ┆ wickets ┆ balls_bowled │
    │ ---   ┆ ---                  ┆ ---        ┆ ---         ┆ ---  ┆ ---     ┆ ---          │
    │ str   ┆ str                  ┆ i64        ┆ i64         ┆ i64  ┆ i64     ┆ i64          │
    ╞═══════╪══════════════════════╪════════════╪═════════════╪══════╪═════════╪══════════════╡
    │ 1st   ┆ V Kohli & VR Iyer    ┆ 62         ┆ 27          ┆ 62   ┆ 1       ┆ 27           │
    │ 2nd   ┆ V Kohli & D Padikkal ┆ 1          ┆ 4           ┆ 63   ┆ 2       ┆ 31           │
    │ 3rd   ┆ V Kohli & RM Patidar ┆ 26         ┆ 19          ┆ 89   ┆ 3       ┆ 50           │
    │ 4th   ┆ V Kohli & KH Pandya  ┆ 2          ┆ 3           ┆ 91   ┆ 4       ┆ 53           │
    │ 5th   ┆ V Kohli & TH David   ┆ 41         ┆ 31          ┆ 132  ┆ 5       ┆ 84           │
    │ 6th   ┆ V Kohli & JM Sharma  ┆ 29         ┆ 24          ┆ 161  ┆ 5       ┆ 108          │
    └───────┴──────────────────────┴────────────┴─────────────┴──────┴─────────┴──────────────┘



The last row has to match the final score: 161 for 5 after 108 balls, which is 18 overs. It does.

### 3. Score each moment

`cricket_match_state` reads the target and the match details from the raw summary. Give it the runs, wickets and balls
after each stand, plus a row for the start of the chase, and `cricket_win_probability` prices them all.
`cricket_wpa` takes the difference from one row to the next.


```python
raw = cricket.espn_cricket_summary(league=IPL, event_id=FINAL, return_parsed=False)
end = cricket.cricket_match_state(raw, fmt="t20")

moments = ["runs", "wickets", "balls_bowled"]
start = pl.DataFrame({column: [0] for column in moments})
states = end.drop(moments).join(pl.concat([start, stands.select(moments)]), how="cross").select(end.columns)
chase = cricket.cricket_wpa(cricket.cricket_win_probability(states))

swings = stands.join(chase.select("balls_bowled", "win_prob", "wpa_batting"), on="balls_bowled")
swings.select("stand", "batters", "stand_runs", "stand_balls", pl.col("win_prob", "wpa_batting").round(3))
```




    shape: (6, 6)
    ┌───────┬──────────────────────┬────────────┬─────────────┬──────────┬─────────────┐
    │ stand ┆ batters              ┆ stand_runs ┆ stand_balls ┆ win_prob ┆ wpa_batting │
    │ ---   ┆ ---                  ┆ ---        ┆ ---         ┆ ---      ┆ ---         │
    │ str   ┆ str                  ┆ i64        ┆ i64         ┆ f64      ┆ f64         │
    ╞═══════╪══════════════════════╪════════════╪═════════════╪══════════╪═════════════╡
    │ 1st   ┆ V Kohli & VR Iyer    ┆ 62         ┆ 27          ┆ 0.831    ┆ 0.447       │
    │ 2nd   ┆ V Kohli & D Padikkal ┆ 1          ┆ 4           ┆ 0.795    ┆ -0.036      │
    │ 3rd   ┆ V Kohli & RM Patidar ┆ 26         ┆ 19          ┆ 0.815    ┆ 0.02        │
    │ 4th   ┆ V Kohli & KH Pandya  ┆ 2          ┆ 3           ┆ 0.847    ┆ 0.031       │
    │ 5th   ┆ V Kohli & TH David   ┆ 41         ┆ 31          ┆ 0.87     ┆ 0.023       │
    │ 6th   ┆ V Kohli & JM Sharma  ┆ 29         ┆ 24          ┆ 1.0      ┆ 0.13        │
    └───────┴──────────────────────┴────────────┴─────────────┴──────────┴─────────────┘



Chasing 156, Bengaluru started as slight underdogs at 38%. After 27 balls they were at 83%. Nothing later moved the
match by more than 13 points. Ignore the steps of two or three points: they are within the model's noise, and the fourth
wicket even nudges the number up.

### 4. Who did it inside that stand?


```python
iyer, kohli = (batting.filter(pl.col("player_name") == name).row(0, named=True) for name in ("VR Iyer", "V Kohli"))
opening = match["matchcards_partnerships"].row(0, named=True)
print(f"Opening stand: Iyer {opening['player2_runs']}, Kohli {opening['player1_runs']}")
print(f"Iyer:  {iyer['runs']} off {iyer['balls_faced']} balls, {iyer['runs'] / iyer['balls_faced']:.2f} runs a ball")
print(
    f"Kohli: {kohli['runs']} off {kohli['balls_faced']} balls, {kohli['runs'] / kohli['balls_faced']:.2f} runs a ball"
)
```

    Opening stand: Iyer 32, Kohli 29
    Iyer:  32 off 16 balls, 2.00 runs a ball
    Kohli: 75 off 42 balls, 1.79 runs a ball


### 5. The chart for the report


```python
import matplotlib.pyplot as plt

fig, ax = plt.subplots(figsize=(9, 5))
over = chase["balls_bowled"] / 6
ax.plot(over, chase["win_prob"], color="#b8b8b8", lw=2, zorder=1)
ax.plot(over[:2], chase["win_prob"][:2], color="#c8102e", lw=4, zorder=2)
ax.scatter(over, chase["win_prob"], color="#333333", s=35, zorder=3)
ax.axhline(0.5, color="#999999", lw=0.8, ls=":")
ax.annotate(
    "Kohli and Iyer add 62 in 27 balls:\n38% becomes 83%",
    (2.6, 0.62),
    xytext=(5.5, 0.5),
    color="#c8102e",
    va="center",
    arrowprops={"arrowstyle": "-", "color": "#c8102e"},
)
for x, y, wickets in zip(over[1:-1], chase["win_prob"][1:-1], chase["wickets"][1:-1]):
    ax.annotate(
        f"{wickets} down",
        (x, y),
        xytext=(0, -16 if wickets in (2, 3) else 9),
        textcoords="offset points",
        ha="center",
        fontsize=8,
        color="#666666",
    )
ax.set(xlim=(0, 20), xticks=range(0, 21, 4), ylim=(0.25, 1.05), xlabel="Overs", ylabel="Bengaluru's chance of winning")
ax.yaxis.set_major_formatter("{x:.0%}")
ax.set_title("The 2026 IPL final was won in the first five overs", loc="left")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](14_cricket_intro_files/14_cricket_intro_30_0.png)



**The answer:** the story is the start, not the 75. Venkatesh Iyer's 32 off 16 balls was the bigger half of the stand that
turned the match; Kohli then made sure nobody gave it back. Three caveats for the editor. The model knows the score,
wickets, balls and target, but not the pitch or the bowlers to come. It prices whole partnerships here, because ESPN's
summary has no ball-by-ball. And it covers the chase only: holding Gujarat to 155 set all of this up.

To run it on another T20, change `FINAL`. For a one-day match, also pass `fmt="odi"`. There is no model for Tests.

## Where to next

- [Cricket, ball by ball](37_cricket_ball_by_ball.md): open files with every delivery, and who should bowl the last overs.
- Every function is documented under **Cricket → Reference** in the sidebar.
- For player logs, stack `matchcards_batting` and `matchcards_bowling` over many `event_id`s.
- In R, [cricketdata](https://pkg.robjhyndman.com/cricketdata/) covers ball-by-ball records.

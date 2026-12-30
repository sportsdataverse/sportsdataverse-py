---
title: Golf (ESPN and PGA TOUR) tutorial
description: "Leaderboards from ESPN for the PGA Tour, LPGA and DP World Tour, and the PGA Tour's own numbers: every stat since the 1980s, hole by hole difficulty, and strokes gained. No key needed."
sidebar_label: Golf (ESPN and PGA TOUR)
sidebar_position: 23
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/23_golf_intro.ipynb
---

# ⛳ Golf

> This page is the executed notebook [`23_golf_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/23_golf_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/23_golf_intro.ipynb) to run it yourself.

Leaderboards from ESPN for the PGA Tour, LPGA and DP World Tour, and the PGA Tour's own numbers: every stat since the 1980s, hole by
hole difficulty, and strokes gained. No key needed.

The page ends with a [recipe](#recipe-who-will-still-be-good-next-season): some great seasons repeat and some don't. Which part of a
golfer's game tells you?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| The latest leaderboard, any tour | [`espn_golf_leaderboard`](../golf/reference/site.md#espn_golf_leaderboard) |
| A PGA Tour season's events, winners and purses | [`pgatour_schedule`](../golf/reference/pgatour/other.md#pgatour_schedule) |
| A PGA Tour leaderboard with round scores | [`pgatour_leaderboard`](../golf/reference/pgatour/other.md#pgatour_leaderboard) |
| How each hole played | [`pgatour_course_stats`](../golf/reference/pgatour/other.md#pgatour_course_stats) |
| Any PGA Tour stat, any season | [`pgatour_stat_catalog`](../golf/reference/pgatour/other.md#pgatour_stat_catalog) to find it, [`pgatour_stat_details`](../golf/reference/pgatour/other.md#pgatour_stat_details) to get it |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import golf

SEASON = 2026
```

## The latest leaderboard

`league` picks the tour: `pga`, `lpga` or `eur` (the DP World Tour):


```python
golf.espn_golf_leaderboard(league="lpga").select("event_name", "position", "player_name", "to_par").head()
```




    shape: (5, 4)
    ┌─────────────────────────────┬──────────┬──────────────────────┬────────┐
    │ event_name                  ┆ position ┆ player_name          ┆ to_par │
    │ ---                         ┆ ---      ┆ ---                  ┆ ---    │
    │ str                         ┆ str      ┆ str                  ┆ i64    │
    ╞═════════════════════════════╪══════════╪══════════════════════╪════════╡
    │ CME Group Tour Championship ┆ 1        ┆ Jeeno Thitikul       ┆ -24    │
    │ CME Group Tour Championship ┆ 2        ┆ Aki Iwai             ┆ -22    │
    │ CME Group Tour Championship ┆ 3        ┆ Nelly Korda          ┆ -20    │
    │ CME Group Tour Championship ┆ T4       ┆ Pajaree Anannarukarn ┆ -19    │
    │ CME Group Tour Championship ┆ T4       ┆ Yan Liu              ┆ -19    │
    └─────────────────────────────┴──────────┴──────────────────────┴────────┘



## A season's events

`purse` is the prize money. The `tournament_id` opens everything else about an event:


```python
events = golf.pgatour_schedule(year=SEASON)
events.select("tournament_id", "tournament_name", "champion", "purse").head(8)
```




    shape: (8, 4)
    ┌───────────────┬─────────────────────────────────┬───────────────────┬─────────────┐
    │ tournament_id ┆ tournament_name                 ┆ champion          ┆ purse       │
    │ ---           ┆ ---                             ┆ ---               ┆ ---         │
    │ str           ┆ str                             ┆ str               ┆ str         │
    ╞═══════════════╪═════════════════════════════════╪═══════════════════╪═════════════╡
    │ R2026006      ┆ Sony Open in Hawaii             ┆ Chris Gotterup    ┆ $9,100,000  │
    │ R2026002      ┆ The American Express            ┆ Scottie Scheffler ┆ $9,200,000  │
    │ R2026004      ┆ Farmers Insurance Open          ┆ Justin Rose       ┆ $9,600,000  │
    │ R2026003      ┆ WM Phoenix Open                 ┆ Chris Gotterup    ┆ $9,600,000  │
    │ R2026005      ┆ AT&T Pebble Beach Pro-Am        ┆ Collin Morikawa   ┆ $20,000,000 │
    │ R2026007      ┆ The Genesis Invitational        ┆ Jacob Bridgeman   ┆ $20,000,000 │
    │ R2026010      ┆ Cognizant Classic in The Palm … ┆ Nico Echavarria   ┆ $9,600,000  │
    │ R2026009      ┆ Arnold Palmer Invitational pre… ┆ Akshay Bhatia     ┆ $20,000,000 │
    └───────────────┴─────────────────────────────────┴───────────────────┴─────────────┘



## One tournament

The 2026 Masters is `R2026014`:


```python
masters = "R2026014"
golf.pgatour_leaderboard(masters).select(
    "position", "display_name", "total", "round_1", "round_2", "round_3", "round_4"
).head(6)
```




    shape: (6, 7)
    ┌──────────┬───────────────────┬───────┬─────────┬─────────┬─────────┬─────────┐
    │ position ┆ display_name      ┆ total ┆ round_1 ┆ round_2 ┆ round_3 ┆ round_4 │
    │ ---      ┆ ---               ┆ ---   ┆ ---     ┆ ---     ┆ ---     ┆ ---     │
    │ str      ┆ str               ┆ str   ┆ i64     ┆ i64     ┆ i64     ┆ i64     │
    ╞══════════╪═══════════════════╪═══════╪═════════╪═════════╪═════════╪═════════╡
    │ 1        ┆ Rory McIlroy      ┆ -12   ┆ 67      ┆ 65      ┆ 73      ┆ 71      │
    │ 2        ┆ Scottie Scheffler ┆ -11   ┆ 70      ┆ 74      ┆ 65      ┆ 68      │
    │ T3       ┆ Tyrrell Hatton    ┆ -10   ┆ 74      ┆ 66      ┆ 72      ┆ 66      │
    │ T3       ┆ Russell Henley    ┆ -10   ┆ 73      ┆ 71      ┆ 66      ┆ 68      │
    │ T3       ┆ Justin Rose       ┆ -10   ┆ 70      ┆ 69      ┆ 69      ┆ 70      │
    │ T3       ┆ Cameron Young     ┆ -10   ┆ 73      ┆ 67      ┆ 65      ┆ 73      │
    └──────────┴───────────────────┴───────┴─────────┴─────────┴─────────┴─────────┘



Rory McIlroy held off Scottie Scheffler by one. Now the course. `scoring_average_diff` is how far over par the field averaged on
each hole:


```python
holes = golf.pgatour_course_stats(masters).filter(pl.col("round_header") == "All Rounds")
holes = holes.sort("scoring_average_diff", descending=True).select(
    "hole_number", "par", "yards", "scoring_average_diff", "birdies", "bogeys"
)
pl.concat([holes.head(3), holes.tail(3)])
```




    shape: (6, 6)
    ┌─────────────┬─────┬───────┬──────────────────────┬─────────┬────────┐
    │ hole_number ┆ par ┆ yards ┆ scoring_average_diff ┆ birdies ┆ bogeys │
    │ ---         ┆ --- ┆ ---   ┆ ---                  ┆ ---     ┆ ---    │
    │ i64         ┆ i64 ┆ i64   ┆ f64                  ┆ i64     ┆ i64    │
    ╞═════════════╪═════╪═══════╪══════════════════════╪═════════╪════════╡
    │ 5           ┆ 4   ┆ 495   ┆ 0.297                ┆ 15      ┆ 93     │
    │ 11          ┆ 4   ┆ 520   ┆ 0.293                ┆ 17      ┆ 73     │
    │ 17          ┆ 4   ┆ 450   ┆ 0.238                ┆ 22      ┆ 69     │
    │ 13          ┆ 5   ┆ 545   ┆ -0.238               ┆ 110     ┆ 28     │
    │ 2           ┆ 5   ┆ 585   ┆ -0.293               ┆ 111     ┆ 17     │
    │ 8           ┆ 5   ┆ 570   ┆ -0.376               ┆ 109     ┆ 12     │
    └─────────────┴─────┴───────┴──────────────────────┴─────────┴────────┘



The par-4 5th played hardest. The three easiest were all par 5s, where the field made birdie after birdie.

## Strokes gained

The stat that changed golf. It asks how many shots a player saved against the field, and where: off the tee, on the approach, around the
green, or putting. [`pgatour_stat_catalog`](../golf/reference/pgatour/other.md#pgatour_stat_catalog) lists the ids:


```python
golf.pgatour_stat_catalog().filter(pl.col("category") == "STROKES_GAINED").select("stat_id", "stat_title")
```




    shape: (6, 2)
    ┌─────────┬────────────────────────┐
    │ stat_id ┆ stat_title             │
    │ ---     ┆ ---                    │
    │ str     ┆ str                    │
    ╞═════════╪════════════════════════╡
    │ 02675   ┆ SG: Total              │
    │ 02674   ┆ SG: Tee-to-Green       │
    │ 02567   ┆ SG: Off-the-Tee        │
    │ 02568   ┆ SG: Approach the Green │
    │ 02569   ┆ SG: Around-the-Green   │
    │ 02564   ┆ SG: Putting            │
    └─────────┴────────────────────────┘



Then ask for one stat and one season. Each player has a few rows; `Avg` is the average per round:


```python
def strokes_gained(stat_id, year):
    return (
        golf.pgatour_stat_details(stat_id, year=year)
        .filter(pl.col("stat_name") == "Avg")
        .select("player_id", "player_name", gained=pl.col("stat_value").cast(pl.Float64))
    )


strokes_gained("02675", SEASON).head()
```




    shape: (5, 3)
    ┌───────────┬───────────────────┬────────┐
    │ player_id ┆ player_name       ┆ gained │
    │ ---       ┆ ---               ┆ ---    │
    │ str       ┆ str               ┆ f64    │
    ╞═══════════╪═══════════════════╪════════╡
    │ 46046     ┆ Scottie Scheffler ┆ 2.249  │
    │ 40098     ┆ Matt Fitzpatrick  ┆ 1.359  │
    │ 36884     ┆ Ben Kohles        ┆ 1.355  │
    │ 28237     ┆ Rory McIlroy      ┆ 1.341  │
    │ 57869     ┆ Ben James         ┆ 1.316  │
    └───────────┴───────────────────┴────────┘



Scheffler beat the field by more than two shots a round. Nobody else reached one and a half.

## Recipe: Who will still be good next season?

**The brief:** you're picking a fantasy golf team, or signing players to wear your logo, before the new season starts. Last season's
top 30 is in front of you. Some of them drove the ball better than everyone. Some had the putting year of their lives. Which ones do
you trust?

### 1. Get every season

Five numbers a player, fifteen seasons:


```python
PARTS = {"tee": "02567", "approach": "02568", "around": "02569", "putt": "02564", "total": "02675"}

seasons = pl.concat(
    strokes_gained(stat_id, year).with_columns(year=year, part=pl.lit(part))
    for part, stat_id in PARTS.items()
    for year in range(2012, SEASON + 1)
)
golfers = seasons.pivot(on="part", index=["player_id", "player_name", "year"], values="gained").drop_nulls()
print(golfers.height, "player seasons")
golfers.filter(pl.col("year") == SEASON).sort("total", descending=True).head()
```

    2800 player seasons





    shape: (5, 8)
    ┌───────────┬───────────────────┬──────┬───────┬──────────┬────────┬───────┬───────┐
    │ player_id ┆ player_name       ┆ year ┆ tee   ┆ approach ┆ around ┆ putt  ┆ total │
    │ ---       ┆ ---               ┆ ---  ┆ ---   ┆ ---      ┆ ---    ┆ ---   ┆ ---   │
    │ str       ┆ str               ┆ i32  ┆ f64   ┆ f64      ┆ f64    ┆ f64   ┆ f64   │
    ╞═══════════╪═══════════════════╪══════╪═══════╪══════════╪════════╪═══════╪═══════╡
    │ 46046     ┆ Scottie Scheffler ┆ 2026 ┆ 0.61  ┆ 0.673    ┆ 0.392  ┆ 0.574 ┆ 2.249 │
    │ 40098     ┆ Matt Fitzpatrick  ┆ 2026 ┆ 0.098 ┆ 0.605    ┆ 0.494  ┆ 0.161 ┆ 1.359 │
    │ 36884     ┆ Ben Kohles        ┆ 2026 ┆ 0.215 ┆ 0.75     ┆ 0.202  ┆ 0.189 ┆ 1.355 │
    │ 28237     ┆ Rory McIlroy      ┆ 2026 ┆ 0.737 ┆ 0.374    ┆ -0.014 ┆ 0.243 ┆ 1.341 │
    │ 57869     ┆ Ben James         ┆ 2026 ┆ 0.402 ┆ 0.436    ┆ 0.145  ┆ 0.333 ┆ 1.316 │
    └───────────┴───────────────────┴──────┴───────┴──────────┴────────┴───────┴───────┘



### 2. See which part comes back

Pair each season with the same player's next one. A correlation of 1 means the part repeats exactly, and 0 means last year says
nothing:


```python
following = golfers.select("player_id", pl.col("year") - 1, *[pl.col(part).alias(f"next_{part}") for part in PARTS])
pairs = golfers.join(following, on=["player_id", "year"])


def repeats(data):
    return pl.DataFrame(
        {
            "part": list(PARTS),
            "repeats": [data.select(pl.corr(p, f"next_{p}")).item() for p in PARTS],
            "predicts_next_total": [data.select(pl.corr(p, "next_total")).item() for p in PARTS],
        }
    ).with_columns(pl.col("repeats", "predicts_next_total").round(2))


print(pairs.height, "pairs")
repeats(pairs)
```

    2016 pairs





    shape: (5, 3)
    ┌──────────┬─────────┬─────────────────────┐
    │ part     ┆ repeats ┆ predicts_next_total │
    │ ---      ┆ ---     ┆ ---                 │
    │ str      ┆ f64     ┆ f64                 │
    ╞══════════╪═════════╪═════════════════════╡
    │ tee      ┆ 0.74    ┆ 0.41                │
    │ approach ┆ 0.6     ┆ 0.41                │
    │ around   ┆ 0.58    ┆ 0.24                │
    │ putt     ┆ 0.53    ┆ 0.15                │
    │ total    ┆ 0.62    ┆ 0.62                │
    └──────────┴─────────┴─────────────────────┘



Driving is the most reliable skill in golf, and putting the least. The second column matters more: a good season off the tee or on the
approach says a lot about next season's total. A good putting season says little.

### 3. Test it on golfers with the same results

Take everyone who beat the field by half a shot a round or more. Split them by where it came from, then look one year on.
Seasons before 2020 and seasons since are kept apart, to see if the answer holds:


```python
good = pairs.filter(pl.col("total") >= 0.5).with_columns(
    putters=pl.col("putt") >= pl.col("total") / 2, recent=pl.col("year") >= 2020
)
split = good.group_by("recent", "putters").agg(
    golfers=pl.len(),
    this_year=pl.col("total").mean().round(2),
    next_year=pl.col("next_total").mean().round(2),
    still_good=(pl.col("next_total") >= 0.5).mean().round(2),
)
split.sort("recent", "putters")
```




    shape: (4, 6)
    ┌────────┬─────────┬─────────┬───────────┬───────────┬────────────┐
    │ recent ┆ putters ┆ golfers ┆ this_year ┆ next_year ┆ still_good │
    │ ---    ┆ ---     ┆ ---     ┆ ---       ┆ ---       ┆ ---        │
    │ bool   ┆ bool    ┆ u32     ┆ f64       ┆ f64       ┆ f64        │
    ╞════════╪═════════╪═════════╪═══════════╪═══════════╪════════════╡
    │ false  ┆ false   ┆ 347     ┆ 0.99      ┆ 0.76      ┆ 0.64       │
    │ false  ┆ true    ┆ 65      ┆ 0.76      ┆ 0.32      ┆ 0.49       │
    │ true   ┆ false   ┆ 219     ┆ 1.01      ┆ 0.77      ┆ 0.65       │
    │ true   ┆ true    ┆ 70      ┆ 0.71      ┆ 0.38      ┆ 0.36       │
    └────────┴─────────┴─────────┴───────────┴───────────┴────────────┘



Both periods agree. Golfers who got there without the putter kept about three quarters of their edge the next year. The ones who
leaned on the putter kept about half or less. They started a little lower too, but not by enough to explain it.

### 4. The chart


```python
table = repeats(pairs).filter(pl.col("part") != "total").sort("predicts_next_total")
names = {"tee": "Driving", "approach": "Approach", "around": "Around the green", "putt": "Putting"}
fig, ax = plt.subplots(figsize=(8, 3.6))
colors = ["#b23a48" if part == "putt" else "#2e7d5b" for part in table["part"]]
bars = ax.barh([names[part] for part in table["part"]], table["predicts_next_total"], color=colors)
ax.bar_label(bars, fmt="%.2f", padding=4)
ax.set_xlabel("correlation with next season's strokes gained")
ax.set_title("Putting tells you the least about next year", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](23_golf_intro_files/23_golf_intro_26_0.png)



### 5. Ask it about this season

The golfers who gained half a shot or more, and got at least half of it with the putter:


```python
golfers.filter((pl.col("year") == SEASON) & (pl.col("total") >= 0.5) & (pl.col("putt") >= pl.col("total") / 2)).sort(
    "total", descending=True
).select("player_name", "total", "putt").head(8)
```




    shape: (8, 3)
    ┌─────────────────────────┬───────┬───────┐
    │ player_name             ┆ total ┆ putt  │
    │ ---                     ┆ ---   ┆ ---   │
    │ str                     ┆ f64   ┆ f64   │
    ╞═════════════════════════╪═══════╪═══════╡
    │ Jacob Bridgeman         ┆ 1.077 ┆ 0.757 │
    │ Sam Burns               ┆ 0.939 ┆ 0.627 │
    │ Russell Henley          ┆ 0.895 ┆ 0.481 │
    │ Maverick McNealy        ┆ 0.836 ┆ 0.494 │
    │ Christiaan Bezuidenhout ┆ 0.766 ┆ 0.474 │
    │ Beau Hossler            ┆ 0.698 ┆ 0.521 │
    │ Akshay Bhatia           ┆ 0.644 ┆ 0.483 │
    │ Robert MacIntyre        ┆ 0.635 ┆ 0.489 │
    └─────────────────────────┴───────┴───────┘



**The answer:** trust the ones who hit the ball well, and be careful with the ones who putted well. Golfers who gained half a shot a round
without leaning on the putter did it again about 65% of the time. For the ones who leaned on it, that was 36% since 2020 and 49% before.
On this year's list, Jacob Bridgeman and Sam Burns got more than two thirds of their edge on the greens.

Putting isn't all luck. It does carry over, just less than the rest. And these pairs only include golfers who played enough rounds
in both seasons, so anyone who got hurt or lost their tour card is missing. Leave room for that when you pick.

## Where to next

- [More golf tours](38_golf_tours_intro.md): the LPGA, the Ladies European Tour and amateur golf.
- [Prediction markets](18_prediction_markets_intro.md): what people are paying for a golfer to win.
- [Formula 1 and other sources](19_more_sources_intro.md): the same question about drivers.
- [Lacrosse](24_lacrosse_intro.md): another shot that looks better than it is.

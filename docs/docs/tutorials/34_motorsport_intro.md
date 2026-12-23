---
title: NASCAR, IndyCar and MotoGP tutorial
description: "Schedules, standings and results from the series themselves, and ESPN's racing scoreboard for all of them in one shape. No key needed. Formula 1 has its own source, in Formula 1 and more."
sidebar_label: NASCAR, IndyCar and MotoGP
sidebar_position: 34
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/34_motorsport_intro.ipynb
---

# 🏁 NASCAR, IndyCar and MotoGP

> This page is the executed notebook [`34_motorsport_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/34_motorsport_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/34_motorsport_intro.ipynb) to run it yourself.

Schedules, standings and results from the series themselves, and ESPN's racing scoreboard for all of them in one shape. No key needed.
Formula 1 has its own source, in [Formula 1 and more](19_more_sources_intro.md).

The page ends with a [recipe](#recipe-how-much-is-pole-worth): on which tracks does starting at the front decide the race?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| NASCAR races, all three national series | [`nascar_race_list`](../racing/reference/nascar.md#nascar_race_list) |
| NASCAR points | [`nascar_driver_points`](../racing/reference/nascar.md#nascar_driver_points) |
| IndyCar standings and every winner | [`indycar_standings`](../racing/reference/indycar.md#indycar_standings), [`indycar_race_winners`](../racing/reference/indycar.md#indycar_race_winners) |
| MotoGP, Moto2 and Moto3 | [`motogp_seasons`](../racing/reference/motogp.md#motogp_seasons), [`motogp_categories`](../racing/reference/motogp.md#motogp_categories), [`motogp_standings`](../racing/reference/motogp.md#motogp_standings) |
| Any series, one shape | [`espn_racing_scoreboard`](../racing/reference/site.md#espn_racing_scoreboard) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import racing

SEASON = 2026
```

## A NASCAR season

`series_id` is 1 for the Cup Series, and 2 and 3 for the two series below it. One call has the season for all three.


```python
races = racing.nascar_race_list(season=SEASON)
cup = races.filter(pl.col("series_id") == 1)
cup.select("race_date", "race_name", "track_name", "number_of_lead_changes", "number_of_cautions", "margin_of_victory").head(8)
```




    shape: (8, 6)
    ┌────────────────┬────────────────┬────────────────┬───────────────┬───────────────┬───────────────┐
    │ race_date      ┆ race_name      ┆ track_name     ┆ number_of_lea ┆ number_of_cau ┆ margin_of_vic │
    │ ---            ┆ ---            ┆ ---            ┆ d_changes     ┆ tions         ┆ tory          │
    │ datetime[ms]   ┆ str            ┆ str            ┆ ---           ┆ ---           ┆ ---           │
    │                ┆                ┆                ┆ i64           ┆ i64           ┆ str           │
    ╞════════════════╪════════════════╪════════════════╪═══════════════╪═══════════════╪═══════════════╡
    │ 2026-02-04     ┆ Cook Out Clash ┆ Bowman Gray    ┆ 11            ┆ 17            ┆ 1.752         │
    │ 18:00:00       ┆ at Bowman Gray ┆ Stadium        ┆               ┆               ┆               │
    │ 2026-02-12     ┆ America 250    ┆ Daytona        ┆ 9             ┆ 3             ┆ Under Caution │
    │ 19:00:00       ┆ Florida Duel   ┆ International  ┆               ┆               ┆               │
    │                ┆ at DA…         ┆ Speedway       ┆               ┆               ┆               │
    │ 2026-02-12     ┆ America 250    ┆ Daytona        ┆ 12            ┆ 0             ┆ .065          │
    │ 20:45:00       ┆ Florida Duel   ┆ International  ┆               ┆               ┆               │
    │                ┆ at DA…         ┆ Speedway       ┆               ┆               ┆               │
    │ 2026-02-15     ┆ DAYTONA 500    ┆ Daytona        ┆ 65            ┆ 5             ┆ 0.308         │
    │ 14:30:00       ┆                ┆ International  ┆               ┆               ┆               │
    │                ┆                ┆ Speedway       ┆               ┆               ┆               │
    │ 2026-02-22     ┆ Autotrader 400 ┆ Atlanta Motor  ┆ 57            ┆ 10            ┆ 0.164         │
    │ 15:00:00       ┆                ┆ Speedway       ┆               ┆               ┆               │
    │ 2026-03-01     ┆ DuraMAX Texas  ┆ Circuit of The ┆ 14            ┆ 3             ┆ 3.944         │
    │ 15:30:00       ┆ Grand Prix     ┆ Americas       ┆               ┆               ┆               │
    │                ┆ Power…         ┆                ┆               ┆               ┆               │
    │ 2026-03-08     ┆ Straight Talk  ┆ Phoenix        ┆ 23            ┆ 12            ┆ .399          │
    │ 15:30:00       ┆ Wireless 500   ┆ Raceway        ┆               ┆               ┆               │
    │ 2026-03-15     ┆ Pennzoil 400   ┆ Las Vegas      ┆ 21            ┆ 3             ┆ .502          │
    │ 16:00:00       ┆ presented by   ┆ Motor Speedway ┆               ┆               ┆               │
    │                ┆ Jiff…          ┆                ┆               ┆               ┆               │
    └────────────────┴────────────────┴────────────────┴───────────────┴───────────────┴───────────────┘



The list names winners by id. The points table has the names, so join them.


```python
points = racing.nascar_driver_points(season=SEASON)
wins = cup.group_by("winner_driver_id").agg(races_won=pl.len())
points.join(wins, left_on="driver_id", right_on="winner_driver_id", how="left").select(
    "position", "driver_name", "manufacturer", "points", "races_won", "top_5", "laps_led"
).head(10)
```




    shape: (10, 7)
    ┌──────────┬──────────────────┬──────────────┬────────┬───────────┬───────┬──────────┐
    │ position ┆ driver_name      ┆ manufacturer ┆ points ┆ races_won ┆ top_5 ┆ laps_led │
    │ ---      ┆ ---              ┆ ---          ┆ ---    ┆ ---       ┆ ---   ┆ ---      │
    │ i64      ┆ str              ┆ str          ┆ i64    ┆ u32       ┆ i64   ┆ i64      │
    ╞══════════╪══════════════════╪══════════════╪════════╪═══════════╪═══════╪══════════╡
    │ 1        ┆ Kyle Larson      ┆ Chevrolet    ┆ 2501   ┆ 3         ┆ 15    ┆ 1238     │
    │ 2        ┆ Christopher Bell ┆ Toyota       ┆ 2452   ┆ 1         ┆ 16    ┆ 841      │
    │ 3        ┆ Denny Hamlin     ┆ Toyota       ┆ 2445   ┆ 5         ┆ 16    ┆ 1120     │
    │ 4        ┆ Ryan Blaney      ┆ Ford         ┆ 2407   ┆ 4         ┆ 12    ┆ 1107     │
    │ 5        ┆ Tyler Reddick    ┆ Toyota       ┆ 2397   ┆ 6         ┆ 15    ┆ 595      │
    │ 6        ┆ Chase Briscoe    ┆ Toyota       ┆ 2386   ┆ 3         ┆ 13    ┆ 701      │
    │ 7        ┆ Joey Logano      ┆ Ford         ┆ 2386   ┆ 4         ┆ 7     ┆ 832      │
    │ 8        ┆ William Byron    ┆ Chevrolet    ┆ 2344   ┆ 1         ┆ 8     ┆ 578      │
    │ 9        ┆ Ty Gibbs         ┆ Toyota       ┆ 2335   ┆ 2         ┆ 13    ┆ 446      │
    │ 10       ┆ Austin Cindric   ┆ Ford         ┆ 2306   ┆ null      ┆ 4     ┆ 85       │
    └──────────┴──────────────────┴──────────────┴────────┴───────────┴───────┴──────────┘



`races_won` can be higher than the table's own `wins`: the race list also holds the Clash and the two Daytona qualifying races, which don't count as
wins.

## IndyCar

The standings split points into ovals and road courses, so you can see where each driver earned them.


```python
racing.indycar_standings(season=SEASON).select(
    "position", "driver_name", "points", "oval_points", "road_points", "wins", "poles"
).head(10)
```




    shape: (10, 7)
    ┌──────────┬─────────────────────┬────────┬─────────────┬─────────────┬──────┬───────┐
    │ position ┆ driver_name         ┆ points ┆ oval_points ┆ road_points ┆ wins ┆ poles │
    │ ---      ┆ ---                 ┆ ---    ┆ ---         ┆ ---         ┆ ---  ┆ ---   │
    │ i64      ┆ str                 ┆ i64    ┆ i64         ┆ i64         ┆ i64  ┆ i64   │
    ╞══════════╪═════════════════════╪════════╪═════════════╪═════════════╪══════╪═══════╡
    │ 1        ┆ Alex Palou          ┆ 631    ┆ 164         ┆ 467         ┆ 6    ┆ 8     │
    │ 2        ┆ Kyle Kirkwood       ┆ 545    ┆ 148         ┆ 397         ┆ 2    ┆ 1     │
    │ 3        ┆ Christian Lundgaard ┆ 535    ┆ 129         ┆ 406         ┆ 2    ┆ 1     │
    │ 4        ┆ Pato O'Ward         ┆ 522    ┆ 222         ┆ 300         ┆ 3    ┆ 0     │
    │ 5        ┆ David Malukas       ┆ 514    ┆ 225         ┆ 289         ┆ 0    ┆ 1     │
    │ 6        ┆ Scott McLaughlin    ┆ 482    ┆ 201         ┆ 281         ┆ 1    ┆ 3     │
    │ 7        ┆ Marcus Ericsson     ┆ 429    ┆ 148         ┆ 281         ┆ 1    ┆ 1     │
    │ 8        ┆ Josef Newgarden     ┆ 423    ┆ 179         ┆ 244         ┆ 2    ┆ 0     │
    │ 9        ┆ Felix Rosenqvist    ┆ 412    ┆ 149         ┆ 263         ┆ 1    ┆ 2     │
    │ 10       ┆ Rinus VeeKay        ┆ 378    ┆ 151         ┆ 227         ┆ 0    ┆ 0     │
    └──────────┴─────────────────────┴────────┴─────────────┴─────────────┴──────┴───────┘



## MotoGP

MotoGP uses long ids. Go from the season to its categories, then to the table you want.


```python
season_id = racing.motogp_seasons().filter(pl.col("season") == SEASON)["season_id"][0]
categories = racing.motogp_categories(season_id=season_id)
premier = categories.filter(pl.col("category_name").str.starts_with("MotoGP"))["category_id"][0]
racing.motogp_standings(season_id=season_id, category_id=premier).select(
    "position", "rider_name", "constructor_name", "points", "race_wins", "podiums", "sprint_wins"
).head(10)
```




    shape: (10, 7)
    ┌──────────┬───────────────────────┬──────────────────┬────────┬───────────┬─────────┬─────────────┐
    │ position ┆ rider_name            ┆ constructor_name ┆ points ┆ race_wins ┆ podiums ┆ sprint_wins │
    │ ---      ┆ ---                   ┆ ---              ┆ ---    ┆ ---       ┆ ---     ┆ ---         │
    │ i64      ┆ str                   ┆ str              ┆ i64    ┆ i64       ┆ i64     ┆ i64         │
    ╞══════════╪═══════════════════════╪══════════════════╪════════╪═══════════╪═════════╪═════════════╡
    │ 1        ┆ Marc Marquez          ┆ Ducati           ┆ 459    ┆ 7         ┆ 9       ┆ 10          │
    │ 2        ┆ Marco Bezzecchi       ┆ Aprilia          ┆ 419    ┆ 7         ┆ 13      ┆ 2           │
    │ 3        ┆ Jorge Martin          ┆ Aprilia          ┆ 416    ┆ 1         ┆ 10      ┆ 4           │
    │ 4        ┆ Pedro Acosta          ┆ KTM              ┆ 334    ┆ 1         ┆ 8       ┆ 2           │
    │ 5        ┆ Ai Ogura              ┆ Aprilia          ┆ 325    ┆ 1         ┆ 4       ┆ 0           │
    │ 6        ┆ Fabio Di Giannantonio ┆ Ducati           ┆ 310    ┆ 1         ┆ 3       ┆ 0           │
    │ 7        ┆ Raul Fernandez        ┆ Aprilia          ┆ 308    ┆ 2         ┆ 8       ┆ 2           │
    │ 8        ┆ Alex Marquez          ┆ Ducati           ┆ 208    ┆ 1         ┆ 3       ┆ 1           │
    │ 9        ┆ Francesco Bagnaia     ┆ Ducati           ┆ 173    ┆ 0         ┆ 4       ┆ 1           │
    │ 10       ┆ Enea Bastianini       ┆ KTM              ┆ 167    ┆ 0         ┆ 0       ┆ 0           │
    └──────────┴───────────────────────┴──────────────────┴────────┴───────────┴─────────┴─────────────┘



## Recipe: how much is pole worth?

**The brief:** you are picking race winners with friends. Qualifying is done. On some tracks the front row is most of the answer, on others it
is almost noise. Which are which?

### 1. The grid spot of every winner

IndyCar is the series to ask, because it races on ovals, road courses and city streets with the same cars. `indycar_race_winners` has the
winner's `start_position`: one small table a season, so ten calls. Split the seasons now: older ones to learn from, newer ones to test on.


```python
winners = pl.concat([racing.indycar_race_winners(season=year) for year in range(SEASON - 9, SEASON + 1)])
winners = winners.filter(pl.col("start_position") > 0).with_columns(year=pl.col("race_date").dt.year())
learn = winners.filter(pl.col("year") <= SEASON - 5)
test = winners.filter(pl.col("year") > SEASON - 5)
print(learn.height, "races to learn from,", test.height, "to test on")
```

    81 races to learn from, 89 to test on


### 2. Where winners start, by track type


```python
def by_track(races):
    start = pl.col("start_position")
    return (
        races.group_by("track_type")
        .agg(
            races=pl.len(),
            from_pole=(start == 1).mean().round(2),
            from_top_3=(start <= 3).mean().round(2),
            from_outside_10=(start > 10).mean().round(2),
        )
        .sort("from_top_3", descending=True)
    )


by_track(learn)
```




    shape: (3, 5)
    ┌───────────────┬───────┬───────────┬────────────┬─────────────────┐
    │ track_type    ┆ races ┆ from_pole ┆ from_top_3 ┆ from_outside_10 │
    │ ---           ┆ ---   ┆ ---       ┆ ---        ┆ ---             │
    │ str           ┆ u32   ┆ f64       ┆ f64        ┆ f64             │
    ╞═══════════════╪═══════╪═══════════╪════════════╪═════════════════╡
    │ Road Course   ┆ 33    ┆ 0.45      ┆ 0.67       ┆ 0.03            │
    │ Oval          ┆ 27    ┆ 0.07      ┆ 0.48       ┆ 0.07            │
    │ Street Course ┆ 21    ┆ 0.24      ┆ 0.48       ┆ 0.29            │
    └───────────────┴───────┴───────────┴────────────┴─────────────────┘



### 3. Does it hold in the newer seasons?


```python
by_track(test)
```




    shape: (3, 5)
    ┌───────────────┬───────┬───────────┬────────────┬─────────────────┐
    │ track_type    ┆ races ┆ from_pole ┆ from_top_3 ┆ from_outside_10 │
    │ ---           ┆ ---   ┆ ---       ┆ ---        ┆ ---             │
    │ str           ┆ u32   ┆ f64       ┆ f64        ┆ f64             │
    ╞═══════════════╪═══════╪═══════════╪════════════╪═════════════════╡
    │ Road Course   ┆ 36    ┆ 0.33      ┆ 0.69       ┆ 0.14            │
    │ Street Course ┆ 24    ┆ 0.29      ┆ 0.54       ┆ 0.08            │
    │ Oval          ┆ 29    ┆ 0.07      ┆ 0.38       ┆ 0.1             │
    └───────────────┴───────┴───────────┴────────────┴─────────────────┘



### 4. Is the gap bigger than luck?

A season has only a handful of races of each type, so check the difference between road courses and the rest. Shuffle the track labels a few
thousand times and see how often chance alone makes a gap as wide as the real one.


```python
def top_3_gap(is_road, top_3):
    return top_3.filter(is_road).mean() - top_3.filter(~is_road).mean()


top_3 = test["start_position"] <= 3
is_road = test["track_type"] == "Road Course"
real_gap = top_3_gap(is_road, top_3)
shuffled = [top_3_gap(is_road.shuffle(seed=seed), top_3) for seed in range(3000)]
chance = sum(gap >= real_gap for gap in shuffled) / len(shuffled)
print(f"Top-three winners on road courses against the rest: {real_gap * 100:+.0f} percentage points")
print(f"Shuffled labels make a gap that wide {chance:.1%} of the time")
```

    Top-three winners on road courses against the rest: +24 percentage points
    Shuffled labels make a gap that wide 2.7% of the time


### 5. The chart


```python
kinds = ["Road Course", "Street Course", "Oval"]
fig, ax = plt.subplots(figsize=(8, 4.5))
for kind, color in zip(kinds, ("#1b6ca8", "#e08e0b", "#777777")):
    spots = winners.filter(pl.col("track_type") == kind)["start_position"]
    share = [(spots <= place).mean() * 100 for place in range(1, 23)]
    ax.step(range(1, 23), share, where="post", color=color, linewidth=2, label=kind)
ax.set_xticks([1, 3, 5, 10, 15, 20])
ax.set_xlabel("Started in this place or better")
ax.set_ylabel("Share of winners (%)")
ax.set_ylim(0, 100)
ax.set_title("Road course winners come from the front of the grid", loc="left", fontweight="bold")
ax.legend(frameon=False, loc="lower right")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](34_motorsport_intro_files/34_motorsport_intro_21_0.png)



**The answer:** on a road course, pick from the front of the grid: about two winners in three started in the top three, in the older seasons
and in the newer ones. On ovals and city streets it was nearer half. Pole itself is worth most on a road course, where it won 45% of the older races and
33% of the newer ones. On city streets it won about one in four, and on ovals only 7% both times, so on an oval look beyond the pole-sitter.

Two things this can't see. The best car usually starts at the front *because* it is the best car, so this is not what moving up two places
would buy you. And one team winning everything for a season moves these numbers, whatever the track.

## Where to next

- Every function: [NASCAR](../racing/reference/nascar.md), [IndyCar](../racing/reference/indycar.md), [MotoGP](../racing/reference/motogp.md)
  and [ESPN racing](../racing/reference/site.md). NASCAR goes down to lap times, pit stops and cautions for one race.
- These functions read the series' sites while you wait. [Leagues' own feeds](../guides/families/league-feeds.md) has the terms: use them for
  your own look, not to copy a season.

---
title: Volleyball, netball and NCAA titles tutorial
description: "International volleyball from the FIVB, netball from Champion Data, and any NCAA championship bracket from NCAA.com. No key needed."
sidebar_label: Volleyball, netball and NCAA titles
sidebar_position: 39
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/39_volleyball_netball_ncaa_intro.ipynb
---

# 🏐 Volleyball, netball and NCAA titles

> This page is the executed notebook [`39_volleyball_netball_ncaa_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/39_volleyball_netball_ncaa_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/39_volleyball_netball_ncaa_intro.ipynb) to run it yourself.

International volleyball from the FIVB, netball from Champion Data, and any NCAA championship bracket from NCAA.com. No key needed.

The page ends with a [recipe](#recipe-does-momentum-win-the-fifth-set): a team comes back from two sets down to force a fifth. Are they the
favorites now?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| Volleyball tournaments and results, set by set | [`fivb_volleyball_tournaments`](../volleyball/reference/fivb.md#fivb_volleyball_tournaments), [`fivb_volleyball_matches`](../volleyball/reference/fivb.md#fivb_volleyball_matches) |
| Beach volleyball | [`fivb_beach_matches`](../volleyball/reference/fivb.md#fivb_beach_matches) |
| Netball fixtures, box scores and score flow | [`champion_data_competitions`](../champion_data/reference/champion_data.md#champion_data_competitions), [`champion_data_fixture`](../champion_data/reference/champion_data.md#champion_data_fixture) |
| An NCAA bracket, any sport and division | [`ncaa_gql_championship`](../ncaa_gql/reference/ncaa_gql.md#ncaa_gql_championship) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import volleyball
from sportsdataverse.providers import champion_data, ncaa_gql

SEASON = 2026
```

## An NCAA bracket

Any championship NCAA.com runs, by sport and division. Here is the end of the 2026 Division I women's volleyball tournament.


```python
bracket = ncaa_gql.ncaa_gql_championship("volleyball-women", 1, SEASON)
bracket.sort("date").select("date", "home_team", "home_seed", "home_score", "away_score", "away_team", "away_seed").tail(7)
```




    shape: (7, 7)
    ┌────────────┬────────────┬───────────┬────────────┬────────────┬────────────┬───────────┐
    │ date       ┆ home_team  ┆ home_seed ┆ home_score ┆ away_score ┆ away_team  ┆ away_seed │
    │ ---        ┆ ---        ┆ ---       ┆ ---        ┆ ---        ┆ ---        ┆ ---       │
    │ date       ┆ str        ┆ i64       ┆ i64        ┆ i64        ┆ str        ┆ i64       │
    ╞════════════╪════════════╪═══════════╪════════════╪════════════╪════════════╪═══════════╡
    │ 2026-12-12 ┆ Louisville ┆ 1         ┆ 3          ┆ 2          ┆ SMU        ┆ 2         │
    │ 2026-12-12 ┆ Pittsburgh ┆ 1         ┆ 3          ┆ 0          ┆ Florida    ┆ 2         │
    │ 2026-12-13 ┆ Nebraska   ┆ 1         ┆ 2          ┆ 3          ┆ Penn St.   ┆ 2         │
    │ 2026-12-13 ┆ Kentucky   ┆ 1         ┆ 1          ┆ 3          ┆ Wisconsin  ┆ 2         │
    │ 2026-12-17 ┆ Louisville ┆ 1         ┆ 3          ┆ 0          ┆ Penn St.   ┆ 2         │
    │ 2026-12-17 ┆ Pittsburgh ┆ 1         ┆ 3          ┆ 1          ┆ Wisconsin  ┆ 2         │
    │ 2026-12-20 ┆ Louisville ┆ 1         ┆ 1          ┆ 3          ┆ Pittsburgh ┆ 1         │
    └────────────┴────────────┴───────────┴────────────┴────────────┴────────────┴───────────┘



## Netball

Pick a competition from the list, then ask for its matches. These are the 2026 Super Netball finals.


```python
competitions = champion_data.champion_data_competitions().filter(pl.col("season") == SEASON)
finals = competitions.filter(pl.col("competition_name").str.contains("Super Netball Finals"))
finals.select("competition_id", "competition_name", "rounds")
```




    shape: (1, 3)
    ┌────────────────┬───────────────────────────┬────────┐
    │ competition_id ┆ competition_name          ┆ rounds │
    │ ---            ┆ ---                       ┆ ---    │
    │ i64            ┆ str                       ┆ i64    │
    ╞════════════════╪═══════════════════════════╪════════╡
    │ 12950          ┆ 2026 Super Netball Finals ┆ 3      │
    └────────────────┴───────────────────────────┴────────┘




```python
champion_data.champion_data_fixture(int(finals["competition_id"][0])).select(
    "round", "home_squad_name", "home_score", "away_score", "away_squad_name", "venue_name"
)
```




    shape: (4, 6)
    ┌───────┬──────────────────┬────────────┬────────────┬─────────────────────┬─────────────────┐
    │ round ┆ home_squad_name  ┆ home_score ┆ away_score ┆ away_squad_name     ┆ venue_name      │
    │ ---   ┆ ---              ┆ ---        ┆ ---        ┆ ---                 ┆ ---             │
    │ i64   ┆ str              ┆ i64        ┆ i64        ┆ str                 ┆ str             │
    ╞═══════╪══════════════════╪════════════╪════════════╪═════════════════════╪═════════════════╡
    │ 1     ┆ Adelaide         ┆ 58         ┆ 44         ┆ Melbourne Vixens    ┆ Adelaide 36ers  │
    │       ┆ Thunderbirds     ┆            ┆            ┆                     ┆ Arena           │
    │ 1     ┆ West Coast Fever ┆ 56         ┆ 52         ┆ Melbourne Mavericks ┆ RAC Arena       │
    │ 2     ┆ Melbourne Vixens ┆ 62         ┆ 51         ┆ West Coast Fever    ┆ John Cain Arena │
    │ 3     ┆ Adelaide         ┆ 61         ┆ 40         ┆ Melbourne Vixens    ┆ John Cain Arena │
    │       ┆ Thunderbirds     ┆            ┆            ┆                     ┆                 │
    └───────┴──────────────────┴────────────┴────────────┴─────────────────────┴─────────────────┘



## Volleyball: a season of tournaments

The list holds a few of the federation's own test events, so leave out any name with "test" in it.


```python
tournaments = volleyball.fivb_volleyball_tournaments(SEASON).filter(~pl.col("tournament_name").str.contains("(?i)test"))
tournaments.filter(pl.col("tournament_name").str.contains("EuroVolley 2026|Nations League")).select(
    "tournament_id", "tournament_name", "gender", "start_date", "end_date"
)
```




    shape: (4, 5)
    ┌───────────────┬─────────────────────────────────┬────────┬────────────┬────────────┐
    │ tournament_id ┆ tournament_name                 ┆ gender ┆ start_date ┆ end_date   │
    │ ---           ┆ ---                             ┆ ---    ┆ ---        ┆ ---        │
    │ i64           ┆ str                             ┆ str    ┆ date       ┆ date       │
    ╞═══════════════╪═════════════════════════════════╪════════╪════════════╪════════════╡
    │ 1470          ┆ CEV EuroVolley 2026 | Men       ┆ men    ┆ 2026-09-09 ┆ 2026-09-26 │
    │ 1471          ┆ CEV EuroVolley 2026 | Women     ┆ women  ┆ 2026-08-21 ┆ 2026-09-06 │
    │ 1661          ┆ Men's Volleyball Nations Leagu… ┆ men    ┆ 2026-06-10 ┆ 2026-08-02 │
    │ 1662          ┆ Women's Volleyball Nations Lea… ┆ women  ┆ 2026-06-03 ┆ 2026-07-26 │
    └───────────────┴─────────────────────────────────┴────────┴────────────┴────────────┘



## Recipe: does momentum win the fifth set?

**The brief:** your team was two sets down and has just won the fourth to force a decider. The commentator says they have all the momentum. Do
they?

### 1. Two seasons of matches

One call takes a range of dates, so this is two requests. The feed covers world and continental events and some national leagues. Learn from
one season and check on the next. The federation's test events can stay in: they add one five-setter a year.


```python
def year_of_matches(year):
    return volleyball.fivb_volleyball_matches(first_date=f"{year}-01-01", last_date=f"{year}-12-31")


learn = year_of_matches(SEASON - 1)
test = year_of_matches(SEASON)
print(f"{learn.height:,} matches to learn from, {test.height:,} to test on")
```

    4,154 matches to learn from, 4,524 to test on


### 2. Keep the five-setters and ask three questions

At the start of the fifth set, who won the fourth? Did anyone come back from two sets down to get here? And who has scored more points in
total?


```python
def five_setters(matches):
    won = [pl.col(f"team_a_set_{n}") > pl.col(f"team_b_set_{n}") for n in range(1, 6)]
    points = pl.sum_horizontal([pl.col(f"team_a_set_{n}") - pl.col(f"team_b_set_{n}") for n in range(1, 5)])
    return (
        matches.filter((pl.col("team_a_sets") + pl.col("team_b_sets")) == 5)
        .with_columns([won[n].alias(f"a_won_{n + 1}") for n in range(5)] + [points.alias("a_points_ahead")])
        .drop_nulls(["a_won_5", "a_points_ahead"])
    )


def answers(fives):
    a_wins = pl.col("a_won_5")
    came_back = fives.filter(
        (pl.col("a_won_1") == pl.col("a_won_2")) & (pl.col("a_won_3") != pl.col("a_won_1")) & (pl.col("a_won_4") != pl.col("a_won_1"))
    )
    ahead = fives.filter(pl.col("a_points_ahead") != 0)
    return pl.DataFrame(
        {
            "going into the fifth set": ["Won the fourth set", "Came back from two sets down", "Scored more points so far"],
            "matches": [fives.height, came_back.height, ahead.height],
            "won_the_fifth": [
                round(fives.select((a_wins == pl.col("a_won_4")).mean()).item(), 3),
                round(came_back.select((a_wins == pl.col("a_won_4")).mean()).item(), 3),
                round(ahead.select((a_wins == (pl.col("a_points_ahead") > 0)).mean()).item(), 3),
            ],
        }
    )


answers(five_setters(learn))
```




    shape: (3, 3)
    ┌──────────────────────────────┬─────────┬───────────────┐
    │ going into the fifth set     ┆ matches ┆ won_the_fifth │
    │ ---                          ┆ ---     ┆ ---           │
    │ str                          ┆ i64     ┆ f64           │
    ╞══════════════════════════════╪═════════╪═══════════════╡
    │ Won the fourth set           ┆ 669     ┆ 0.487         │
    │ Came back from two sets down ┆ 215     ┆ 0.502         │
    │ Scored more points so far    ┆ 616     ┆ 0.549         │
    └──────────────────────────────┴─────────┴───────────────┘



### 3. Ask again on the next season


```python
answers(five_setters(test))
```




    shape: (3, 3)
    ┌──────────────────────────────┬─────────┬───────────────┐
    │ going into the fifth set     ┆ matches ┆ won_the_fifth │
    │ ---                          ┆ ---     ┆ ---           │
    │ str                          ┆ i64     ┆ f64           │
    ╞══════════════════════════════╪═════════╪═══════════════╡
    │ Won the fourth set           ┆ 714     ┆ 0.525         │
    │ Came back from two sets down ┆ 245     ┆ 0.604         │
    │ Scored more points so far    ┆ 668     ┆ 0.575         │
    └──────────────────────────────┴─────────┴───────────────┘



### 4. How sure can we be?

With this many matches, a true coin flip still lands a few points either side of 50%. Put a 95% range on each answer, with both seasons
together.


```python
both = five_setters(pl.concat([learn, test], how="diagonal_relaxed"))
table = answers(both).with_columns(
    margin=(1.96 * (pl.col("won_the_fifth") * (1 - pl.col("won_the_fifth")) / pl.col("matches")).sqrt()).round(3)
)
table
```




    shape: (3, 4)
    ┌──────────────────────────────┬─────────┬───────────────┬────────┐
    │ going into the fifth set     ┆ matches ┆ won_the_fifth ┆ margin │
    │ ---                          ┆ ---     ┆ ---           ┆ ---    │
    │ str                          ┆ i64     ┆ f64           ┆ f64    │
    ╞══════════════════════════════╪═════════╪═══════════════╪════════╡
    │ Won the fourth set           ┆ 1383    ┆ 0.507         ┆ 0.026  │
    │ Came back from two sets down ┆ 460     ┆ 0.557         ┆ 0.045  │
    │ Scored more points so far    ┆ 1284    ┆ 0.562         ┆ 0.027  │
    └──────────────────────────────┴─────────┴───────────────┴────────┘



### 5. The chart


```python
fig, ax = plt.subplots(figsize=(8, 3.5))
ax.errorbar(
    table["won_the_fifth"] * 100, table["going into the fifth set"], xerr=table["margin"] * 100, fmt="o", color="#5e3c99", capsize=4, markersize=8
)
ax.axvline(50, color="#999999", linestyle="--", linewidth=1)
ax.set_xlim(35, 65)
ax.set_ylim(2.6, -0.6)
ax.set_xlabel("Won the fifth set (%), with a 95% range")
ax.set_title("Winning the fourth set tells you almost nothing", loc="left", fontweight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](39_volleyball_netball_ncaa_intro_files/39_volleyball_netball_ncaa_intro_19_0.png)



**The answer:** a little at most. The team that wins the fourth set wins the fifth 51% of the time, which is a coin flip. Teams that came back from two sets down
won 56%, so they may have a small edge, but all of it came in 2026 and none in 2025, and with 460 matches that isn't settled. It is no bigger than the
edge of a much duller clue: the team that has scored more points over the four sets also wins 56%, and it was ahead in both seasons.

Two things this can't see. A fifth set is played to 15, not 25, so it is short enough for luck to matter more. And the feed mixes the Nations
League with small national leagues, so a five-setter between unequal teams counts the same as a final.

## Where to next

- Every function: [FIVB](../volleyball/reference/fivb.md), [Champion Data](../champion_data/reference/champion_data.md),
  [NCAA.com](../ncaa_gql/reference/ncaa_gql.md) and [ESPN volleyball](../volleyball/reference/site.md).
- The same question in another sport: [does losing the first set end a tennis match?](33_tennis_intro.md)
- What each source asks of you: [leagues' own feeds](../guides/families/league-feeds.md).

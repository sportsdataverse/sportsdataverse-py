---
title: Lacrosse (PLL and college) tutorial
description: "The Premier Lacrosse League from its own stats site: standings, player and team seasons, and every play with a live win probability. Then ESPN for the college game and the indoor NLL. No key needed."
sidebar_label: Lacrosse (PLL and college)
sidebar_position: 24
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/24_lacrosse_intro.ipynb
---

# 🥍 Lacrosse

> This page is the executed notebook [`24_lacrosse_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/24_lacrosse_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/24_lacrosse_intro.ipynb) to run it yourself.

The Premier Lacrosse League from its own stats site: standings, player and team seasons, and every play with a live win probability. Then
ESPN for the college game and the indoor NLL. No key needed.

The page ends with a [recipe](#recipe-is-the-two-point-shot-worth-it): the PLL pays two points for a long shot. Should you take it?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| PLL standings and schedule | [`pll_standings`](../lacrosse/reference/pll/other.md#pll_standings), [`pll_schedule`](../lacrosse/reference/pll/other.md#pll_schedule) |
| PLL season totals | [`pll_player_season_stats`](../lacrosse/reference/pll/player.md#pll_player_season_stats), [`pll_team_season_stats`](../lacrosse/reference/pll/team.md#pll_team_season_stats) |
| Every play of a PLL game | [`pll_play_by_play`](../lacrosse/reference/pll/other.md#pll_play_by_play) |
| College and NLL scores and standings | [`espn_lacrosse_scoreboard`](../lacrosse/reference/site.md#espn_lacrosse_scoreboard), [`espn_lacrosse_standings`](../lacrosse/reference/site.md#espn_lacrosse_standings) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import lacrosse

SEASON = 2026
```

## PLL standings


```python
lacrosse.pll_standings(year=SEASON).sort("wins", "score_diff", descending=True).select(
    "full_name", "wins", "losses", "scores", "scores_against", "score_diff"
)
```




    shape: (8, 6)
    ┌────────────┬──────┬────────┬────────┬────────────────┬────────────┐
    │ full_name  ┆ wins ┆ losses ┆ scores ┆ scores_against ┆ score_diff │
    │ ---        ┆ ---  ┆ ---    ┆ ---    ┆ ---            ┆ ---        │
    │ str        ┆ i64  ┆ i64    ┆ i64    ┆ i64            ┆ i64        │
    ╞════════════╪══════╪════════╪════════╪════════════════╪════════════╡
    │ Waterdogs  ┆ 9    ┆ 3      ┆ 151    ┆ 137            ┆ 14         │
    │ Archers    ┆ 7    ┆ 5      ┆ 142    ┆ 113            ┆ 29         │
    │ Cannons    ┆ 7    ┆ 5      ┆ 154    ┆ 144            ┆ 10         │
    │ Redwoods   ┆ 6    ┆ 6      ┆ 150    ┆ 151            ┆ -1         │
    │ Outlaws    ┆ 6    ┆ 6      ┆ 138    ┆ 144            ┆ -6         │
    │ Whipsnakes ┆ 5    ┆ 7      ┆ 151    ┆ 135            ┆ 16         │
    │ Chaos      ┆ 5    ┆ 7      ┆ 129    ┆ 149            ┆ -20        │
    │ Atlas      ┆ 3    ┆ 9      ┆ 130    ┆ 172            ┆ -42        │
    └────────────┴──────┴────────┴────────┴────────────────┴────────────┘



The Waterdogs won the most games, but the Archers outscored teams by twice as much.

## Scoring leaders


```python
players = lacrosse.pll_player_season_stats(year=SEASON)
players.sort("points", descending=True).select(
    "first_name", "last_name", "team_name", "position", "goals", "two_point_goals", "assists", "points"
).head(8)
```




    shape: (8, 8)
    ┌────────────┬───────────┬────────────┬──────────┬───────┬─────────────────┬─────────┬────────┐
    │ first_name ┆ last_name ┆ team_name  ┆ position ┆ goals ┆ two_point_goals ┆ assists ┆ points │
    │ ---        ┆ ---       ┆ ---        ┆ ---      ┆ ---   ┆ ---             ┆ ---     ┆ ---    │
    │ str        ┆ str       ┆ str        ┆ str      ┆ i64   ┆ i64             ┆ i64     ┆ i64    │
    ╞════════════╪═══════════╪════════════╪══════════╪═══════╪═════════════════╪═════════╪════════╡
    │ Michael    ┆ Sowers    ┆ Waterdogs  ┆ A        ┆ 29    ┆ 0               ┆ 22      ┆ 51     │
    │ Marcus     ┆ Holman    ┆ Cannons    ┆ A        ┆ 28    ┆ 6               ┆ 7       ┆ 41     │
    │ CJ         ┆ Kirst     ┆ Waterdogs  ┆ A        ┆ 34    ┆ 0               ┆ 5       ┆ 39     │
    │ Coulter    ┆ Mackesy   ┆ Cannons    ┆ A        ┆ 19    ┆ 3               ┆ 15      ┆ 37     │
    │ Joey       ┆ Spallina  ┆ Whipsnakes ┆ A        ┆ 16    ┆ 2               ┆ 18      ┆ 36     │
    │ Brennan    ┆ O'Neill   ┆ Outlaws    ┆ A        ┆ 13    ┆ 3               ┆ 19      ┆ 35     │
    │ Aidan      ┆ Carroll   ┆ Whipsnakes ┆ M        ┆ 28    ┆ 0               ┆ 6       ┆ 34     │
    │ Chris      ┆ Kavanagh  ┆ Redwoods   ┆ A        ┆ 23    ┆ 1               ┆ 10      ┆ 34     │
    └────────────┴───────────┴────────────┴──────────┴───────┴─────────────────┴─────────┴────────┘



## Follow a game

The last game on the schedule is the final. Each play carries the home team's chance of winning at that moment:


```python
games = lacrosse.pll_schedule(year=SEASON).filter(pl.col("event_status") == 3).sort("start_time")
final = games.tail(1)
plays = lacrosse.pll_play_by_play(final["event_slug"].item())
print(plays.height, "plays")
plays.filter(pl.col("event_type") == "goal").tail(5).select(
    "period", "minutes", "seconds", "description", "home_score", "away_score", "home_win_probability"
)
```

    216 plays





    shape: (5, 7)
    ┌────────┬─────────┬─────────┬─────────────────────┬────────────┬────────────┬─────────────────────┐
    │ period ┆ minutes ┆ seconds ┆ description         ┆ home_score ┆ away_score ┆ home_win_probabilit │
    │ ---    ┆ ---     ┆ ---     ┆ ---                 ┆ ---        ┆ ---        ┆ y                   │
    │ i64    ┆ i64     ┆ i64     ┆ str                 ┆ i64        ┆ i64        ┆ ---                 │
    │        ┆         ┆         ┆                     ┆            ┆            ┆ f64                 │
    ╞════════╪═════════╪═════════╪═════════════════════╪════════════╪════════════╪═════════════════════╡
    │ 2      ┆ 1       ┆ 28      ┆ GOAL by B. O'Neill. ┆ 10         ┆ 4          ┆ 0.8555              │
    │ 3      ┆ 10      ┆ 26      ┆ GOAL by C. Kirst.   ┆ 11         ┆ 4          ┆ 0.909               │
    │ 4      ┆ 10      ┆ 53      ┆ GOAL by M. Sowers.  ┆ 12         ┆ 4          ┆ null                │
    │        ┆         ┆         ┆ Assist C. K…        ┆            ┆            ┆                     │
    │ 4      ┆ 4       ┆ 49      ┆ GOAL by S.          ┆ 13         ┆ 4          ┆ 0.9999              │
    │        ┆         ┆         ┆ Richmond.           ┆            ┆            ┆                     │
    │ 4      ┆ 1       ┆ 21      ┆ GOAL by M.          ┆ 14         ┆ 4          ┆ 0.9999              │
    │        ┆         ┆         ┆ Collison.           ┆            ┆            ┆                     │
    └────────┴─────────┴─────────┴─────────────────────┴────────────┴────────────┴─────────────────────┘



Draw it:


```python
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.step(plays["seconds_passed"] / 60, 100 * plays["home_win_probability"], where="post", color="#22577a", lw=2)
ax.axhline(50, color="#999999", lw=1, ls=":")
ax.set_ylim(0, 100)
ax.set_xlabel("minutes played")
ax.set_ylabel("home team's chance of winning (%)")
ax.set_title("The 2026 PLL final, play by play", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](24_lacrosse_intro_files/24_lacrosse_intro_11_0.png)



## College and the NLL

One function covers every league ESPN carries. This is the 2026 men's college championship game:


```python
lacrosse.espn_lacrosse_scoreboard(league="mens-college-lacrosse", dates=20260525).select(
    "name", "home_score", "away_score", "note"
)
```




    shape: (1, 4)
    ┌─────────────────────────────────┬────────────┬────────────┬─────────────────────────────────┐
    │ name                            ┆ home_score ┆ away_score ┆ note                            │
    │ ---                             ┆ ---        ┆ ---        ┆ ---                             │
    │ str                             ┆ str        ┆ str        ┆ str                             │
    ╞═════════════════════════════════╪════════════╪════════════╪═════════════════════════════════╡
    │ Notre Dame Fighting Irish at P… ┆ 16         ┆ 9          ┆ NCAA Men's Lacrosse Championsh… │
    └─────────────────────────────────┴────────────┴────────────┴─────────────────────────────────┘



Use `womens-college-lacrosse`, `nll` or `pll` for the others. [`espn_lacrosse_standings`](../lacrosse/reference/site.md#espn_lacrosse_standings) works the same way.

## Recipe: Is the two-point shot worth it?

**The brief:** a goal from beyond the arc counts double in the PLL. It worked for basketball, where the three-pointer took over the
sport. You coach a PLL team. Do you tell your players to back up and fire?

### 1. Count every shot

Team totals since the league began. A shot's value is the points it brings on average, misses included:


```python
teams = pl.concat(
    [lacrosse.pll_team_season_stats(year=year) for year in range(2019, SEASON + 1)], how="diagonal_relaxed"
)
league = (
    teams.group_by("season")
    .agg(pl.col("shots", "one_point_goals", "two_point_shots", "two_point_goals").sum())
    .sort("season")
    .select(
        "season",
        two_point_share=(pl.col("two_point_shots") / pl.col("shots")).round(3),
        one_point_try=(pl.col("one_point_goals") / (pl.col("shots") - pl.col("two_point_shots"))).round(3),
        two_point_try=(2 * pl.col("two_point_goals") / pl.col("two_point_shots")).round(3),
    )
)
league
```




    shape: (8, 4)
    ┌────────┬─────────────────┬───────────────┬───────────────┐
    │ season ┆ two_point_share ┆ one_point_try ┆ two_point_try │
    │ ---    ┆ ---             ┆ ---           ┆ ---           │
    │ i64    ┆ f64             ┆ f64           ┆ f64           │
    ╞════════╪═════════════════╪═══════════════╪═══════════════╡
    │ 2019   ┆ 0.124           ┆ 0.291         ┆ 0.301         │
    │ 2020   ┆ 0.155           ┆ 0.288         ┆ 0.243         │
    │ 2021   ┆ 0.12            ┆ 0.298         ┆ 0.314         │
    │ 2022   ┆ 0.1             ┆ 0.304         ┆ 0.343         │
    │ 2023   ┆ 0.132           ┆ 0.288         ┆ 0.31          │
    │ 2024   ┆ 0.14            ┆ 0.286         ┆ 0.311         │
    │ 2025   ┆ 0.136           ┆ 0.29          ┆ 0.295         │
    │ 2026   ┆ 0.131           ┆ 0.292         ┆ 0.274         │
    └────────┴─────────────────┴───────────────┴───────────────┘



Either shot is worth about 0.3 points, every single year. The long one was ahead in six seasons and behind in two, never by much
outside the short 2020 season. In basketball the gap was big and coaches chased it. Here there's nothing to chase, and the share of
long shots has barely moved in eight years.

### 2. Do teams that shoot more of them win more?

Put each team's share of long shots beside its goal difference per game:


```python
teams = teams.with_columns(
    share=pl.col("two_point_shots") / pl.col("shots"),
    margin=(pl.col("scores") - pl.col("scores_against")) / pl.col("games_played"),
)
print(teams.height, "team seasons")
teams.select(share_and_margin=pl.corr("share", "margin").round(2))
```

    61 team seasons





    shape: (1, 1)
    ┌──────────────────┐
    │ share_and_margin │
    │ ---              │
    │ f64              │
    ╞══════════════════╡
    │ -0.2             │
    └──────────────────┘



If anything it leans the other way. Teams that fall behind shoot from long range to catch up, so don't read that as proof the shot loses games.

### 3. Then find a specialist?

Maybe the average shooter shouldn't, but a great one should. If long-range skill is real, a player who hits them one year hits them the next.
Everyone with 10 or more tries in back-to-back seasons:


```python
shooters = pl.concat(
    [lacrosse.pll_player_season_stats(year=year) for year in range(2019, SEASON + 1)], how="diagonal_relaxed"
).filter(pl.col("two_point_shots") >= 10)
shooters = shooters.with_columns(made=100 * pl.col("two_point_goals") / pl.col("two_point_shots"))
one = shooters.select("player_id", "season", "last_name", "made")
two = one.select("player_id", pl.col("season") - 1, next_made="made")
pairs = one.join(two, on=["player_id", "season"])
print(pairs.height, "pairs, correlation", round(pairs.select(pl.corr("made", "next_made")).item(), 2))
shooters.filter(pl.col("season") == SEASON).sort("made", descending=True).select(
    "first_name", "last_name", "two_point_goals", "two_point_shots", pl.col("made").round(1)
).head()
```

    37 pairs, correlation 0.03





    shape: (5, 5)
    ┌────────────┬───────────┬─────────────────┬─────────────────┬──────┐
    │ first_name ┆ last_name ┆ two_point_goals ┆ two_point_shots ┆ made │
    │ ---        ┆ ---       ┆ ---             ┆ ---             ┆ ---  │
    │ str        ┆ str       ┆ i64             ┆ i64             ┆ f64  │
    ╞════════════╪═══════════╪═════════════════╪═════════════════╪══════╡
    │ Marcus     ┆ Holman    ┆ 6               ┆ 22              ┆ 27.3 │
    │ Coulter    ┆ Mackesy   ┆ 3               ┆ 12              ┆ 25.0 │
    │ Brennan    ┆ O'Neill   ┆ 3               ┆ 12              ┆ 25.0 │
    │ Mac        ┆ O'Keefe   ┆ 3               ┆ 12              ┆ 25.0 │
    │ Bryan      ┆ Costabile ┆ 7               ┆ 29              ┆ 24.1 │
    └────────────┴───────────┴─────────────────┴─────────────────┴──────┘



Nothing carries over. A season is only 10 to 30 long shots, which is too few to tell a sniper from a lucky year.

### 4. The chart


```python
fig, axes = plt.subplots(1, 2, figsize=(10, 4))
axes[0].plot(league["season"], league["one_point_try"], marker="o", color="#8d99ae", label="one-point shot")
axes[0].plot(league["season"], league["two_point_try"], marker="o", color="#c8553d", label="two-point shot")
axes[0].set_ylim(0, 0.4)
axes[0].set_ylabel("points per shot")
axes[0].set_title("Both shots are worth the same", loc="left", weight="bold")
axes[0].legend(frameon=False, loc="lower left")
axes[1].scatter(pairs["made"], pairs["next_made"], color="#c8553d", alpha=0.7)
axes[1].set_xlabel("two-pointers made this season (%)")
axes[1].set_ylabel("next season (%)")
axes[1].set_title("and nobody stays hot from deep", loc="left", weight="bold")
for ax in axes:
    ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout()
plt.show()
```



![png](24_lacrosse_intro_files/24_lacrosse_intro_25_0.png)



**The answer:** no. Take the long shot when it's open, but don't build around it. A shooter needs to make about 15% of them to match a normal
shot, and 15% is almost exactly what the league makes. Don't pay for last year's long-range numbers either.

Two things this can't see. A missed shot your own team picks up isn't wasted, and long misses may be easier or harder to get back. And
a threat from deep may pull a defender away from the goal and make everyone else's shots better. Every play has a `description` and a
`shot_type` if you want to look.

## Where to next

- [Rugby and Australian football](36_rugby_afl_intro.md): more team sports, from the leagues' own feeds.
- [Golf](23_golf_intro.md): which skills last from year to year.
- [College baseball, softball and spring football](15_other_espn_leagues_intro.md): more leagues ESPN covers.
- [Men's college basketball](06_mbb_intro.md): where the long shot did take over.

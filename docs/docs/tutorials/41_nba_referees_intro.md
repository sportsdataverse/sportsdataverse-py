---
title: NBA referees tutorial
description: "Who worked each NBA game, what each official called, and what the league said afterward about the last two minutes. Three recipes on published files. No key needed."
sidebar_label: NBA referees
sidebar_position: 41
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/41_nba_referees_intro.ipynb
---

# 🏀 NBA referees

> This page is the executed notebook [`41_nba_referees_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/41_nba_referees_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/41_nba_referees_intro.ipynb) to run it yourself.

Who worked each NBA game, what each official called, and what the league said afterward about the last two minutes. Three recipes on
published files. No key needed.

Two sources from [official.nba.com](https://official.nba.com) feed this page, both packed one file a season: the
[Last Two Minute reports](https://official.nba.com/2025-26-nba-officiating-last-two-minute-reports/), where the league grades the calls
at the end of close games, and the [daily referee assignments](https://official.nba.com/referee-assignments/). The play-by-play adds who blew each whistle.

The recipes: [what does the league say it missed?](#recipe-what-does-the-league-say-it-missed),
[does it matter who has the whistle?](#recipe-does-it-matter-who-has-the-whistle) and
[a one-page profile of an official](#recipe-a-one-page-profile-of-an-official). The ideas come from Owen Phillips' newsletter
[*The F5*](https://thef5.substack.com); each recipe links its post. The code and the text here are our own.

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| Every graded call since 2018-19 | [`load_nba_stats_l2m`](../nba/reference/loaders/stats-4.md#load_nba_stats_l2m) |
| The crew of every game | [`load_nba_stats_referee_assignments`](../nba/reference/loaders/stats-4.md#load_nba_stats_referee_assignments) |
| Every whistle, with the official's name | [`load_nba_stats_pbp`](../nba/reference/loaders/stats.md#load_nba_stats_pbp) |
| Today's crews, live | [`nba_referee_assignments`](../nba/reference/additional/analytics-7.md#nba_referee_assignments) |

These loaders take the year a season **starts**, and their `season` column holds the year it **ends**: ask for 2025 and you get 2025-26, marked 2026.


```python
import matplotlib.pyplot as plt
import numpy as np
import polars as pl
from sportsdataverse.nba import (
    load_nba_stats_l2m,
    load_nba_stats_pbp,
    load_nba_stats_player_boxscores,
    load_nba_stats_referee_assignments,
)

SEASONS = list(range(2018, 2026))  # 2018-19 to 2025-26
BLUE, INK, PALE = "#2a78d6", "#333333", "#c9ced6"
```

## Recipe: what does the league say it missed?

*Inspired by Owen Phillips, The F5: [How to do NBA Last Two Minute analysis](https://thef5.substack.com/p/how-to-nba-l2m-analysis-and-calculating).*

**The brief:** your team lost by one and the group chat says the league admitted the refs blew it. The league does publish its own grades for close
finishes. What do they say goes wrong, and does anyone get the better of it?

### 1. Get the grades

Each row is one play the league reviewed. Its grade is one of four: a correct call, an incorrect call, a correct non-call, or an incorrect
non-call. The last one is a whistle that should have come and didn't. A few hundred rows have no grade, and they are left out.


```python
graded = load_nba_stats_l2m(SEASONS).filter(pl.col("decision").is_not_null())
names = {"CC": "correct call", "IC": "incorrect call", "CNC": "correct non-call", "INC": "missed call"}
graded = graded.with_columns(grade=pl.col("decision").replace_strict(names))

print(f"{graded.height:,} graded plays in {graded['game_id'].n_unique():,} games")
graded.group_by("grade").len("plays").sort("plays", descending=True)
```

    66,039 graded plays in 3,232 games





    shape: (4, 2)
    ┌──────────────────┬───────┐
    │ grade            ┆ plays │
    │ ---              ┆ ---   │
    │ str              ┆ u32   │
    ╞══════════════════╪═══════╡
    │ correct non-call ┆ 47194 │
    │ correct call     ┆ 14785 │
    │ missed call      ┆ 3457  │
    │ incorrect call   ┆ 603   │
    └──────────────────┴───────┘



### 2. More misses than bad whistles

Seven in ten reviewed plays are correct non-calls, so the share of all plays graded correct is flattering. Ask two narrower questions: of the
whistles that came, how many were wrong? Of the whistles that should have come, how many didn't?


```python
def error_rates(table, *by):
    whistled = pl.col("decision").is_in(["CC", "IC"]).sum()
    deserved = pl.col("decision").is_in(["CC", "INC"]).sum()
    return table.group_by(*by).agg(
        games=pl.col("game_id").n_unique(),
        whistled=whistled,
        wrong_pct=100 * (pl.col("decision") == "IC").sum() / whistled,
        deserved=deserved,
        missed_pct=100 * (pl.col("decision") == "INC").sum() / deserved,
    )


error_rates(graded, "season").sort("season").with_columns(pl.col("wrong_pct", "missed_pct").round(1))
```




    shape: (8, 6)
    ┌────────┬───────┬──────────┬───────────┬──────────┬────────────┐
    │ season ┆ games ┆ whistled ┆ wrong_pct ┆ deserved ┆ missed_pct │
    │ ---    ┆ ---   ┆ ---      ┆ ---       ┆ ---      ┆ ---        │
    │ i64    ┆ u32   ┆ u32      ┆ f64       ┆ u32      ┆ f64        │
    ╞════════╪═══════╪══════════╪═══════════╪══════════╪════════════╡
    │ 2019   ┆ 261   ┆ 1115     ┆ 3.6       ┆ 1432     ┆ 24.9       │
    │ 2020   ┆ 393   ┆ 1712     ┆ 3.9       ┆ 2131     ┆ 22.8       │
    │ 2021   ┆ 405   ┆ 1769     ┆ 5.0       ┆ 2076     ┆ 19.0       │
    │ 2022   ┆ 441   ┆ 2109     ┆ 4.6       ┆ 2591     ┆ 22.3       │
    │ 2023   ┆ 474   ┆ 2438     ┆ 3.7       ┆ 2965     ┆ 20.8       │
    │ 2024   ┆ 413   ┆ 2064     ┆ 3.9       ┆ 2408     ┆ 17.6       │
    │ 2025   ┆ 430   ┆ 2142     ┆ 3.2       ┆ 2339     ┆ 11.3       │
    │ 2026   ┆ 415   ┆ 2039     ┆ 3.6       ┆ 2300     ┆ 14.6       │
    └────────┴───────┴──────────┴───────────┴──────────┴────────────┘



Between 3% and 5% of the whistles were wrong each season. Misses are the bigger number, and they have come down: a quarter of the deserved whistles in
2018-19, about one in seven in 2025-26. The league picks what to review, so part of a change can be a change in what it looks for.

### 3. The chart: which calls get missed

One square per call and season, for six common calls.


```python
CALLS = ["PERSONAL", "SHOOTING", "LOOSE BALL", "OFFENSIVE", "TRAVELING", "DEFENSE 3 SECOND"]
grid = error_rates(graded.filter(pl.col("type").is_in(CALLS)), "type", "season")
wide = grid.sort("season").pivot("season", index="type", values="missed_pct")
wide = pl.DataFrame({"type": CALLS}).join(wide, on="type", how="left")
deserved = grid.group_by("type").agg(pl.col("deserved").sum())
totals = dict(deserved.iter_rows())
labels = [f"{call.capitalize()} (n = {totals[call]:,})" for call in CALLS]
values = wide.drop("type").to_numpy()

fig, ax = plt.subplots(figsize=(8.5, 6))
ax.pcolormesh(values, cmap="Blues", vmin=0, vmax=100, edgecolor="white", linewidth=2)
for (i, j), value in np.ndenumerate(values):
    ax.text(j + 0.5, i + 0.5, f"{value:.0f}%", ha="center", va="center", color="white" if value > 55 else INK)
ax.set_xticks(np.arange(len(SEASONS)) + 0.5, [f"{s}-{s + 1 - 2000}" for s in SEASONS])
ax.set_yticks(np.arange(len(CALLS)) + 0.5, labels)
ax.tick_params(length=0)
ax.invert_yaxis()
ax.set_aspect("equal")
ax.spines[:].set_visible(False)
ax.set_title("Late in close games, most travels go uncalled", loc="left", fontweight="bold", pad=24)
subtitle = "Share of deserved whistles that never came. n = deserved whistles, all seasons"
ax.text(0, 1.02, subtitle, transform=ax.transAxes, color="#666666", fontsize=9)
fig.text(0.99, 0.01, "Data: official.nba.com Last Two Minute reports", ha="right", fontsize=8, color="#666666")
plt.tight_layout()
plt.show()
```



![png](41_nba_referees_intro_files/41_nba_referees_intro_8_0.png)



A defensive three seconds is almost never called at the end of a close game, and most travels aren't either. Personal and shooting fouls are caught
far more often. Loose ball and offensive fouls improved the most. A single square can rest on few plays: the travels are 40 to 122 a season.

### 4. Does the home team get the breaks?

An incorrect call helps the player who was *not* whistled. A missed call helps the one who got away with it. The reports name that player, and the box
score of the game says which team he played for.


```python
errors = graded.filter(pl.col("decision").is_in(["IC", "INC"]))
box = load_nba_stats_player_boxscores(SEASONS).select("game_id", "team_id", committing_player_id="person_id")
sides = errors.join(box, on=["game_id", "committing_player_id"], how="inner").with_columns(
    home_player=pl.col("team_id") == pl.col("home_team_id")
)
helped_home = (pl.col("decision") == "INC") == pl.col("home_player")
n, share = sides.height, sides.select(helped_home.mean()).item()
margin = 2 * (share * (1 - share) / n) ** 0.5
print(f"{n:,} of {errors.height:,} errors can be placed: {share:.1%} helped the home team, give or take {margin:.1%}")
```

    4,001 of 4,060 errors can be placed: 51.3% helped the home team, give or take 1.6%


An even split is inside the margin. Eight seasons of the league's own errors show no lean to the home team.

### 5. Which players?

Now count each player's side of the ledger: errors that helped him against errors that hurt him. If each one were a coin flip, a player's
balance would stay within twice the square root of his count about 95 times in 100.


```python
def side(player_id, player, helped_by):
    named = errors.filter(pl.col(player_id).is_not_null())
    return named.select(player_id=player_id, player=player, helped=pl.col("decision") == helped_by)


ledger = (
    pl.concat(
        [side("committing_player_id", "committing", "INC"), side("disadvantaged_player_id", "disadvantaged", "IC")]
    )
    .group_by("player_id")
    .agg(player=pl.col("player").last(), errors=pl.len(), helped=pl.col("helped").sum())
    .filter(pl.col("errors") >= 20)
    .with_columns(hurt=pl.col("errors") - pl.col("helped"))
    .with_columns(
        balance=pl.col("helped").cast(pl.Int64) - pl.col("hurt").cast(pl.Int64),
        luck=(2 * pl.col("errors").sqrt()).round(1),
    )
    .sort("balance", "player", descending=[True, False])
)
outside = ledger.filter(pl.col("balance").abs() > pl.col("luck")).height
print(
    f"{outside} of {ledger.height} players are outside the luck range; luck alone would put about {0.05 * ledger.height:.0f} there"
)
pl.concat([ledger.head(5), ledger.tail(5)]).select("player", "errors", "helped", "hurt", "balance", "luck")
```

    28 of 117 players are outside the luck range; luck alone would put about 6 there





    shape: (10, 6)
    ┌────────────────────┬────────┬────────┬──────┬─────────┬──────┐
    │ player             ┆ errors ┆ helped ┆ hurt ┆ balance ┆ luck │
    │ ---                ┆ ---    ┆ ---    ┆ ---  ┆ ---     ┆ ---  │
    │ str                ┆ u32    ┆ u32    ┆ u32  ┆ i64     ┆ f64  │
    ╞════════════════════╪════════╪════════╪══════╪═════════╪══════╡
    │ Draymond Green     ┆ 60     ┆ 49     ┆ 11   ┆ 38      ┆ 15.5 │
    │ Bam Adebayo        ┆ 69     ┆ 49     ┆ 20   ┆ 29      ┆ 16.6 │
    │ Karl-Anthony Towns ┆ 46     ┆ 34     ┆ 12   ┆ 22      ┆ 13.6 │
    │ Domantas Sabonis   ┆ 57     ┆ 39     ┆ 18   ┆ 21      ┆ 15.1 │
    │ Kyle Lowry         ┆ 42     ┆ 30     ┆ 12   ┆ 18      ┆ 13.0 │
    │ Jrue Holiday       ┆ 31     ┆ 11     ┆ 20   ┆ -9      ┆ 11.1 │
    │ Anthony Davis      ┆ 50     ┆ 20     ┆ 30   ┆ -10     ┆ 14.1 │
    │ Collin Sexton      ┆ 26     ┆ 8      ┆ 18   ┆ -10     ┆ 10.2 │
    │ Tyrese Maxey       ┆ 40     ┆ 13     ┆ 27   ┆ -14     ┆ 12.6 │
    │ Damian Lillard     ┆ 33     ┆ 8      ┆ 25   ┆ -17     ┆ 11.5 │
    └────────────────────┴────────┴────────┴──────┴─────────┴──────┘



That is more than luck. It doesn't say why. Most errors are missed calls, and a missed call helps whoever committed the foul or the violation, so a player
who is in a lot of contact, or stands in the paint, has more chances to land on the helped side. Look at what the leader's were:


```python
top = ledger.row(0, named=True)
got_away = errors.filter((pl.col("committing_player_id") == top["player_id"]) & (pl.col("decision") == "INC"))
print(f"{top['player']}: {got_away.height} missed calls went his way")
got_away.group_by("type").len("missed").sort("missed", "type", descending=[True, False]).head(4)
```

    Draymond Green: 46 missed calls went his way





    shape: (4, 2)
    ┌──────────────────┬────────┐
    │ type             ┆ missed │
    │ ---              ┆ ---    │
    │ str              ┆ u32    │
    ╞══════════════════╪════════╡
    │ DEFENSE 3 SECOND ┆ 14     │
    │ OFFENSIVE        ┆ 10     │
    │ PERSONAL         ┆ 6      │
    │ SHOOTING         ┆ 6      │
    └──────────────────┴────────┘



**The answer:** by the league's own grades, the whistles that come are nearly always right, and one deserved whistle in seven still doesn't come. Travels and defensive
three seconds are missed most often. The home team gains nothing from it. Some players come out ahead by more than luck, and the reports don't
say why.

Three limits. The reports cover only the last two minutes of close games. They are the league grading itself. And they don't say which official made or missed a
call, so nothing here grades a referee.

## Recipe: does it matter who has the whistle?

*Inspired by Owen Phillips, The F5: [How to Ref Ball](https://thef5.substack.com/p/how-to-ref-ball-2021).*

**The brief:** a friend checks the crew before betting on the total: "these three call everything." Do officials really differ in how much they call, and does knowing
the crew tell you how many whistles you'll get?

### 1. Get the whistles

The play-by-play names the official on every foul and violation, as `Z.Zarba`. Those short names aren't unique (there is a J.Goble named John and one named Jacyn), so match them
inside each game, where the crew list has the full name. Regular-season games have ids that start with `002`. The whistles that don't match mostly carry
no name at all, such as a delay of game. A few belong to a late replacement who isn't on the crew list.


```python
KINDS = {
    "Shooting": "shooting",
    "Personal": "personal",
    "Loose Ball": "loose ball",
    "Offensive": "offensive",
    "Offensive Charge": "offensive",
    "Technical": "technical",
    "Double Technical": "technical",
}
TYPES = ["shooting", "personal", "loose ball", "offensive", "technical"]


def whistles(season):
    calls = load_nba_stats_pbp([season]).filter(
        pl.col("action_type").is_in(["Foul", "Violation"]) & pl.col("game_id").str.starts_with("002")
    )
    kind = pl.col("sub_type").replace_strict(KINDS, default="other")
    return calls.select("game_id", short="official_name", kind=kind)


calls = pl.concat([whistles(season) for season in [2024, 2025]])
crews = (
    load_nba_stats_referee_assignments([2024, 2025])
    .filter((pl.col("season_type_id") == "2") & (pl.col("crew_position") <= 3))  # 4 is the alternate
    .with_columns(short=pl.col("official_name").str.replace(r"^(\w).*? ", "${1}."))
    .select("season", "game_id", "official_id", "official_name", "short")
)
named = calls.join(crews, on=["game_id", "short"], how="inner")
print(f"{named.height:,} of {calls.height:,} whistles matched to an official, in {crews['game_id'].n_unique():,} games")
```

    99,789 of 101,205 whistles matched to an official, in 2,460 games


### 2. Calls a game

Start from the crews, not from the calls, so a game in which an official called no technical counts as a zero.


```python
counts = (
    named.group_by("game_id", "official_id", "kind").len().pivot("kind", index=["game_id", "official_id"], values="len")
)
nights = crews.join(counts, on=["game_id", "official_id"], how="left").with_columns(
    pl.col(*TYPES, "other").fill_null(0).cast(pl.Int64)
)
nights = nights.with_columns(calls=pl.sum_horizontal(*TYPES, "other"))

rates = (
    nights.group_by("season", "official_id")
    .agg(
        pl.col("official_name").last(),
        games=pl.len(),
        **{kind: pl.col(kind).mean() for kind in [*TYPES, "calls"]},
        **{f"{kind}_se": pl.col(kind).std() / pl.len().sqrt() for kind in [*TYPES, "calls"]},
    )
    .filter(pl.col("games") >= 30)
)
latest = rates.filter(pl.col("season") == 2026).sort("calls")
print(f"{latest.height} officials with 30 games in 2025-26, {latest['calls'].mean():.1f} calls a game each")
latest.select(pl.col("calls").quantile(q).round(1).alias(f"{q:.0%}") for q in [0.1, 0.25, 0.5, 0.75, 0.9])
```

    68 officials with 30 games in 2025-26, 13.8 calls a game each





    shape: (1, 5)
    ┌──────┬──────┬──────┬──────┬──────┐
    │ 10%  ┆ 25%  ┆ 50%  ┆ 75%  ┆ 90%  │
    │ ---  ┆ ---  ┆ ---  ┆ ---  ┆ ---  │
    │ f64  ┆ f64  ┆ f64  ┆ f64  ┆ f64  │
    ╞══════╪══════╪══════╪══════╪══════╡
    │ 12.2 ┆ 12.9 ┆ 13.9 ┆ 14.8 ┆ 15.2 │
    └──────┴──────┴──────┴──────┴──────┘



### 3. Is it more than luck?

Two checks. First, how wide would the spread be if every official were the same and only the games differed? Second, does an official who
called more one year call more the next?


```python
def compare(kind):
    both = rates.filter(pl.col("season") == 2025).join(
        rates.filter(pl.col("season") == 2026), on="official_id", suffix="_next"
    )
    return {
        "call": kind,
        "average": round(latest[kind].mean(), 2),
        "spread": round(latest[kind].std(), 2),
        "spread_if_luck": round((latest[f"{kind}_se"] ** 2).mean() ** 0.5, 2),
        "officials_both_years": both.height,
        "year_to_year": round(both.select(pl.corr(kind, f"{kind}_next")).item(), 2),
    }


pl.DataFrame([compare(kind) for kind in ["calls", *TYPES]])
```




    shape: (6, 6)
    ┌────────────┬─────────┬────────┬────────────────┬──────────────────────┬──────────────┐
    │ call       ┆ average ┆ spread ┆ spread_if_luck ┆ officials_both_years ┆ year_to_year │
    │ ---        ┆ ---     ┆ ---    ┆ ---            ┆ ---                  ┆ ---          │
    │ str        ┆ f64     ┆ f64    ┆ f64            ┆ i64                  ┆ f64          │
    ╞════════════╪═════════╪════════╪════════════════╪══════════════════════╪══════════════╡
    │ calls      ┆ 13.81   ┆ 1.29   ┆ 0.52           ┆ 60                   ┆ 0.68         │
    │ shooting   ┆ 6.88    ┆ 0.62   ┆ 0.36           ┆ 60                   ┆ 0.6          │
    │ personal   ┆ 3.98    ┆ 0.6    ┆ 0.29           ┆ 60                   ┆ 0.63         │
    │ loose ball ┆ 0.93    ┆ 0.26   ┆ 0.14           ┆ 60                   ┆ 0.66         │
    │ offensive  ┆ 0.96    ┆ 0.21   ┆ 0.14           ┆ 60                   ┆ 0.49         │
    │ technical  ┆ 0.21    ┆ 0.12   ┆ 0.07           ┆ 60                   ┆ 0.58         │
    └────────────┴─────────┴────────┴────────────────┴──────────────────────┴──────────────┘



The officials do differ, by more than luck, and it lasts: a correlation near 0.7 from one season to the next for all calls.

### 4. The chart: the twelve busiest

Each panel is one official's 2025-26 regular season against the average of all of them. The twelve are the ones who worked the most games. The lines are two standard errors, and a
line that crosses zero means the official can't be told apart from the average. With 60 dots, luck alone would turn about three of them blue.


```python
busiest = latest.sort("games", "official_name", descending=[True, False]).head(12)
fig, axes = plt.subplots(3, 4, figsize=(11, 8), sharex=True, sharey=True)
for ax, row in zip(axes.flat, busiest.iter_rows(named=True)):
    for y, kind in enumerate(TYPES):
        gap, give = row[kind] - latest[kind].mean(), 2 * row[f"{kind}_se"]
        clear = abs(gap) > give
        ax.plot([gap - give, gap + give], [y, y], color=BLUE if clear else PALE, lw=2)
        ax.scatter(gap, y, s=42, color=BLUE if clear else "#8a929e", zorder=3)
    ax.axvline(0, color="#999999", lw=0.8)
    ax.set_title(f"{row['official_name']}, {row['games']} games", loc="left", fontsize=10)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(axis="y", length=0)
axes[0, 0].set_yticks(range(len(TYPES)), TYPES)
axes[0, 0].invert_yaxis()
fig.suptitle("Most officials are close to average on most calls", x=0.01, ha="left", fontweight="bold")
fig.supxlabel(
    "Calls a game, more (+) or fewer (-) than the average official. Blue: more than two standard errors away",
    fontsize=9,
)
plt.tight_layout()
plt.show()
```



![png](41_nba_referees_intro_files/41_nba_referees_intro_23_0.png)



### 5. So does the crew tell you the total?

Use only last season. Add up the three officials' 2024-25 rates, then see how many whistles their 2025-26 games had. `give_or_take` is two standard errors.


```python
last_year = rates.filter(pl.col("season") == 2025).select("official_id", expected="calls")
games = (
    nights.filter(pl.col("season") == 2026)
    .join(last_year, on="official_id", how="inner")
    .group_by("game_id")
    .agg(known=pl.len(), expected=pl.col("expected").sum(), whistles=pl.col("calls").sum())
    .filter(pl.col("known") == 3)
)
link = games.select(pl.corr("expected", "whistles")).item()
print(f"{games.height} games, correlation {link:.2f} (give or take {2 / games.height**0.5:.2f})")
thirds = {0: "1 quietest third", 1: "2 middle third", 2: "3 busiest third"}
ranked = games.sort("expected", "game_id").with_row_index("rank")
ranked.group_by(crew=(3 * pl.col("rank") // games.height).replace_strict(thirds)).agg(
    games=pl.len(),
    whistles=pl.col("whistles").mean().round(1),
    give_or_take=(2 * pl.col("whistles").std() / pl.len().sqrt()).round(1),
    game_to_game=pl.col("whistles").std().round(1),
).sort("crew")
```

    857 games, correlation 0.07 (give or take 0.07)





    shape: (3, 5)
    ┌──────────────────┬───────┬──────────┬──────────────┬──────────────┐
    │ crew             ┆ games ┆ whistles ┆ give_or_take ┆ game_to_game │
    │ ---              ┆ ---   ┆ ---      ┆ ---          ┆ ---          │
    │ str              ┆ u32   ┆ f64      ┆ f64          ┆ f64          │
    ╞══════════════════╪═══════╪══════════╪══════════════╪══════════════╡
    │ 1 quietest third ┆ 286   ┆ 41.3     ┆ 0.9          ┆ 8.0          │
    │ 2 middle third   ┆ 286   ┆ 41.8     ┆ 0.9          ┆ 7.4          │
    │ 3 busiest third  ┆ 285   ┆ 42.4     ┆ 0.8          ┆ 7.0          │
    └──────────────────┴───────┴──────────┴──────────────┴──────────────┘



**The answer:** officials differ by more than luck, and the difference lasts from year to year. But the crew hardly tells you the total. The busiest third of crews had about
one whistle a game more than the quietest third, which is inside the margin, while the count moves by seven or eight from one game to the next anyway.

Calling more is not calling better or worse. Officials don't get the same games, and this doesn't adjust for the teams they drew. And the three of a crew
share a court, so one official's count can depend on where the other two stand.

## Recipe: a one-page profile of an official

*Inspired by Owen Phillips, The F5: [How to make a Baseball Savant-style chart](https://thef5.substack.com/p/how-to-make-a-baseball-savant-style).*

**The brief:** you are writing the pregame notes and want a small card on one of tonight's officials: what does this official call a lot, and what rarely? Percentile bars are easy to
read. They also hide how small the gaps are, so this one shows that too.

### 1. Rank everyone

Take the official with the most games in 2025-26, so nobody is picked for the result. The percentile is the share of the other officials who called fewer a game. Then rank the low and
high end of the margin the same way.


```python
who = busiest.row(0, named=True)
others = latest.filter(pl.col("official_id") != who["official_id"])


def percentile(kind, value):
    return round(100 * (others[kind] < value).mean())


card = pl.DataFrame(
    [
        {
            "call": "all calls" if kind == "calls" else kind,
            "a_game": round(who[kind], 2),
            "average": round(others[kind].mean(), 2),
            "low": percentile(kind, who[kind] - 2 * who[f"{kind}_se"]),
            "percentile": percentile(kind, who[kind]),
            "high": percentile(kind, who[kind] + 2 * who[f"{kind}_se"]),
        }
        for kind in ["calls", *TYPES]
    ]
)
print(f"{who['official_name']}, {who['games']} games, against {others.height} officials")
card
```

    Ray Acosta, 67 games, against 67 officials





    shape: (6, 6)
    ┌────────────┬────────┬─────────┬─────┬────────────┬──────┐
    │ call       ┆ a_game ┆ average ┆ low ┆ percentile ┆ high │
    │ ---        ┆ ---    ┆ ---     ┆ --- ┆ ---        ┆ ---  │
    │ str        ┆ f64    ┆ f64     ┆ i64 ┆ i64        ┆ i64  │
    ╞════════════╪════════╪═════════╪═════╪════════════╪══════╡
    │ all calls  ┆ 13.46  ┆ 13.81   ┆ 12  ┆ 45         ┆ 69   │
    │ shooting   ┆ 6.52   ┆ 6.89    ┆ 4   ┆ 27         ┆ 72   │
    │ personal   ┆ 3.9    ┆ 3.99    ┆ 10  ┆ 49         ┆ 82   │
    │ loose ball ┆ 0.76   ┆ 0.94    ┆ 6   ┆ 25         ┆ 57   │
    │ offensive  ┆ 1.0    ┆ 0.96    ┆ 10  ┆ 61         ┆ 94   │
    │ technical  ┆ 0.34   ┆ 0.21    ┆ 51  ┆ 82         ┆ 100  │
    └────────────┴────────┴─────────┴─────┴────────────┴──────┘



### 2. The card


```python
fig, ax = plt.subplots(figsize=(8, 4.4))
for y, row in enumerate(card.iter_rows(named=True)):
    ax.barh(y, 100, height=0.34, color="#eef0f3")
    ax.barh(y, row["percentile"], height=0.34, color=BLUE)
    ax.plot([row["low"], row["high"]], [y + 0.3, y + 0.3], color="#8a929e", lw=2)
    ax.text(103, y, f"{row['a_game']:.2f} a game (average {row['average']:.2f})", va="center", fontsize=9, color=INK)
    ax.text(-2, y, row["call"], ha="right", va="center", color=INK)
    ax.text(max(row["percentile"], 4), y - 0.32, f"{row['percentile']}", ha="center", fontsize=9, color=INK)
ax.axvline(50, color="#999999", lw=0.8, ls=":")
ax.set_xlim(0, 100)
ax.set_xticks([0, 50, 100], ["calls fewest", "middle", "calls most"])
ax.set_yticks([])
ax.invert_yaxis()
ax.spines[:].set_visible(False)
ax.tick_params(length=0)
ax.set_title(f"{who['official_name']}, 2025-26: calls made, not calls right", loc="left", fontweight="bold", pad=18)
note = "Percentile among officials with 30 games. Gray line: where two standard errors either way would rank."
fig.text(0.01, 0.01, f"{note} n = {who['games']} games", fontsize=8, color="#666666")
plt.tight_layout(rect=(0, 0.04, 1, 1))
plt.show()
```



![png](41_nba_referees_intro_files/41_nba_referees_intro_30_0.png)



**The answer:** with 67 games, this official looks ordinary. Every gray line is wide, and all but one cross the middle. The exception is technical fouls, and only just: 0.34 a game
against an average of 0.21, or one more every eight games. The card counts calls made. It says nothing about whether they were right.

## Where to next

- The [NBA tour](04_nba_intro.md) has the live version: tonight's crews and one game's report.
- Change `SEASONS` to look at fewer seasons, or at a newer one.
- Every NBA release file: [loaders](../nba/reference/loaders.md).
- In R, use [hoopR](https://hoopR.sportsdataverse.org), which has the same reports in `nba_l2m()` and the crews in `nba_referee_assignments()`.

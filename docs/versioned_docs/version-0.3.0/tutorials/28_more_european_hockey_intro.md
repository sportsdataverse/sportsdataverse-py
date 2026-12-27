---
title: More European hockey tutorial
description: "Sweden, Finland, Germany and college hockey have a page already. Here are more of Europe's leagues, each from its own site: tables, results, and in some countries every shot. No key needed."
sidebar_label: More European hockey
sidebar_position: 28
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/28_more_european_hockey_intro.ipynb
---

# 🏔️ Swiss, Czech, French, Austrian and British hockey

> This page is the executed notebook [`28_more_european_hockey_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/28_more_european_hockey_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/28_more_european_hockey_intro.ipynb) to run it yourself.

[Sweden, Finland, Germany and college hockey](17_european_college_hockey_intro.md) have a page already. Here are more of Europe's
leagues, each from its own site: tables, results, and in some countries every shot. No key needed.

The page ends with a [recipe](#recipe-tied-late-do-you-play-for-overtime) for the last two minutes of a tied game.

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| League | Module | Start with |
|---|---|---|
| Switzerland, National League | `nl` | [`nl_standings`](../nl/reference/nationalleague/other.md#nl_standings), [`nl_schedule`](../nl/reference/nationalleague/other.md#nl_schedule), [`nl_shots`](../nl/reference/nationalleague/other.md#nl_shots) |
| Czechia, Extraliga | `elh` | [`elh_scoreboard`](../elh/reference/elh.md#elh_scoreboard), [`elh_shots`](../elh/reference/elh.md#elh_shots) |
| France, Ligue Magnus | `magnus` | [`magnus_schedule`](../magnus/reference/magnus.md#magnus_schedule) |
| Austria and neighbors, ICEHL | `icehl` | [`icehl_schedule`](../icehl/reference/icehl_esports/other.md#icehl_schedule) |
| Britain, EIHL | `eihl` | [`eihl_schedule`](../eihl/reference/eihl_esports.md#eihl_schedule) |
| Denmark, Metal Ligaen | `metal` | [`metal_schedule`](../metal/reference/metal_esports.md#metal_schedule) |
| Sweden's second league, HockeyAllsvenskan | `ha` | [`ha_goalie_stats`](../ha/reference/ha.md#ha_goalie_stats), [`ha_games`](../ha/reference/ha.md#ha_games) |

A season is the year it ends, so 2025-26 is `2026`. Requests to one site are spaced a second apart.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse.hockey import eihl, elh, ha, icehl, khl, liiga, magnus, nl

SEASON = 2026
```

## Switzerland

The final regular season table:


```python
nl.nl_standings(season=SEASON).select("rank", "name", games="gp", points="po", goals="g", against="ga").head(8)
```




    shape: (8, 6)
    ┌──────┬────────────────────┬───────┬────────┬───────┬─────────┐
    │ rank ┆ name               ┆ games ┆ points ┆ goals ┆ against │
    │ ---  ┆ ---                ┆ ---   ┆ ---    ┆ ---   ┆ ---     │
    │ i64  ┆ str                ┆ i64   ┆ i64    ┆ i64   ┆ i64     │
    ╞══════╪════════════════════╪═══════╪════════╪═══════╪═════════╡
    │ 1    ┆ HC Davos           ┆ 52    ┆ 117    ┆ 191   ┆ 120     │
    │ 2    ┆ Fribourg-Gottéron  ┆ 52    ┆ 100    ┆ 172   ┆ 126     │
    │ 3    ┆ Genève-Servette HC ┆ 52    ┆ 91     ┆ 162   ┆ 147     │
    │ 4    ┆ ZSC Lions          ┆ 52    ┆ 91     ┆ 147   ┆ 115     │
    │ 5    ┆ HC Lugano          ┆ 52    ┆ 89     ┆ 150   ┆ 120     │
    │ 6    ┆ Lausanne HC        ┆ 52    ┆ 85     ┆ 155   ┆ 137     │
    │ 7    ┆ SCRJ Lakers        ┆ 52    ┆ 81     ┆ 150   ┆ 154     │
    │ 8    ┆ EV Zug             ┆ 52    ┆ 75     ┆ 126   ┆ 145     │
    └──────┴────────────────────┴───────┴────────┴───────┴─────────┘



Davos ran away with it. The schedule holds preseason games too, marked `is_exhibition`. Without them, the last game listed decided the title:


```python
swiss = nl.nl_schedule(season=SEASON).filter((pl.col("status") == "finished") & (pl.col("is_exhibition") == False))
last = swiss.sort("date").tail(1)
last.select("date", "home_team_name", "home_team_result", "away_team_result", "away_team_name", "is_overtime")
```




    shape: (1, 6)
    ┌────────────────┬────────────────┬────────────────┬────────────────┬────────────────┬─────────────┐
    │ date           ┆ home_team_name ┆ home_team_resu ┆ away_team_resu ┆ away_team_name ┆ is_overtime │
    │ ---            ┆ ---            ┆ lt             ┆ lt             ┆ ---            ┆ ---         │
    │ str            ┆ str            ┆ ---            ┆ ---            ┆ str            ┆ bool        │
    │                ┆                ┆ i64            ┆ i64            ┆                ┆             │
    ╞════════════════╪════════════════╪════════════════╪════════════════╪════════════════╪═════════════╡
    │ 2026-04-30T18: ┆ HC Davos       ┆ 2              ┆ 3              ┆ Fribourg-Gotté ┆ true        │
    │ 00:00+00:00    ┆                ┆                ┆                ┆ ron            ┆             │
    └────────────────┴────────────────┴────────────────┴────────────────┴────────────────┴─────────────┘



Every shot of that game, with who took it and how it ended:


```python
shots = nl.nl_shots(game_id=int(last["game_id"].item()))
print(shots.height, "shots")
shots.group_by("player_first_name", "player_last_name", "team_side").agg(shots=pl.len()).sort(
    "shots", descending=True
).head(6)
```

    128 shots





    shape: (6, 4)
    ┌───────────────────┬──────────────────┬───────────┬───────┐
    │ player_first_name ┆ player_last_name ┆ team_side ┆ shots │
    │ ---               ┆ ---              ┆ ---       ┆ ---   │
    │ str               ┆ str              ┆ str       ┆ u32   │
    ╞═══════════════════╪══════════════════╪═══════════╪═══════╡
    │ Rasmus            ┆ Asplund          ┆ home      ┆ 10    │
    │ Michael           ┆ Kapla            ┆ away      ┆ 9     │
    │ Calle             ┆ Andersson        ┆ home      ┆ 8     │
    │ Filip             ┆ Zadina           ┆ home      ┆ 8     │
    │ Tino              ┆ Kessler          ┆ home      ┆ 7     │
    │ Klas              ┆ Dahlbeck         ┆ home      ┆ 6     │
    └───────────────────┴──────────────────┴───────────┴───────┘



## Czechia

The Extraliga scoreboard goes day by day. Each game has the id that opens its shots:


```python
day = elh.elh_scoreboard(date="2026-12-20")
day.select("home_team_name", "home_score", "away_score", "away_team_name").head(8)
```




    shape: (7, 4)
    ┌─────────────────────┬────────────┬────────────┬──────────────────────────────┐
    │ home_team_name      ┆ home_score ┆ away_score ┆ away_team_name               │
    │ ---                 ┆ ---        ┆ ---        ┆ ---                          │
    │ str                 ┆ i64        ┆ i64        ┆ str                          │
    ╞═════════════════════╪════════════╪════════════╪══════════════════════════════╡
    │ HC Litvínov         ┆ 4          ┆ 3          ┆ HC DYNAMO PARDUBICE          │
    │ HC Oceláři Třinec   ┆ 5          ┆ 2          ┆ HC KOMETA BRNO               │
    │ BK Mladá Boleslav   ┆ 1          ┆ 4          ┆ BYD Energie Karlovy Vary     │
    │ HC Sparta Praha     ┆ 4          ┆ 3          ┆ Rytíři Kladno                │
    │ Bílí Tygři Liberec  ┆ 4          ┆ 1          ┆ HC VÍTKOVICE RIDERA          │
    │ Mountfield HK, a.s. ┆ 3          ┆ 4          ┆ BANES Motor České Budějovice │
    │ HC Olomouc          ┆ 3          ┆ 2          ┆ HC ŠKODA PLZEŇ               │
    └─────────────────────┴────────────┴────────────┴──────────────────────────────┘



## France

`decision` says how a game was settled: in regulation, in overtime or by a shootout. The last games of the 2026 final:


```python
magnus.magnus_schedule(season=SEASON).filter(pl.col("status") == "final").tail(3).select(
    "phase", "home_team", "home_score", "away_score", "away_team", "decision"
)
```




    shape: (3, 6)
    ┌───────────────────┬───────────────────┬────────────┬────────────┬───────────────────┬────────────┐
    │ phase             ┆ home_team         ┆ home_score ┆ away_score ┆ away_team         ┆ decision   │
    │ ---               ┆ ---               ┆ ---        ┆ ---        ┆ ---               ┆ ---        │
    │ str               ┆ str               ┆ i64        ┆ i64        ┆ str               ┆ str        │
    ╞═══════════════════╪═══════════════════╪════════════╪════════════╪═══════════════════╪════════════╡
    │ Série finale pour ┆ Boxers de         ┆ 4          ┆ 3          ┆ Brûleurs de Loups ┆ regulation │
    │ le titre          ┆ Bordeaux          ┆            ┆            ┆ de Grenoble       ┆            │
    │ Série finale pour ┆ Boxers de         ┆ 5          ┆ 1          ┆ Brûleurs de Loups ┆ regulation │
    │ le titre          ┆ Bordeaux          ┆            ┆            ┆ de Grenoble       ┆            │
    │ Série finale pour ┆ Brûleurs de Loups ┆ 2          ┆ 5          ┆ Boxers de         ┆ regulation │
    │ le titre          ┆ de Grenoble       ┆            ┆            ┆ Bordeaux          ┆            │
    └───────────────────┴───────────────────┴────────────┴────────────┴───────────────────┴────────────┘



## Sweden's second league

The leading goalies of HockeyAllsvenskan, by save percentage:


```python
ha.ha_goalie_stats(season=SEASON).filter(pl.col("gp") >= 20).sort("svs_perc", descending=True).select(
    "player_name", "gp", "svs_perc", "gaa"
).head()
```




    shape: (5, 4)
    ┌──────────────────┬─────┬──────────┬──────┐
    │ player_name      ┆ gp  ┆ svs_perc ┆ gaa  │
    │ ---              ┆ --- ┆ ---      ┆ ---  │
    │ str              ┆ i64 ┆ f64      ┆ f64  │
    ╞══════════════════╪═════╪══════════╪══════╡
    │ Frans Tuohimaa   ┆ 47  ┆ 92.61    ┆ 1.84 │
    │ Jacob Crespin    ┆ 51  ┆ 92.14    ┆ 1.97 │
    │ Olle Eriksson Ek ┆ 52  ┆ 92.08    ┆ 1.62 │
    │ Love Härenstam   ┆ 42  ┆ 91.97    ┆ 1.81 │
    │ Lars Volden      ┆ 34  ┆ 91.61    ┆ 1.95 │
    └──────────────────┴─────┴──────────┴──────┘



## Recipe: Tied late, do you play for overtime?

**The brief:** two minutes left, tied. Reach overtime and you're sure of a point. Push for a winner and you might get three, or
nothing. Which should you do?

It depends on whether overtime helps you. People call it a coin flip. If that's true, the better team should hate it.

### 1. Get five seasons from six leagues

Each league marks overtime and shootouts its own way. Turn them all into the same three words:


```python
SEASONS = range(SEASON - 4, SEASON + 1)
KEEP = ["league", "season", "home", "away", "home_goals", "away_goals", "how"]


def ended(shootout, overtime):
    return pl.when(shootout).then(pl.lit("shootout")).when(overtime).then(pl.lit("overtime")).otherwise(pl.lit("regulation"))


def collect(league, get, done, home, away, home_goals, away_goals, how):
    return pl.concat(
        get(season=year).filter(done).select(
            league=pl.lit(league),
            season=pl.lit(year),
            home=pl.col(home).cast(pl.String),
            away=pl.col(away).cast(pl.String),
            home_goals=pl.col(home_goals).cast(pl.Int64),
            away_goals=pl.col(away_goals).cast(pl.Int64),
            how=how,
        )
        for year in SEASONS
    )


esports = ["home_id", "guest_id", "final_score_home", "final_score_guest"]
esports_how = ended(pl.col("shooting") == True, pl.col("extra_time") == True)
played = pl.col("status") == "AFTER_MATCH"
all_games = [
    collect("Austria", icehl.icehl_schedule, played, *esports, esports_how),
    collect("Britain", eihl.eihl_schedule, played, *esports, esports_how),
    collect(
        "Switzerland",
        nl.nl_schedule,
        (pl.col("status") == "finished") & (pl.col("is_exhibition") == False),
        "home_team_id",
        "away_team_id",
        "home_team_result",
        "away_team_result",
        ended(pl.col("is_shootout") == True, pl.col("is_overtime") == True),
    ),
    collect(
        "France",
        magnus.magnus_schedule,
        pl.col("status") == "final",
        "home_team_id",
        "away_team_id",
        "home_score",
        "away_score",
        pl.col("decision"),
    ),
]
```


```python
all_games += [
    collect(
        "Finland",
        liiga.liiga_schedule,
        pl.col("ended") == True,
        "home_team_id",
        "away_team_id",
        "home_team_goals",
        "away_team_goals",
        ended(pl.col("finished_type").str.contains("WINNING_SHOT"), pl.col("finished_type").str.contains("EXTENDED")),
    ),
    collect(
        "KHL",
        khl.khl_schedule,
        pl.col("home_score").is_not_null(),
        "home_club_id",
        "away_club_id",
        "home_score",
        "away_score",
        ended(pl.col("decision").fill_null("") == "SO", pl.col("decision").fill_null("") == "OT"),
    ),
]
games = pl.concat(all_games).filter(pl.col("home_goals") != pl.col("away_goals")).with_row_index("game")
games.group_by("how").len().sort("len", descending=True)
```




    shape: (3, 2)
    ┌────────────┬──────┐
    │ how        ┆ len  │
    │ ---        ┆ ---  │
    │ str        ┆ u32  │
    ╞════════════╪══════╡
    │ regulation ┆ 9953 │
    │ overtime   ┆ 1632 │
    │ shootout   ┆ 1082 │
    └────────────┴──────┘



### 2. Decide who the better team was

Use each team's goal difference in regulation games that season, leaving out the game in question so it can't vote for itself:


```python
margin = pl.col("home_goals") - pl.col("away_goals")
games = games.with_columns(won_by=margin, counted=pl.when(pl.col("how") == "regulation").then(margin).otherwise(0))
key = ["league", "season", "team"]
sides = pl.concat(
    [
        games.select("game", "league", "season", team="home", goals="counted"),
        games.select("game", "league", "season", team="away", goals=-pl.col("counted")),
    ]
).with_columns(strength=(pl.col("goals").sum() - pl.col("goals")).over(key) / (pl.len().over(key) - 1))
strength = sides.select("game", "team", "strength")
games = games.join(strength.rename({"team": "home", "strength": "home_strength"}), on=["game", "home"]).join(
    strength.rename({"team": "away", "strength": "away_strength"}), on=["game", "away"]
)
games = games.with_columns(better_won=(pl.col("home_strength") > pl.col("away_strength")) == (pl.col("won_by") > 0))
```

### 3. See how often the better team wins


```python
result = games.group_by("how").agg(
    games=pl.len(),
    better_team_wins=(100 * pl.col("better_won").mean()).round(1),
    home_team_wins=(100 * (pl.col("won_by") > 0).mean()).round(1),
)
result.sort("better_team_wins", descending=True)
```




    shape: (3, 4)
    ┌────────────┬───────┬──────────────────┬────────────────┐
    │ how        ┆ games ┆ better_team_wins ┆ home_team_wins │
    │ ---        ┆ ---   ┆ ---              ┆ ---            │
    │ str        ┆ u32   ┆ f64              ┆ f64            │
    ╞════════════╪═══════╪══════════════════╪════════════════╡
    │ regulation ┆ 9953  ┆ 64.7             ┆ 57.5           │
    │ overtime   ┆ 1632  ┆ 56.3             ┆ 52.6           │
    │ shootout   ┆ 1082  ┆ 49.5             ┆ 46.7           │
    └────────────┴───────┴──────────────────┴────────────────┘



Check the pieces. Regulation games settled by a single goal are the closest thing to a late winner, and each league should agree:


```python
one_goal = games.filter((pl.col("how") == "regulation") & (pl.col("won_by").abs() == 1))
print(f"one-goal regulation games: the better team won {100 * one_goal['better_won'].mean():.1f}% of {one_goal.height}")
extra = games.with_columns(when=pl.when(pl.col("how") == "regulation").then(pl.lit("regulation")).otherwise(pl.lit("after_60")))
extra.group_by("league", "when").agg(better=(100 * pl.col("better_won").mean()).round(1)).pivot(
    on="when", index="league", values="better"
).select("league", "regulation", "after_60").sort("league")
```

    one-goal regulation games: the better team won 55.6% of 2703





    shape: (6, 3)
    ┌─────────────┬────────────┬──────────┐
    │ league      ┆ regulation ┆ after_60 │
    │ ---         ┆ ---        ┆ ---      │
    │ str         ┆ f64        ┆ f64      │
    ╞═════════════╪════════════╪══════════╡
    │ Austria     ┆ 66.6       ┆ 51.5     │
    │ Britain     ┆ 69.2       ┆ 55.3     │
    │ Finland     ┆ 59.9       ┆ 50.3     │
    │ France      ┆ 70.0       ┆ 53.1     │
    │ KHL         ┆ 63.8       ┆ 57.3     │
    │ Switzerland ┆ 62.2       ┆ 51.5     │
    └─────────────┴────────────┴──────────┘



The better team wins 65% of games settled in regulation and 56% of overtimes. A shootout really is a coin flip. In all six
leagues the edge shrinks after 60 minutes. The one-goal games say a late winner goes to the better team 56% of the time, about as often as
overtime does.

### 4. Turn it into points

Switzerland, France, Austria and Finland pay three points for a win in regulation, two for a win after it, and one for a loss
after it. In the KHL and Britain any win is worth two. Suppose the next goal wins it, and use the one-goal rate:


```python
late = one_goal["better_won"].mean()
after = games.filter(pl.col("how") != "regulation")["better_won"].mean()
rows = []
for team, push, wait in [("better team", late, after), ("weaker team", 1 - late, 1 - after)]:
    for system, win in [("3 for a regulation win", 3), ("2 for any win", 2)]:
        rows.append({"system": system, "you_are": team, "push": round(win * push, 2), "wait": round(1 + wait, 2)})
pl.DataFrame(rows).sort("system", descending=True)
```




    shape: (4, 4)
    ┌────────────────────────┬─────────────┬──────┬──────┐
    │ system                 ┆ you_are     ┆ push ┆ wait │
    │ ---                    ┆ ---         ┆ ---  ┆ ---  │
    │ str                    ┆ str         ┆ f64  ┆ f64  │
    ╞════════════════════════╪═════════════╪══════╪══════╡
    │ 3 for a regulation win ┆ better team ┆ 1.67 ┆ 1.54 │
    │ 3 for a regulation win ┆ weaker team ┆ 1.33 ┆ 1.46 │
    │ 2 for any win          ┆ better team ┆ 1.11 ┆ 1.54 │
    │ 2 for any win          ┆ weaker team ┆ 0.89 ┆ 1.46 │
    └────────────────────────┴─────────────┴──────┴──────┘



Where a win in regulation pays three, the better team should push and the weaker team should wait. Where any win pays two, both
should wait: getting to overtime earns each side a point it can't lose.

### 5. The chart


```python
order = ["regulation", "overtime", "shootout"]
bars = result.with_columns(place=pl.col("how").replace_strict(order, [0, 1, 2])).sort("place")
fig, ax = plt.subplots(figsize=(7, 4))
drawn = ax.bar(["Regulation", "Overtime", "Shootout"], bars["better_team_wins"], color=["#1d3557", "#457b9d", "#a8dadc"], width=0.6)
ax.bar_label(drawn, fmt="%.0f%%", padding=3)
ax.axhline(50, color="#e63946", lw=1.5, ls="--")
ax.text(2.42, 51, "coin flip", color="#e63946", ha="right")
ax.set_ylim(0, 80)
ax.set_ylabel("won by the better team (%)")
ax.set_title("The longer it goes, the less it matters who is better", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](28_more_european_hockey_intro_files/28_more_european_hockey_intro_29_0.png)



**The answer:** look at the rules first, then at yourself. With three points on offer, push if you're the better team and wait if you're not.
Either way it's worth about an eighth of a point. With two on offer, wait, whoever you are. That's worth close to half a point.
And if you're the better team in overtime, end it there, because a shootout throws your advantage away.

This assumes the next goal wins the game. If you push and nobody scores, you still get overtime, which makes pushing a little
safer than it looks here. It also calls a team better by its goal difference over the season, not by who was hurt that night.

## Where to next

- [European and college hockey](17_european_college_hockey_intro.md): Sweden, Finland, Germany and the NCAA.
- [NHL](07_nhl_intro.md): play-by-play with expected goals.
- [Basketball around the world](27_basketball_leagues_intro.md): six leagues compared on home court.

---
title: ESPN Core v2 players tutorial
description: "ESPN's Core v2 feed is organised by athlete: who they are, their career totals, every game of their season, and their injury reports."
sidebar_label: ESPN Core v2 players
sidebar_position: 22
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/22_espn_core_v2_players.ipynb
---

# 👤 One athlete at a time with ESPN's Core v2

> This page is the executed notebook [`22_espn_core_v2_players.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/22_espn_core_v2_players.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/22_espn_core_v2_players.ipynb) to run it yourself.

ESPN's Core v2 feed is organised by athlete: who they are, their career totals, every game of their season, and their injury
reports. Most leagues ESPN covers have the same functions, named `espn_<league>_player_<what>`. No key needed.

This page uses the NBA. It ends with a [recipe](#recipe-when-will-he-get-there): a player is closing in on a round number of
career points, and the graphics team needs to know which nights to be ready.

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| Athlete ids | [`espn_nba_players_index`](../nba/reference/core/player.md#espn_nba_players_index) |
| Who an athlete is | [`espn_nba_player_core`](../nba/reference/core/player.md#espn_nba_player_core) |
| Career totals and averages | [`espn_nba_player_career_stats`](../nba/reference/core/player.md#espn_nba_player_career_stats) |
| The seasons an athlete has numbers for | [`espn_nba_player_statisticslog`](../nba/reference/core/player.md#espn_nba_player_statisticslog) |
| Every game of the current season | [`espn_nba_player_eventlog`](../nba/reference/core/player.md#espn_nba_player_eventlog) |
| One athlete's injury report | [`espn_nba_player_injuries`](../nba/reference/core/player.md#espn_nba_player_injuries) |
| A whole league's injury report | [`espn_injuries_snapshot`](../reference/python-helpers/espn.md#espn_injuries_snapshot) |

For another league, change `nba` in the module and in the name: `nfl.espn_nfl_player_core`, `nhl.espn_nhl_player_core`.


```python
import datetime as dt

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import nba
from sportsdataverse.espn_snapshots import espn_injuries_snapshot

SEASON = 2027
DONCIC = 3945274
```

## Find an athlete

Everything here is keyed by ESPN's athlete id. It is the number in the address of a player's ESPN page, and the same id is in
the box scores and in [fantasy](20_espn_fantasy_intro.md). `espn_nba_players_index` lists them a page at a time, as links:


```python
nba.espn_nba_players_index(limit=5).select(athlete_id=pl.col("$ref").str.extract(r"athletes/(\d+)"), link="$ref")
```




    shape: (5, 2)
    ┌────────────┬─────────────────────────────────┐
    │ athlete_id ┆ link                            │
    │ ---        ┆ ---                             │
    │ str        ┆ str                             │
    ╞════════════╪═════════════════════════════════╡
    │ 4431679    ┆ http://sports.core.api.espn.co… │
    │ 5142620    ┆ http://sports.core.api.espn.co… │
    │ 2991235    ┆ http://sports.core.api.espn.co… │
    │ 4066261    ┆ http://sports.core.api.espn.co… │
    │ 4684682    ┆ http://sports.core.api.espn.co… │
    └────────────┴─────────────────────────────────┘



[`espn_nba_player_core`](../nba/reference/core/player.md#espn_nba_player_core) turns an id into a person:


```python
nba.espn_nba_player_core(athlete_id=DONCIC).select(
    "id", "full_name", "position_abbreviation", "display_height", "display_weight", "age", "debut_year"
)
```




    shape: (1, 7)
    ┌─────────┬─────────────┬─────────────────────┬────────────────┬────────────────┬─────┬────────────┐
    │ id      ┆ full_name   ┆ position_abbreviati ┆ display_height ┆ display_weight ┆ age ┆ debut_year │
    │ ---     ┆ ---         ┆ on                  ┆ ---            ┆ ---            ┆ --- ┆ ---        │
    │ i64     ┆ str         ┆ ---                 ┆ str            ┆ str            ┆ i64 ┆ i64        │
    │         ┆             ┆ str                 ┆                ┆                ┆     ┆            │
    ╞═════════╪═════════════╪═════════════════════╪════════════════╪════════════════╪═════╪════════════╡
    │ 3945274 ┆ Luka Doncic ┆ G                   ┆ 6' 8"          ┆ 230 lbs        ┆ 27  ┆ 2018       │
    └─────────┴─────────────┴─────────────────────┴────────────────┴────────────────┴─────┴────────────┘



## A career in one table

[`espn_nba_player_career_stats`](../nba/reference/core/player.md#espn_nba_player_career_stats) returns one row per statistic, over a
hundred of them. Regular season only.


```python
career = nba.espn_nba_player_career_stats(athlete_id=DONCIC)
career.filter(
    pl.col("stat_name").is_in(["gamesPlayed", "points", "rebounds", "assists", "avgPoints", "tripleDouble"])
).select("category_name", "stat_name", "stat_display_value", "stat_description")
```




    shape: (6, 4)
    ┌───────────────┬──────────────┬────────────────────┬─────────────────────────────────┐
    │ category_name ┆ stat_name    ┆ stat_display_value ┆ stat_description                │
    │ ---           ┆ ---          ┆ ---                ┆ ---                             │
    │ str           ┆ str          ┆ str                ┆ str                             │
    ╞═══════════════╪══════════════╪════════════════════╪═════════════════════════════════╡
    │ general       ┆ rebounds     ┆ 4530               ┆ The total number of rebounds (… │
    │ general       ┆ gamesPlayed  ┆ 537                ┆ Games Played                    │
    │ general       ┆ tripleDouble ┆ 91                 ┆ The number of times double dig… │
    │ offensive     ┆ assists      ┆ 4410               ┆ The number of times a player w… │
    │ offensive     ┆ points       ┆ 15858              ┆ The number of points scored.    │
    │ offensive     ┆ avgPoints    ┆ 29.5               ┆ The average number of points s… │
    └───────────────┴──────────────┴────────────────────┴─────────────────────────────────┘



`espn_nba_player_statisticslog` says which seasons are behind those totals:


```python
nba.espn_nba_player_statisticslog(athlete_id=DONCIC).height
```




    9



## Every game of the season

[`espn_nba_player_eventlog`](../nba/reference/core/player.md#espn_nba_player_eventlog) has one row per game, played or not, 25 to a page.
Ask for the next page with `params={"page": 2}`. `event_id` is the game id that the box score and play-by-play functions take.


```python
log = nba.espn_nba_player_eventlog(athlete_id=DONCIC, params={"page": 1})
print(f"{log['count'][0]} games this season, on {log['page_count'][0]} pages")
log.select("event_id", "team_id", "played").head()
```

    24 games this season, on 1 pages





    shape: (5, 3)
    ┌───────────┬─────────┬────────┐
    │ event_id  ┆ team_id ┆ played │
    │ ---       ┆ ---     ┆ ---    │
    │ i64       ┆ i64     ┆ bool   │
    ╞═══════════╪═════════╪════════╡
    │ 401909092 ┆ 13      ┆ true   │
    │ 401909851 ┆ 13      ┆ true   │
    │ 401909861 ┆ 13      ┆ true   │
    │ 401909880 ┆ 13      ┆ true   │
    │ 401909285 ┆ 13      ┆ true   │
    └───────────┴─────────┴────────┘



## Injuries

ESPN keeps only the current report, so there is no history to download. `espn_injuries_snapshot` gets a league's whole report
and stamps it with the date. Save it once a day and you have a history of your own.


```python
injuries = espn_injuries_snapshot("nba")
print(len(injuries), "players listed")
injuries.select(
    "as_of_date", "athlete_display_name", "team_display_name", "status", "detail_type", "detail_return_date"
).head()
```

    112 players listed





    shape: (5, 6)
    ┌────────────┬─────────────────────┬───────────────────┬────────┬─────────────┬────────────────────┐
    │ as_of_date ┆ athlete_display_nam ┆ team_display_name ┆ status ┆ detail_type ┆ detail_return_date │
    │ ---        ┆ e                   ┆ ---               ┆ ---    ┆ ---         ┆ ---                │
    │ date       ┆ ---                 ┆ str               ┆ str    ┆ str         ┆ str                │
    │            ┆ str                 ┆                   ┆        ┆             ┆                    │
    ╞════════════╪═════════════════════╪═══════════════════╪════════╪═════════════╪════════════════════╡
    │ 2026-12-22 ┆ Aaron Wiggins       ┆ Atlanta Hawks     ┆ Out    ┆ Achilles    ┆ 2027-01-10         │
    │ 2026-12-22 ┆ Mouhamed Gueye      ┆ Atlanta Hawks     ┆ Out    ┆ Foot        ┆ 2027-01-07         │
    │ 2026-12-22 ┆ CJ McCollum         ┆ Atlanta Hawks     ┆ Out    ┆ Calf        ┆ 2026-12-26         │
    │ 2026-12-22 ┆ Jalen Johnson       ┆ Atlanta Hawks     ┆ Out    ┆ Ankle       ┆ 2026-12-26         │
    │ 2026-12-22 ┆ Asa Newell          ┆ Atlanta Hawks     ┆ Out    ┆ Toe         ┆ 2027-03-17         │
    └────────────┴─────────────────────┴───────────────────┴────────┴─────────────┴────────────────────┘



For one athlete, [`espn_nba_player_injuries`](../nba/reference/core/player.md#espn_nba_player_injuries) needs the season too: the year
it ends for the NBA and NHL, and the year it starts for the NFL.


```python
hurt = injuries.filter(pl.col("detail_type").is_not_null()).row(0, named=True)
print(hurt["athlete_display_name"])
nba.espn_nba_player_injuries(athlete_id=hurt["athlete_id"], season=SEASON).select("date", "status", "type_description")
```

    Aaron Wiggins





    shape: (1, 3)
    ┌───────────────────┬────────┬──────────────────┐
    │ date              ┆ status ┆ type_description │
    │ ---               ┆ ---    ┆ ---              │
    │ str               ┆ str    ┆ str              │
    ╞═══════════════════╪════════╪══════════════════╡
    │ 2026-12-19T21:43Z ┆ Out    ┆ out              │
    └───────────────────┴────────┴──────────────────┘



The one-athlete function does not exist for college baseball and softball, the CFL, golf, lacrosse, or MLS, NWSL and the other
soccer competitions, because ESPN has no such reports there.

## Recipe: when will he get there?

**The brief:** you run the graphics desk at an NBA broadcaster. Every winter some players close in on a round number of career
points. The producer wants to know which ones are coming, which night to have each graphic ready, and which night to give up
and tell the truck to relax.

The simple answer is to divide the points a player needs by his average. Find out how wrong that is first.

### 1. Get the data

The [release files](../nba/reference/loaders/player.md#load_nba_player_boxscore) have every box score and the full schedule, with the
games still to come.


```python
def regular_season(season):
    box = nba.load_nba_player_boxscore([season]).filter((pl.col("season_type") == 2) & (pl.col("minutes") > 0))
    games = nba.load_nba_schedule([season]).filter(pl.col("season_type") == 2)
    sides = [
        games.select(
            team_id=pl.col(f"{side}_id").cast(pl.Int64),
            date=pl.col("game_date"),
            game=pl.lit(prefix) + pl.col(f"{other}_abbreviation"),
        )
        for side, other, prefix in [("home", "away", "vs "), ("away", "home", "at ")]
    ]
    points = box.select(
        "athlete_id",
        player="athlete_display_name",
        team_id=pl.col("team_id").cast(pl.Int64),
        date="game_date",
        points=pl.col("points").cast(pl.Int64),
    )
    return points.sort("date"), pl.concat(sides).unique(["team_id", "date"]).sort("team_id", "date")


def scorers(points, day):
    """Everyone averaging 15 or more on the morning of `day` who has played in the last ten days."""
    return (
        points.filter(pl.col("date") < day)
        .group_by("athlete_id")
        .agg(
            pl.col("player", "team_id").last(),
            games=pl.len(),
            average=pl.col("points").mean(),
            last=pl.col("date").last(),
        )
        .filter((pl.col("average") >= 15) & (pl.col("games") >= 12) & (pl.col("last") >= day - dt.timedelta(days=10)))
    )
```

### 2. How wrong is the simple guess?

Go back to three mornings in each of the last three seasons. For every scorer, pretend he needed 100, 200, 300 or 400 points,
and count how many of his team's games it really took. Count the team's games, not his, because a night off is still a night
the truck was waiting.


```python
rows = []
for season in [2024, 2025, 2026]:
    points, schedule = regular_season(season)
    for day in [dt.date(season - 1, 12, 1), dt.date(season, 1, 1), dt.date(season, 2, 1)]:
        for player in scorers(points, day).iter_rows(named=True):
            ahead = schedule.filter((pl.col("team_id") == player["team_id"]) & (pl.col("date") >= day))[
                "date"
            ].to_list()
            total = points.filter(
                (pl.col("athlete_id") == player["athlete_id"]) & (pl.col("date") >= day)
            ).with_columns(total=pl.col("points").cum_sum())
            for needed in [100, 200, 300, 400]:
                guess = needed / player["average"]
                reached = total.filter(pl.col("total") >= needed)["date"].to_list()
                took = sum(date <= reached[0] for date in ahead) if reached else None
                rows.append((season, needed, guess, took, (took or 999) / guess))
past = pl.DataFrame(rows, schema=["season", "needed", "guess", "took", "ratio"], orient="row")

past.group_by("needed").agg(
    guess=pl.col("guess").mean().round(1),
    really_took=pl.col("took").median(),
    guess_was_right=(pl.col("took") == pl.col("guess").ceil()).fill_null(False).mean().round(2),
    not_that_season=pl.col("took").is_null().mean().round(2),
).sort("needed")
```




    shape: (4, 5)
    ┌────────┬───────┬─────────────┬─────────────────┬─────────────────┐
    │ needed ┆ guess ┆ really_took ┆ guess_was_right ┆ not_that_season │
    │ ---    ┆ ---   ┆ ---         ┆ ---             ┆ ---             │
    │ i64    ┆ f64   ┆ f64         ┆ f64             ┆ f64             │
    ╞════════╪═══════╪═════════════╪═════════════════╪═════════════════╡
    │ 100    ┆ 5.0   ┆ 6.0         ┆ 0.27            ┆ 0.03            │
    │ 200    ┆ 9.9   ┆ 12.0        ┆ 0.17            ┆ 0.05            │
    │ 300    ┆ 14.9  ┆ 17.0        ┆ 0.11            ┆ 0.1             │
    │ 400    ┆ 19.8  ┆ 22.0        ┆ 0.11            ┆ 0.17            │
    └────────┴───────┴─────────────┴─────────────────┴─────────────────┘



The simple guess names the right night about a quarter of the time at 100 points and one time in ten at 300 or more. It also
runs early, because players rest, get hurt and get traded.

### 3. Turn one date into three

Instead of one night, give the producer three: the first night it could happen, the night it becomes more likely than not, and
the night by which it has happened four times in five. Measure them as multiples of the simple guess in two seasons, then test
them on the third.


```python
CHANCES = {"first": 0.1, "even": 0.5, "safe": 0.8}


def stretch(rows):
    return {name: rows["ratio"].quantile(chance) for name, chance in CHANCES.items()}


learned = stretch(past.filter(pl.col("season") < 2026))
test = past.filter(pl.col("season") == 2026)
pl.DataFrame(
    {
        "night": list(CHANCES),
        "times_the_guess": [round(value, 2) for value in learned.values()],
        "promised": list(CHANCES.values()),
        "happened_by_then_in_2026": [round((test["ratio"] <= value).mean(), 2) for value in learned.values()],
    }
)
```




    shape: (3, 4)
    ┌───────┬─────────────────┬──────────┬──────────────────────────┐
    │ night ┆ times_the_guess ┆ promised ┆ happened_by_then_in_2026 │
    │ ---   ┆ ---             ┆ ---      ┆ ---                      │
    │ str   ┆ f64             ┆ f64      ┆ f64                      │
    ╞═══════╪═════════════════╪══════════╪══════════════════════════╡
    │ first ┆ 0.91            ┆ 0.1      ┆ 0.06                     │
    │ even  ┆ 1.19            ┆ 0.5      ┆ 0.42                     │
    │ safe  ┆ 1.62            ┆ 0.8      ┆ 0.71                     │
    └───────┴─────────────────┴──────────┴──────────────────────────┘



In 2026 it all came later than promised, because more scorers missed time that year. The dates are still far better than one
guess. For the real forecast, use all three seasons, so that the bad year counts too.

### 4. Who is coming up?

Now the live part. Ask Core v2 for the career total of everyone averaging 15 or more, and find the next multiple of 1,000. The
page is dated December 22, 2026, so points scored since then are taken off. For your own list, set `DAY` to
`dt.date.today()`.


```python
DAY = dt.date(2026, 12, 22)
points, schedule = regular_season(SEASON)
since = dict(points.filter(pl.col("date") >= DAY).group_by("athlete_id").agg(pl.col("points").sum()).iter_rows())
times = stretch(past)

rows = []
for player in scorers(points, DAY).iter_rows(named=True):
    stats = nba.espn_nba_player_career_stats(athlete_id=player["athlete_id"])
    total = int(stats.filter(pl.col("stat_name") == "points")["stat_value"][0]) - since.get(player["athlete_id"], 0)
    milestone = (total // 1000 + 1) * 1000
    ahead = schedule.filter((pl.col("team_id") == player["team_id"]) & (pl.col("date") >= DAY)).rows(named=True)
    row = {"player": player["player"], "milestone": milestone, "needs": milestone - total}
    for name, value in times.items():
        night = max(round((milestone - total) / player["average"] * value), 1)
        row[name] = ahead[night - 1]["date"] if night <= len(ahead) else None
        row[f"{name}_game"] = ahead[night - 1]["game"] if night <= len(ahead) else None
    rows.append(row)
calendar = pl.DataFrame(rows, infer_schema_length=None).filter(pl.col("first").is_not_null()).sort("first")

big = calendar.filter(pl.col("milestone") >= 10_000)
nights = [
    pl.concat_str(pl.col(name).dt.strftime("%b %e"), pl.col(f"{name}_game"), separator=" ")
    .fill_null("next season")
    .alias(name)
    for name in CHANCES
]
big.select("player", "milestone", "needs", *nights).head(10)
```




    shape: (10, 6)
    ┌────────────────────┬───────────┬───────┬────────────────┬────────────────┬───────────────┐
    │ player             ┆ milestone ┆ needs ┆ first          ┆ even           ┆ safe          │
    │ ---                ┆ ---       ┆ ---   ┆ ---            ┆ ---            ┆ ---           │
    │ str                ┆ i64       ┆ i64   ┆ str            ┆ str            ┆ str           │
    ╞════════════════════╪═══════════╪═══════╪════════════════╪════════════════╪═══════════════╡
    │ Stephen Curry      ┆ 27000     ┆ 10    ┆ Dec 22 vs DAL  ┆ Dec 22 vs DAL  ┆ Dec 22 vs DAL │
    │ Trae Young         ┆ 13000     ┆ 5     ┆ Dec 22 vs TOR  ┆ Dec 22 vs TOR  ┆ Dec 22 vs TOR │
    │ Donovan Mitchell   ┆ 16000     ┆ 18    ┆ Dec 23 at WSH  ┆ Dec 23 at WSH  ┆ Dec 23 at WSH │
    │ Joel Embiid        ┆ 14000     ┆ 34    ┆ Dec 25 at LAL  ┆ Dec 25 at LAL  ┆ Dec 27 at LAC │
    │ Bam Adebayo        ┆ 11000     ┆ 51    ┆ Dec 25 at BOS  ┆ Dec 27 vs CHA  ┆ Dec 29 at DAL │
    │ Karl-Anthony Towns ┆ 17000     ┆ 62    ┆ Dec 27 vs BKN  ┆ Dec 30 at UTAH ┆ Dec 31 at PHX │
    │ Luka Doncic        ┆ 16000     ┆ 142   ┆ Dec 29 vs HOU  ┆ Dec 31 at NO   ┆ Jan  3 at TOR │
    │ Devin Booker       ┆ 19000     ┆ 151   ┆ Dec 31 vs NY   ┆ Jan  4 vs BOS  ┆ Jan 10 vs CHI │
    │ Jayson Tatum       ┆ 15000     ┆ 147   ┆ Jan  1 at UTAH ┆ Jan  4 at PHX  ┆ Jan  9 at LAC │
    │ Julius Randle      ┆ 16000     ┆ 182   ┆ Jan  4 at UTAH ┆ Jan  9 vs HOU  ┆ Jan 16 at BOS │
    └────────────────────┴───────────┴───────┴────────────────┴────────────────┴───────────────┘



### 5. The chart

This is the page to hang on the wall of the truck. A bar that runs to the last day of the season is one that may have to wait
for the next.


```python
wall = big.head(10).reverse()
end = schedule["date"].max()

fig, ax = plt.subplots(figsize=(9, 5))
labels = [f"{row['player']}, {row['milestone']:,}" for row in wall.iter_rows(named=True)]
last = wall["safe"].fill_null(end)
ax.hlines(labels, wall["first"], last, color="#9ecae1", linewidth=9)
known = wall["even"].is_not_null()
ax.scatter(
    wall["even"].filter(known), [label for label, ok in zip(labels, known) if ok], color="#08519c", s=60, zorder=3
)
ax.set_title(f"{wall['player'][-1]} is next. Bar: first chance to 80%. Dot: even odds")
ax.spines[["top", "right"]].set_visible(False)
ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(ax.xaxis.get_major_locator()))
plt.tight_layout()
plt.show()
```



![png](22_espn_core_v2_players_files/22_espn_core_v2_players_26_0.png)



**The answer:** have each graphic ready at 0.9 times the simple guess, expect it around 1.2 times, and do not stand down before
about 1.7 times. For someone who needs 200 points and scores 25 a game, that is his team's 7th game, 10th game and 14th game
from now, not just "eight games from now".

Update the list every morning, because the window shrinks quickly as the player gets close. Two cautions: it knows nothing about
tonight's injury report, which is one `espn_injuries_snapshot` away, and official totals come from the NBA, so check the last
few points against them before you go on air.

It works for any stat that adds up. For rebounds, use `rebounds` in both places. For the NHL, use `goals` with
[`load_nhl_player_box`](../nhl/reference/additional/sportsdataverse-data-releases.md#load_nhl_player_box), and measure the three
multiples again, because goals come in smaller numbers and the window is wider.

## Where to next

- `espn_nba_player_awards`, `espn_nba_player_contracts` and the rest of the athlete functions are on the
  [NBA Core v2 page](../nba/reference/core.md).
- For the raw reply add `return_parsed=False`, and for pandas `return_as_pandas=True`.
- [More ESPN leagues](15_other_espn_leagues_intro.md) covers the smaller leagues that have the same functions.

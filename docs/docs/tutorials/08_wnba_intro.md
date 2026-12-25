---
title: WNBA tutorial
description: "Every WNBA game since 2003 with box scores and play-by-play, shot locations, player impact ratings, and live scores, rosters and injuries from ESPN. No key needed."
sidebar_label: WNBA
sidebar_position: 3
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/08_wnba_intro.ipynb
---

# 🏀 The WNBA

> This page is the executed notebook [`08_wnba_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/08_wnba_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/08_wnba_intro.ipynb) to run it yourself.

Every WNBA game since 2003 with box scores and play-by-play, shot locations, player impact ratings, and live scores, rosters
and injuries from ESPN. No key needed.

If you know the R package [wehoop](https://wehoop.sportsdataverse.org), the names will look familiar. The page ends with a
[recipe](#recipe-your-star-is-out-who-do-you-pick-up): your star is out for a week or more, so who do you pick up?

## Setup

```sh
pip install "sportsdataverse[sdvplot,sportypy]" matplotlib
```

The extras are only for the shot chart.

| You want | Use |
|---|---|
| A season of games or box scores | [`load_wnba_schedule`](../wnba/reference/loaders/schedule.md#load_wnba_schedule), [`load_wnba_team_boxscore`](../wnba/reference/loaders/team.md#load_wnba_team_boxscore), [`load_wnba_player_boxscore`](../wnba/reference/loaders/player.md#load_wnba_player_boxscore) |
| Every play or shot | [`load_wnba_pbp`](../wnba/reference/loaders/other.md#load_wnba_pbp), [`load_wnba_stats_shots`](../wnba/reference/loaders/stats.md#load_wnba_stats_shots) |
| Ratings of players | [`load_wnba_player_impact`](../wnba/reference/loaders/player.md#load_wnba_player_impact) |
| Rosters and drafts, by season | [`load_wnba_rosters`](../wnba/reference/loaders/other.md#load_wnba_rosters), [`load_wnba_stats_draft`](../wnba/reference/loaders/stats.md#load_wnba_stats_draft) |
| Scores, standings and injuries right now | [`espn_wnba_scoreboard`](../wnba/reference/site/other.md#espn_wnba_scoreboard), [`espn_wnba_standings`](../wnba/reference/additional/espn-2.md#espn_wnba_standings), [`espn_wnba_injuries`](../wnba/reference/site/other.md#espn_wnba_injuries) |
| One game | [`espn_wnba_pbp`](../wnba/reference/additional/espn.md#espn_wnba_pbp), [`espn_wnba_summary`](../wnba/reference/site/other.md#espn_wnba_summary), [`espn_wnba_game_officials`](../wnba/reference/additional/espn.md#espn_wnba_game_officials) |
| One team or player | [`espn_wnba_team_roster`](../wnba/reference/additional/espn-2.md#espn_wnba_team_roster), [`espn_wnba_player_stats`](../wnba/reference/additional/espn-2.md#espn_wnba_player_stats) |

The `load_*` functions download finished files, so they are fast and cover whole seasons. The `espn_*` functions ask ESPN when
you call them.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import wnba

SEASON = 2026
```

## Teams over a season

[`load_wnba_team_boxscore`](../wnba/reference/loaders/team.md#load_wnba_team_boxscore) has one row per team per game, with the
opponent's score beside it. `season_type` 2 is the regular season and 3 the playoffs. The All-Star teams are in there too, so
keep only teams with a full schedule.


```python
team_box = wnba.load_wnba_team_boxscore([SEASON]).filter(pl.col("season_type") == 2)
team_box.group_by("team_display_name").agg(
    games=pl.len(),
    wins=pl.col("team_winner").sum(),
    scored=pl.col("team_score").mean().round(1),
    allowed=pl.col("opponent_team_score").mean().round(1),
).filter(pl.col("games") > 20).with_columns(margin=(pl.col("scored") - pl.col("allowed")).round(1)).sort(
    "margin", descending=True
).head(8)
```




    shape: (8, 6)
    ┌────────────────────────┬───────┬──────┬────────┬─────────┬────────┐
    │ team_display_name      ┆ games ┆ wins ┆ scored ┆ allowed ┆ margin │
    │ ---                    ┆ ---   ┆ ---  ┆ ---    ┆ ---     ┆ ---    │
    │ str                    ┆ u32   ┆ u32  ┆ f64    ┆ f64     ┆ f64    │
    ╞════════════════════════╪═══════╪══════╪════════╪═════════╪════════╡
    │ Minnesota Lynx         ┆ 44    ┆ 33   ┆ 90.8   ┆ 83.7    ┆ 7.1    │
    │ Golden State Valkyries ┆ 44    ┆ 32   ┆ 82.2   ┆ 75.1    ┆ 7.1    │
    │ Atlanta Dream          ┆ 44    ┆ 30   ┆ 91.3   ┆ 84.5    ┆ 6.8    │
    │ Indiana Fever          ┆ 44    ┆ 28   ┆ 96.0   ┆ 90.4    ┆ 5.6    │
    │ Las Vegas Aces         ┆ 45    ┆ 31   ┆ 91.3   ┆ 86.0    ┆ 5.3    │
    │ Dallas Wings           ┆ 44    ┆ 27   ┆ 89.4   ┆ 85.2    ┆ 4.2    │
    │ New York Liberty       ┆ 45    ┆ 27   ┆ 89.6   ┆ 86.4    ┆ 3.2    │
    │ Washington Mystics     ┆ 44    ┆ 28   ┆ 84.0   ┆ 82.7    ┆ 1.3    │
    └────────────────────────┴───────┴──────┴────────┴─────────┴────────┘



Two teams against each other all season:


```python
team_box.filter((pl.col("team_abbreviation") == "NY") & (pl.col("opponent_team_abbreviation") == "MIN")).select(
    "game_date", "team_home_away", "team_score", "opponent_team_score", "team_winner"
).sort("game_date")
```




    shape: (3, 5)
    ┌────────────┬────────────────┬────────────┬─────────────────────┬─────────────┐
    │ game_date  ┆ team_home_away ┆ team_score ┆ opponent_team_score ┆ team_winner │
    │ ---        ┆ ---            ┆ ---        ┆ ---                 ┆ ---         │
    │ date       ┆ str            ┆ i32        ┆ i32                 ┆ bool        │
    ╞════════════╪════════════════╪════════════╪═════════════════════╪═════════════╡
    │ 2026-07-03 ┆ home           ┆ 99         ┆ 86                  ┆ true        │
    │ 2026-07-11 ┆ away           ┆ 85         ┆ 90                  ┆ false       │
    │ 2026-09-18 ┆ away           ┆ 93         ┆ 81                  ┆ true        │
    └────────────┴────────────────┴────────────┴─────────────────────┴─────────────┘



## Players over a season

Scoring leaders with true shooting, which counts threes and free throws:


```python
player_box = wnba.load_wnba_player_boxscore([SEASON]).filter(
    (pl.col("season_type") == 2) & (pl.col("did_not_play") == False)
)
attempts = 2 * (pl.col("field_goals_attempted").sum() + 0.44 * pl.col("free_throws_attempted").sum())
player_box.group_by("athlete_id", "athlete_display_name").agg(
    games=pl.len(),
    points=pl.col("points").mean().round(1),
    rebounds=pl.col("rebounds").mean().round(1),
    assists=pl.col("assists").mean().round(1),
    true_shooting=(100 * pl.col("points").sum() / attempts).round(1),
).filter(pl.col("games") >= 20).drop("athlete_id").sort("points", descending=True).head()
```




    shape: (5, 6)
    ┌──────────────────────┬───────┬────────┬──────────┬─────────┬───────────────┐
    │ athlete_display_name ┆ games ┆ points ┆ rebounds ┆ assists ┆ true_shooting │
    │ ---                  ┆ ---   ┆ ---    ┆ ---      ┆ ---     ┆ ---           │
    │ str                  ┆ u32   ┆ f64    ┆ f64      ┆ f64     ┆ f64           │
    ╞══════════════════════╪═══════╪════════╪══════════╪═════════╪═══════════════╡
    │ A'ja Wilson          ┆ 42    ┆ 25.8   ┆ 9.2      ┆ 3.2     ┆ 62.2          │
    │ Kelsey Mitchell      ┆ 45    ┆ 24.8   ┆ 1.8      ┆ 2.7     ┆ 64.4          │
    │ Caitlin Clark        ┆ 41    ┆ 22.1   ┆ 4.0      ┆ 8.2     ┆ 59.7          │
    │ Kahleah Copper       ┆ 41    ┆ 21.0   ┆ 3.7      ┆ 1.9     ┆ 56.2          │
    │ Marina Mabrey        ┆ 33    ┆ 20.9   ┆ 3.3      ┆ 3.6     ┆ 59.7          │
    └──────────────────────┴───────┴────────┴──────────┴─────────┴───────────────┘



And the ones with the most double-doubles:


```python
STATS = ["points", "rebounds", "assists", "steals", "blocks"]
player_box.with_columns(tens=pl.sum_horizontal(pl.col(STATS) >= 10)).group_by("athlete_id", "athlete_display_name").agg(
    double_doubles=(pl.col("tens") >= 2).sum(),
    triple_doubles=(pl.col("tens") >= 3).sum(),
).drop("athlete_id").sort("double_doubles", descending=True).head()
```




    shape: (5, 3)
    ┌──────────────────────┬────────────────┬────────────────┐
    │ athlete_display_name ┆ double_doubles ┆ triple_doubles │
    │ ---                  ┆ ---            ┆ ---            │
    │ str                  ┆ u32            ┆ u32            │
    ╞══════════════════════╪════════════════╪════════════════╡
    │ Angel Reese          ┆ 32             ┆ 0              │
    │ Jessica Shepard      ┆ 25             ┆ 6              │
    │ Kiki Iriafen         ┆ 23             ┆ 0              │
    │ A'ja Wilson          ┆ 20             ┆ 0              │
    │ Shakira Austin       ┆ 20             ┆ 0              │
    └──────────────────────┴────────────────┴────────────────┘



[`load_wnba_player_impact`](../wnba/reference/loaders/player.md#load_wnba_player_impact) rates players by what happens to the score
while they are on the floor. `rapm` is points per 100 possessions compared with an average player, and `war` is wins added
over a replacement.


```python
wnba.load_wnba_player_impact([SEASON]).filter(pl.col("season_type") == "Regular Season").select(
    "player_name", "team_name", "gp", pl.col("rapm", "war").round(1)
).sort("war", descending=True).head()
```




    shape: (5, 5)
    ┌─────────────────┬────────────────────────┬─────┬──────┬──────┐
    │ player_name     ┆ team_name              ┆ gp  ┆ rapm ┆ war  │
    │ ---             ┆ ---                    ┆ --- ┆ ---  ┆ ---  │
    │ str             ┆ str                    ┆ i64 ┆ f64  ┆ f64  │
    ╞═════════════════╪════════════════════════╪═════╪══════╪══════╡
    │ Jackie Young    ┆ Las Vegas Aces         ┆ 43  ┆ 5.5  ┆ 13.2 │
    │ A'ja Wilson     ┆ Las Vegas Aces         ┆ 41  ┆ 5.8  ┆ 12.9 │
    │ Kelsey Mitchell ┆ Indiana Fever          ┆ 44  ┆ 4.2  ┆ 11.4 │
    │ Veronica Burton ┆ Golden State Valkyries ┆ 44  ┆ 5.7  ┆ 11.4 │
    │ Natasha Howard  ┆ Minnesota Lynx         ┆ 44  ┆ 5.1  ┆ 11.2 │
    └─────────────────┴────────────────────────┴─────┴──────┴──────┘



### A shot chart

[`load_wnba_stats_shots`](../wnba/reference/loaders/stats.md#load_wnba_stats_shots) has the spot of every shot.
[sdvplot](https://sdvplot.sportsdataverse.org/) moves the spots onto the court it draws. A'ja Wilson took more than anyone:


```python
import sdvplot

shots = wnba.load_wnba_stats_shots([SEASON])
own = sdvplot.court_coords(shots.filter(pl.col("person_id") == 1628932))
made = own.filter(pl.col("shot_result") == "Made")
missed = own.filter(pl.col("shot_result") == "Missed")

ax = sdvplot.surface("wnba", display_range="defense")
ax.scatter(missed["court_x"], missed["court_y"], s=8, color="lightgrey", zorder=10, label="Missed")
ax.scatter(made["court_x"], made["court_y"], s=10, color="#c8102e", zorder=11, label="Made")
ax.set_title(f"A'ja Wilson: {len(made)} of {len(own)} shots made, 2026 with playoffs")
ax.legend(loc="upper center", ncol=2, bbox_to_anchor=(0.5, 0))
plt.show()
```



![png](08_wnba_intro_files/08_wnba_intro_14_0.png)



### The draft


```python
wnba.load_wnba_stats_draft([SEASON]).select("overall_pick", "team_name", "player_name", "organization").sort(
    "overall_pick"
).head()
```




    shape: (5, 4)
    ┌──────────────┬───────────┬─────────────────┬────────────────────────┐
    │ overall_pick ┆ team_name ┆ player_name     ┆ organization           │
    │ ---          ┆ ---       ┆ ---             ┆ ---                    │
    │ i64          ┆ str       ┆ str             ┆ str                    │
    ╞══════════════╪═══════════╪═════════════════╪════════════════════════╡
    │ 1            ┆ Wings     ┆ Azzi Fudd       ┆ Connecticut            │
    │ 2            ┆ Lynx      ┆ Olivia Miles    ┆ Texas Christian        │
    │ 3            ┆ Storm     ┆ Awa Fam         ┆ Valencia BC (Spain)    │
    │ 4            ┆ Mystics   ┆ Lauren Betts    ┆ California-Los Angeles │
    │ 5            ┆ Sky       ┆ Gabriela Jaquez ┆ California-Los Angeles │
    └──────────────┴───────────┴─────────────────┴────────────────────────┘



## Live from ESPN

Ask for any day, or leave the date out for today. This is the night Atlanta won the 2026 title:


```python
wnba.espn_wnba_scoreboard(dates="20261029").select(
    "game_id", "away_display_name", "away_score", "home_display_name", "home_score", "status_type_detail"
)
```




    shape: (1, 6)
    ┌───────────┬────────────────────┬────────────┬───────────────────┬────────────┬───────────────────┐
    │ game_id   ┆ away_display_name  ┆ away_score ┆ home_display_name ┆ home_score ┆ status_type_detai │
    │ ---       ┆ ---                ┆ ---        ┆ ---               ┆ ---        ┆ l                 │
    │ i64       ┆ str                ┆ str        ┆ str               ┆ str        ┆ ---               │
    │           ┆                    ┆            ┆                   ┆            ┆ str               │
    ╞═══════════╪════════════════════╪════════════╪═══════════════════╪════════════╪═══════════════════╡
    │ 401918310 ┆ Golden State       ┆ 69         ┆ Atlanta Dream     ┆ 80         ┆ Final             │
    │           ┆ Valkyries          ┆            ┆                   ┆            ┆                   │
    └───────────┴────────────────────┴────────────┴───────────────────┴────────────┴───────────────────┘




```python
wnba.espn_wnba_standings(season=SEASON).select(
    "team_display_name", "wins", "losses", "win_percent", "point_differential"
).sort("win_percent", descending=True).head()
```




    shape: (5, 5)
    ┌────────────────────────┬──────┬────────┬─────────────┬────────────────────┐
    │ team_display_name      ┆ wins ┆ losses ┆ win_percent ┆ point_differential │
    │ ---                    ┆ ---  ┆ ---    ┆ ---         ┆ ---                │
    │ str                    ┆ i64  ┆ i64    ┆ f64         ┆ f64                │
    ╞════════════════════════╪══════╪════════╪═════════════╪════════════════════╡
    │ Minnesota Lynx         ┆ 33   ┆ 11     ┆ 0.75        ┆ 316.0              │
    │ Golden State Valkyries ┆ 32   ┆ 12     ┆ 0.727273    ┆ 310.0              │
    │ Las Vegas Aces         ┆ 31   ┆ 13     ┆ 0.704545    ┆ 249.0              │
    │ Atlanta Dream          ┆ 30   ┆ 14     ┆ 0.6818182   ┆ 302.0              │
    │ Washington Mystics     ┆ 28   ┆ 16     ┆ 0.6363636   ┆ 56.0               │
    └────────────────────────┴──────┴────────┴─────────────┴────────────────────┘



### One game

[`espn_wnba_summary`](../wnba/reference/site/other.md#espn_wnba_summary) returns a set of tables for a game, among them the box
score, win probability and officials.


```python
game = wnba.espn_wnba_summary(event_id=401918310)
game["boxscore_player"].select(
    "athlete_display_name", "team_abbreviation", "minutes", "points", "rebounds", "assists"
).with_columns(pl.col("points").cast(pl.Int64)).sort("points", descending=True, nulls_last=True).head()
```




    shape: (5, 6)
    ┌──────────────────────┬───────────────────┬─────────┬────────┬──────────┬─────────┐
    │ athlete_display_name ┆ team_abbreviation ┆ minutes ┆ points ┆ rebounds ┆ assists │
    │ ---                  ┆ ---               ┆ ---     ┆ ---    ┆ ---      ┆ ---     │
    │ str                  ┆ str               ┆ str     ┆ i64    ┆ str      ┆ str     │
    ╞══════════════════════╪═══════════════════╪═════════╪════════╪══════════╪═════════╡
    │ Gabby Williams       ┆ GS                ┆ 35      ┆ 26     ┆ 3        ┆ 1       │
    │ Allisha Gray         ┆ ATL               ┆ 32      ┆ 23     ┆ 6        ┆ 3       │
    │ Rhyne Howard         ┆ ATL               ┆ 38      ┆ 21     ┆ 4        ┆ 4       │
    │ Tiffany Hayes        ┆ GS                ┆ 28      ┆ 15     ┆ 3        ┆ 1       │
    │ Angel Reese          ┆ ATL               ┆ 35      ┆ 15     ┆ 14       ┆ 6       │
    └──────────────────────┴───────────────────┴─────────┴────────┴──────────┴─────────┘




```python
wnba.espn_wnba_game_officials(game_id=401918310, season=SEASON).select("full_name", "order")
```




    shape: (3, 2)
    ┌────────────────────────┬───────┐
    │ full_name              ┆ order │
    │ ---                    ┆ ---   │
    │ str                    ┆ i32   │
    ╞════════════════════════╪═══════╡
    │ Fatou Cissoko-Stephens ┆ 1     │
    │ Ryan Sassano           ┆ 2     │
    │ Ashley Gloss           ┆ 3     │
    └────────────────────────┴───────┘



### One team, one player

Team and player ids come from ESPN. The Aces are 17 and Caitlin Clark is 4433403.


```python
wnba.espn_wnba_team_roster(team_id=17, season=SEASON).select(
    "athlete_id", "full_name", "jersey", "position_abbreviation", "display_height", "age"
).head()
```




    shape: (5, 6)
    ┌────────────┬────────────────┬────────┬───────────────────────┬────────────────┬─────┐
    │ athlete_id ┆ full_name      ┆ jersey ┆ position_abbreviation ┆ display_height ┆ age │
    │ ---        ┆ ---            ┆ ---    ┆ ---                   ┆ ---            ┆ --- │
    │ str        ┆ str            ┆ str    ┆ str                   ┆ str            ┆ i64 │
    ╞════════════╪════════════════╪════════╪═══════════════════════╪════════════════╪═════╡
    │ 4433633    ┆ Kierstan Bell  ┆ 1      ┆ F                     ┆ 6' 1"          ┆ 26  │
    │ 3916514    ┆ Kalani Brown   ┆ 20     ┆ C                     ┆ 6' 7"          ┆ 29  │
    │ 4281190    ┆ Dana Evans     ┆ 11     ┆ G                     ┆ 5' 6"          ┆ 28  │
    │ 2529122    ┆ Chelsea Gray   ┆ 12     ┆ G                     ┆ 5' 11"         ┆ 34  │
    │ 4609797    ┆ Ta'Niya Latson ┆ 5      ┆ G                     ┆ 5' 8"          ┆ 22  │
    └────────────┴────────────────┴────────┴───────────────────────┴────────────────┴─────┘




```python
wnba.espn_wnba_player_stats(athlete_id=4433403, season=SEASON).select(
    "full_name", "general_games_played", "offensive_avg_points", "offensive_avg_assists", "general_avg_rebounds"
)
```




    shape: (1, 5)
    ┌───────────────┬────────────────────┬────────────────────┬────────────────────┬───────────────────┐
    │ full_name     ┆ general_games_play ┆ offensive_avg_poin ┆ offensive_avg_assi ┆ general_avg_rebou │
    │ ---           ┆ ed                 ┆ ts                 ┆ sts                ┆ nds               │
    │ str           ┆ ---                ┆ ---                ┆ ---                ┆ ---               │
    │               ┆ f64                ┆ f64                ┆ f64                ┆ f64               │
    ╞═══════════════╪════════════════════╪════════════════════╪════════════════════╪═══════════════════╡
    │ Caitlin Clark ┆ 40.0               ┆ 22.275             ┆ 8.325              ┆ 3.95              │
    └───────────────┴────────────────────┴────────────────────┴────────────────────┴───────────────────┘



[`espn_wnba_injuries`](../wnba/reference/site/other.md#espn_wnba_injuries) lists who is hurt today. It only says something during
the season, and that is when you need the recipe below.

### The league's own stats

The [`wnba_stats_*`](../wnba/reference/wnba_stats.md) functions cover everything on stats.wnba.com, from tracking to lineups.
The site blocks cloud servers, so run them from your own computer, with `pip install "sportsdataverse[all]"`:

```python
wnba.wnba_stats_leaguedashplayerstats(season="2026")
```

## Recipe: your star is out. Who do you pick up?

**The brief:** your best player will miss a week or more. Fifteen points a game have to come from somewhere, and you can add
one of her teammates from the bench. The obvious choice is the top scorer among the reserves. Is there a better one?

### 1. Get the data

Twelve regular seasons of box scores, with each team's games numbered.


```python
SEASONS = list(range(2015, 2027))
KEYS = ["season", "team_id", "athlete_id"]

box = (
    wnba.load_wnba_player_boxscore(SEASONS)
    .filter((pl.col("season_type") == 2) & (pl.col("minutes") > 0))
    .select(
        *KEYS,
        "game_id",
        "game_date",
        "minutes",
        "points",
        team="team_short_display_name",
        player="athlete_display_name",
    )
)
games = (
    box.select("season", "team_id", "game_id", "game_date")
    .unique()
    .sort("game_date", "game_id")
    .with_columns(
        game=pl.int_range(1, pl.len() + 1).over("season", "team_id"),
        season_games=pl.len().over("season", "team_id"),
    )
    .filter(pl.col("season_games") > 20)
    .drop("game_date")
)
box = box.join(games, on=["season", "team_id", "game_id"]).sort("game")
len(box)
```




    51516



### 2. Find the absences

A star here is a player with at least ten games and 28 minutes a night so far. She counts as out when she misses at least
three games in a row.


```python
stars = (
    box.with_columns(
        played=pl.int_range(1, pl.len() + 1).over(KEYS),
        minutes_so_far=pl.col("minutes").cum_sum().over(KEYS),
        points_so_far=pl.col("points").cum_sum().over(KEYS),
        back=pl.col("game").shift(-1).over(KEYS).fill_null(pl.col("season_games") + 1),
    )
    .filter(
        (pl.col("played") >= 10)
        & (pl.col("minutes_so_far") >= 28 * pl.col("played"))
        & (pl.col("back") - pl.col("game") > 3)
    )
    .select(
        "season",
        "team_id",
        "back",
        star="player",
        star_id="athlete_id",
        last="game",
        star_points=pl.col("points_so_far") / pl.col("played"),
    )
)
print(f"{len(stars)} absences, {stars['star_points'].mean():.1f} points a game missing")
```

    100 absences, 15.1 points a game missing


### 3. Where do the points go?

For each teammate, take her average before the absence, the first game without the star, and the five games after that.
Teammates who had not played in the last few games are left out, because they were hurt too.


```python
ABSENCE = ["season", "team_id", "team", "star", "last", "athlete_id", "player"]
since = pl.col("game") - pl.col("last")
without = (since > 0) & (pl.col("game") < pl.col("back"))

teammates = (
    stars.join(box, on=["season", "team_id"])
    .filter(pl.col("athlete_id") != pl.col("star_id"))
    .group_by(ABSENCE)
    .agg(
        games=(since <= 0).sum(),
        latest=since.filter(since <= 0).max(),
        minutes=pl.col("minutes").filter(since <= 0).mean(),
        points=pl.col("points").filter(since <= 0).mean(),
        first_minutes=pl.col("minutes").filter(without & (since == 1)).sum(),
        next_points=pl.col("points").filter(without & since.is_between(2, 6)).mean().fill_null(0),
    )
    .filter((pl.col("games") >= 5) & (pl.col("latest") >= -3))
    .with_columns(role=pl.when(pl.col("minutes") >= 22).then(pl.lit("Regulars")).otherwise(pl.lit("Reserves")))
)
teammates.group_by("role").agg(
    extra_points_per_absence=((pl.col("next_points") - pl.col("points")).sum() / len(stars)).round(1)
)
```




    shape: (2, 2)
    ┌──────────┬──────────────────────────┐
    │ role     ┆ extra_points_per_absence │
    │ ---      ┆ ---                      │
    │ str      ┆ f64                      │
    ╞══════════╪══════════════════════════╡
    │ Regulars ┆ -0.4                     │
    │ Reserves ┆ 5.4                      │
    └──────────┴──────────────────────────┘



The regulars add almost nothing between them, because they were already playing as much as they can. The points come from the
bench.

### 4. Which reserve?

Two ways to rank them. The obvious one is what each has scored so far. The other waits one game to see who the coach turns to,
then assumes she keeps those minutes and scores at her usual rate.


```python
reserves = teammates.filter(pl.col("role") == "Reserves").with_columns(
    projected=pl.col("first_minutes") * pl.col("points") / pl.col("minutes")
)
reserves.group_by(
    seasons=pl.when(pl.col("season") <= 2020).then(pl.lit("2015 to 2020")).otherwise(pl.lit("2021 to 2026"))
).agg(
    reserves=pl.len(),
    points_so_far=pl.corr("points", "next_points").round(2),
    after_one_game=pl.corr("projected", "next_points").round(2),
).sort("seasons")
```




    shape: (2, 4)
    ┌──────────────┬──────────┬───────────────┬────────────────┐
    │ seasons      ┆ reserves ┆ points_so_far ┆ after_one_game │
    │ ---          ┆ ---      ┆ ---           ┆ ---            │
    │ str          ┆ u32      ┆ f64           ┆ f64            │
    ╞══════════════╪══════════╪═══════════════╪════════════════╡
    │ 2015 to 2020 ┆ 203      ┆ 0.52          ┆ 0.61           │
    │ 2021 to 2026 ┆ 343      ┆ 0.41          ┆ 0.59           │
    └──────────────┴──────────┴───────────────┴────────────────┘



These numbers say how well each ranking lines up with the next five games, where 1 is perfect. Waiting one game is better in
both halves.

### 5. The chart

Sort the reserves by their projection after one game, and count how often they went on to average ten points or more.


```python
STEPS = [0, 3, 6, 9, 12]
NAMES = ["Under 3", "3 to 6", "6 to 9", "9 to 12", "12 or more"]

hits = (
    reserves.group_by(step=(pl.col("projected") // 3 * 3).clip(0, 12).cast(pl.Int64))
    .agg(reserves=pl.len(), next_points=pl.col("next_points").mean().round(1), hit=(pl.col("next_points") >= 10).mean())
    .sort("step")
)
hits.with_columns(hit=(100 * pl.col("hit")).round())
```




    shape: (5, 4)
    ┌──────┬──────────┬─────────────┬──────┐
    │ step ┆ reserves ┆ next_points ┆ hit  │
    │ ---  ┆ ---      ┆ ---         ┆ ---  │
    │ i64  ┆ u32      ┆ f64         ┆ f64  │
    ╞══════╪══════════╪═════════════╪══════╡
    │ 0    ┆ 223      ┆ 2.7         ┆ 2.0  │
    │ 3    ┆ 143      ┆ 5.6         ┆ 12.0 │
    │ 6    ┆ 105      ┆ 7.2         ┆ 17.0 │
    │ 9    ┆ 48       ┆ 7.9         ┆ 38.0 │
    │ 12   ┆ 27       ┆ 10.7        ┆ 52.0 │
    └──────┴──────────┴─────────────┴──────┘




```python
fig, ax = plt.subplots(figsize=(8, 4.5))
colors = ["#b8c0c8" if step < 9 else "#d1495b" for step in STEPS]
ax.bar(NAMES, 100 * hits["hit"], color=colors)
for x, (share, count) in enumerate(hits.select("hit", "reserves").iter_rows()):
    ax.text(x, 100 * share + 1, f"{share:.0%} of {count}", ha="center")
ax.set_xlabel("Projected points: minutes in the first game without the star, at her usual scoring rate")
ax.set_ylabel("Averaged 10+ in the next five (%)")
ax.set_title("Only pick up a reserve who projects to nine points or more", loc="left")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](08_wnba_intro_files/08_wnba_intro_37_0.png)



And the reserves who cleared that bar most easily this year:


```python
reserves.filter((pl.col("season") == SEASON) & (pl.col("projected") >= 9)).select(
    "team", "star", "player", pl.col("points", "projected", "next_points").round(1)
).sort("projected", descending=True).head(8)
```




    shape: (8, 6)
    ┌───────┬──────────────────┬───────────────────┬────────┬───────────┬─────────────┐
    │ team  ┆ star             ┆ player            ┆ points ┆ projected ┆ next_points │
    │ ---   ┆ ---              ┆ ---               ┆ ---    ┆ ---       ┆ ---         │
    │ str   ┆ str              ┆ str               ┆ f64    ┆ f64       ┆ f64         │
    ╞═══════╪══════════════════╪═══════════════════╪════════╪═══════════╪═════════════╡
    │ Aces  ┆ A'ja Wilson      ┆ Chennedy Carter   ┆ 14.1   ┆ 20.1      ┆ 2.0         │
    │ Tempo ┆ Brittney Sykes   ┆ Isabelle Harrison ┆ 11.0   ┆ 16.0      ┆ 15.8        │
    │ Sky   ┆ Natasha Cloud    ┆ Sydney Taylor     ┆ 13.8   ┆ 15.6      ┆ 17.0        │
    │ Sky   ┆ Skylar Diggins   ┆ Sydney Taylor     ┆ 12.2   ┆ 15.5      ┆ 17.8        │
    │ Wings ┆ Azzi Fudd        ┆ Aziaha James      ┆ 5.5    ┆ 13.7      ┆ 10.5        │
    │ Tempo ┆ Brittney Sykes   ┆ Kia Nurse         ┆ 5.0    ┆ 11.8      ┆ 4.8         │
    │ Fire  ┆ Bridget Carleton ┆ Jordan Harrison   ┆ 5.2    ┆ 11.8      ┆ 2.0         │
    │ Tempo ┆ Marina Mabrey    ┆ Aneesah Morrow    ┆ 10.4   ┆ 11.2      ┆ 0.0         │
    └───────┴──────────────────┴───────────────────┴────────┴───────────┴─────────────┘



**The answer:** wait one game. Then take the reserve whose minutes in it, at her usual scoring rate, come to nine points or
more, and leave the spot alone if nobody gets there. Reserves above that line went on to average ten points 43% of the time.
Below it, 9% did. And don't trade for one of the other regulars because "someone has to score": between them, they gained
nothing.

It is still less than a coin flip, for two reasons you can check before you add anyone. Coaches change their minds after one
game, and reserves get hurt too. The 0.0 for Aneesah Morrow is seven scoreless minutes in the next game, and then she was out as well.

To use it during a season, set `SEASONS` to the current one, take tonight's absences from
[`espn_wnba_injuries`](../wnba/reference/site/other.md#espn_wnba_injuries), and read `projected` the morning after.

## Where to next

- The [women's college basketball tour](05_wbb_intro.md) covers the players before they arrive, and the
  [NBA tour](04_nba_intro.md) has the same kind of data for the men.
- Every WNBA function: [release files](../wnba/reference/loaders.md), [ESPN](../wnba/reference/site.md),
  [more from ESPN](../wnba/reference/additional.md) and [stats.wnba.com](../wnba/reference/wnba_stats.md).
- In R, use [wehoop](https://wehoop.sportsdataverse.org).

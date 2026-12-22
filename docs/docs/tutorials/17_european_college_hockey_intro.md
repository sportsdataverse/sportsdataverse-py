---
title: European & college hockey tutorial
description: "Four European leagues from their own sites, and both NCAA hockey seasons from ESPN: results, standings, play-by-play and shot locations. No key needed."
sidebar_label: European & college hockey
sidebar_position: 17
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/17_european_college_hockey_intro.ipynb
---

# 🏒 European and college hockey

> This page is the executed notebook [`17_european_college_hockey_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/17_european_college_hockey_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/17_european_college_hockey_intro.ipynb) to run it yourself.

Four European leagues from their own sites, and both NCAA hockey seasons from ESPN: results, standings, play-by-play and shot
locations. No key needed. The season is always the year it ends, so 2026 is 2025-26.

The page ends with a [recipe](#recipe-should-the-board-fire-the-coach): a losing team, an angry board, and one number that says
whether to wait.

## Setup

```sh
pip install "sportsdataverse[sdvplot]" matplotlib
```

| You want | Use |
|---|---|
| Sweden (SHL): games, plays, player stats | [`shl_schedule`](../shl/reference/shl/other.md#shl_schedule), [`shl_pbp`](../shl/reference/shl/other.md#shl_pbp), [`shl_stats_info`](../shl/reference/shl/other-2.md#shl_stats_info) |
| Finland (Liiga): table, games with expected goals, shots | [`liiga_standings`](../liiga/reference/liiga/other.md#liiga_standings), [`liiga_games`](../liiga/reference/liiga/other.md#liiga_games), [`liiga_shotmap`](../liiga/reference/liiga/other.md#liiga_shotmap) |
| Germany (DEL): table, games, shots | [`del_standings`](../del/reference/del_esports.md#del_standings), [`del_schedule`](../del/reference/del_esports.md#del_schedule), [`del_shots`](../del/reference/del_esports.md#del_shots) |
| Russia (KHL): table | [`khl_standings`](../khl/reference/khl_rest.md#khl_standings) |
| NCAA men | [`espn_mch_standings`](../mch/reference/site/other.md#espn_mch_standings), [`espn_mch_scoreboard`](../mch/reference/site/other.md#espn_mch_scoreboard) |
| NCAA women | [`espn_wch_scoreboard`](../wch/reference/site/other.md#espn_wch_scoreboard) |

Each league is its own module. Germany's is `del_`, because `del` is a word Python keeps for itself. Requests to one league are
spaced at least a second apart.


```python
import matplotlib.pyplot as plt
import polars as pl
import sdvplot
from sportsdataverse.hockey import del_, khl, liiga, mch, shl, wch

SEASON = 2026
```

## Sweden: SHL

The schedule has every game, with an id called `game_uuid`:


```python
games = shl.shl_schedule(SEASON).filter(pl.col("state") == "post-game")
games.select(
    pl.col("start_date_time").str.slice(0, 10).alias("date"),
    home="home_team_code",
    home_score="home_team_score",
    away="away_team_code",
    away_score="away_team_score",
    venue="venue_name",
).tail()
```




    shape: (5, 6)
    ┌────────────┬──────┬────────────┬──────┬────────────┬───────────────────┐
    │ date       ┆ home ┆ home_score ┆ away ┆ away_score ┆ venue             │
    │ ---        ┆ ---  ┆ ---        ┆ ---  ┆ ---        ┆ ---               │
    │ str        ┆ str  ┆ i64        ┆ str  ┆ i64        ┆ str               │
    ╞════════════╪══════╪════════════╪══════╪════════════╪═══════════════════╡
    │ 2026-03-14 ┆ TIK  ┆ 1          ┆ VLH  ┆ 3          ┆ SCA Arena         │
    │ 2026-03-14 ┆ LHC  ┆ 3          ┆ OHK  ┆ 2          ┆ Saab Arena        │
    │ 2026-03-14 ┆ DIF  ┆ 2          ┆ SAIK ┆ 3          ┆ Hovet             │
    │ 2026-03-14 ┆ BIF  ┆ 3          ┆ HV71 ┆ 4          ┆ Monitor ERP Arena │
    │ 2026-03-14 ┆ FHC  ┆ 4          ┆ MIF  ┆ 1          ┆ Scandinavium      │
    └────────────┴──────┴────────────┴──────┴────────────┴───────────────────┘



That id opens the play-by-play. Here are the goals of the last game on the list, with who set them up. `goal_status` says whether
it came on a power play (PP), short-handed (SH) or at even strength (EQ):


```python
plays = shl.shl_pbp(games["game_uuid"][-1])
plays.filter(pl.col("type") == "goal").sort("period", "time").select(
    "period",
    "time",
    team="event_team_code",
    scorer="player_family_name",
    assist="assist1_family_name",
    status="goal_status",
    home="home_goals",
    away="away_goals",
)
```




    shape: (5, 8)
    ┌────────┬───────┬──────┬─────────────┬────────────┬────────┬──────┬──────┐
    │ period ┆ time  ┆ team ┆ scorer      ┆ assist     ┆ status ┆ home ┆ away │
    │ ---    ┆ ---   ┆ ---  ┆ ---         ┆ ---        ┆ ---    ┆ ---  ┆ ---  │
    │ i64    ┆ str   ┆ str  ┆ str         ┆ str        ┆ str    ┆ i64  ┆ i64  │
    ╞════════╪═══════╪══════╪═════════════╪════════════╪════════╪══════╪══════╡
    │ 1      ┆ 16:18 ┆ FHC  ┆ Innala      ┆ Tömmernes  ┆ EQ     ┆ 1    ┆ 0    │
    │ 1      ┆ 17:39 ┆ FHC  ┆ Friberg     ┆ Egli       ┆ EQ     ┆ 2    ┆ 0    │
    │ 2      ┆ 07:14 ┆ MIF  ┆ Persson     ┆ Salo       ┆ PP1    ┆ 2    ┆ 1    │
    │ 3      ┆ 13:53 ┆ FHC  ┆ Johannesson ┆ Cederqvist ┆ EQ     ┆ 3    ┆ 1    │
    │ 3      ┆ 16:34 ┆ FHC  ┆ Peterson    ┆ Born       ┆ EQ     ┆ 4    ┆ 1    │
    └────────┴───────┴──────┴─────────────┴────────────┴────────┴──────┴──────┘



`shl_stats_info` opens the league's own stats pages, back to 1975-76. Name the page you want, here the skaters' summary:


```python
shl.shl_stats_info("players_summary", SEASON).select(
    "rank",
    player="info_full_name",
    team="info_team_code",
    games="gp",
    goals="g",
    assists="a",
    points="tp",
    ice_time="toi_gp",
).head()
```




    shape: (5, 8)
    ┌──────┬──────────────────┬──────┬───────┬───────┬─────────┬────────┬──────────┐
    │ rank ┆ player           ┆ team ┆ games ┆ goals ┆ assists ┆ points ┆ ice_time │
    │ ---  ┆ ---              ┆ ---  ┆ ---   ┆ ---   ┆ ---     ┆ ---    ┆ ---      │
    │ i64  ┆ str              ┆ str  ┆ f64   ┆ f64   ┆ f64     ┆ f64    ┆ str      │
    ╞══════╪══════════════════╪══════╪═══════╪═══════╪═════════╪════════╪══════════╡
    │ 1    ┆ Oscar Lindberg   ┆ SKE  ┆ 52.0  ┆ 30.0  ┆ 37.0    ┆ 67.0   ┆ 19:02    │
    │ 2    ┆ Rickard Hugg     ┆ SKE  ┆ 52.0  ┆ 20.0  ┆ 36.0    ┆ 56.0   ┆ 19:04    │
    │ 3    ┆ Jonathan Dahlén  ┆ TIK  ┆ 50.0  ┆ 30.0  ┆ 25.0    ┆ 55.0   ┆ 18:11    │
    │ 4    ┆ Patrik Karlkvist ┆ ÖRE  ┆ 52.0  ┆ 15.0  ┆ 35.0    ┆ 50.0   ┆ 18:11    │
    │ 5    ┆ Lucas Elvenes    ┆ VLH  ┆ 51.0  ┆ 12.0  ┆ 38.0    ┆ 50.0   ┆ 18:43    │
    └──────┴──────────────────┴──────┴───────┴───────┴─────────┴────────┴──────────┘



## Finland: Liiga

`liiga_standings` stacks the regular season, the playoffs and the preseason, so pick one with `tournament`:


```python
table = liiga.liiga_standings(season=SEASON).filter(pl.col("tournament") == "runkosarja")
table.select("ranking", "team_name", "games", "wins", "losses", "points", "goals", "goals_against").sort(
    "ranking"
).head(8)
```




    shape: (8, 8)
    ┌─────────┬───────────┬───────┬──────┬────────┬────────┬───────┬───────────────┐
    │ ranking ┆ team_name ┆ games ┆ wins ┆ losses ┆ points ┆ goals ┆ goals_against │
    │ ---     ┆ ---       ┆ ---   ┆ ---  ┆ ---    ┆ ---    ┆ ---   ┆ ---           │
    │ i64     ┆ str       ┆ i64   ┆ i64  ┆ i64    ┆ i64    ┆ i64   ┆ i64           │
    ╞═════════╪═══════════╪═══════╪══════╪════════╪════════╪═══════╪═══════════════╡
    │ 1       ┆ Tappara   ┆ 60    ┆ 35   ┆ 16     ┆ 117    ┆ 226   ┆ 149           │
    │ 2       ┆ KooKoo    ┆ 60    ┆ 33   ┆ 18     ┆ 115    ┆ 217   ┆ 155           │
    │ 3       ┆ SaiPa     ┆ 60    ┆ 31   ┆ 16     ┆ 112    ┆ 204   ┆ 162           │
    │ 4       ┆ Ilves     ┆ 60    ┆ 29   ┆ 19     ┆ 107    ┆ 186   ┆ 152           │
    │ 5       ┆ Lukko     ┆ 60    ┆ 28   ┆ 19     ┆ 106    ┆ 185   ┆ 157           │
    │ 6       ┆ JYP       ┆ 60    ┆ 26   ┆ 17     ┆ 106    ┆ 202   ┆ 180           │
    │ 7       ┆ KalPa     ┆ 60    ┆ 28   ┆ 19     ┆ 104    ┆ 185   ┆ 179           │
    │ 8       ┆ Ässät     ┆ 60    ┆ 26   ┆ 24     ┆ 94     ┆ 170   ┆ 165           │
    └─────────┴───────────┴───────┴──────┴────────┴────────┴───────┴───────────────┘



`runkosarja` is Finnish for regular season. Games carry expected goals (xG) for both teams: how many goals an average team would
score from the same shots. The games where the shots and the score disagreed most:


```python
season = liiga.liiga_games(season=SEASON, tournament="runkosarja").filter(pl.col("ended") == True)
gap = (pl.col("home_goals") - pl.col("home_expected_goals")) - (pl.col("away_goals") - pl.col("away_expected_goals"))
season.sort(gap.abs(), descending=True).select(
    pl.col("start").str.slice(0, 10).alias("date"),
    home="home_name",
    goals="home_goals",
    xg="home_expected_goals",
    away="away_name",
    away_goals="away_goals",
    away_xg="away_expected_goals",
).head()
```




    shape: (5, 7)
    ┌────────────┬─────────┬───────┬──────┬─────────┬────────────┬─────────┐
    │ date       ┆ home    ┆ goals ┆ xg   ┆ away    ┆ away_goals ┆ away_xg │
    │ ---        ┆ ---     ┆ ---   ┆ ---  ┆ ---     ┆ ---        ┆ ---     │
    │ str        ┆ str     ┆ i64   ┆ f64  ┆ str     ┆ i64        ┆ f64     │
    ╞════════════╪═════════╪═══════╪══════╪═════════╪════════════╪═════════╡
    │ 2025-12-27 ┆ K-Espoo ┆ 8     ┆ 3.2  ┆ TPS     ┆ 1          ┆ 3.71    │
    │ 2025-09-26 ┆ Kärpät  ┆ 3     ┆ 4.74 ┆ KooKoo  ┆ 6          ┆ 1.28    │
    │ 2026-01-09 ┆ KooKoo  ┆ 6     ┆ 1.94 ┆ JYP     ┆ 1          ┆ 3.37    │
    │ 2026-02-27 ┆ KalPa   ┆ 1     ┆ 1.26 ┆ Tappara ┆ 10         ┆ 4.26    │
    │ 2026-02-13 ┆ KooKoo  ┆ 7     ┆ 2.99 ┆ HPK     ┆ 3          ┆ 4.59    │
    └────────────┴─────────┴───────┴──────┴─────────┴────────────┴─────────┘



And the shots of the wildest one, added up by team:


```python
wild = season.sort(gap.abs(), descending=True).row(0, named=True)
shots = liiga.liiga_shotmap(SEASON, wild["game_id"])
names = {wild["home_team_id"]: wild["home_name"], wild["away_team_id"]: wild["away_name"]}
shots.group_by(team=pl.col("shooting_team_id").replace_strict(names, default="?")).agg(
    attempts=pl.len(),
    expected_goals=pl.col("xg").sum().round(2),
    best_chance=pl.col("xg").max().round(2),
).sort("team")
```




    shape: (2, 4)
    ┌─────────┬──────────┬────────────────┬─────────────┐
    │ team    ┆ attempts ┆ expected_goals ┆ best_chance │
    │ ---     ┆ ---      ┆ ---            ┆ ---         │
    │ str     ┆ u32      ┆ f64            ┆ f64         │
    ╞═════════╪══════════╪════════════════╪═════════════╡
    │ K-Espoo ┆ 40       ┆ 3.21           ┆ 0.36        │
    │ TPS     ┆ 58       ┆ 3.74           ┆ 0.31        │
    └─────────┴──────────┴────────────────┴─────────────┘



## Germany: DEL


```python
del_.del_standings(SEASON).select("position", "name", "games", "wins", "wins_ot", "losses_ot", "losses", "points").sort(
    "position"
).head(8)
```




    shape: (8, 8)
    ┌──────────┬──────────────────────┬───────┬──────┬─────────┬───────────┬────────┬────────┐
    │ position ┆ name                 ┆ games ┆ wins ┆ wins_ot ┆ losses_ot ┆ losses ┆ points │
    │ ---      ┆ ---                  ┆ ---   ┆ ---  ┆ ---     ┆ ---       ┆ ---    ┆ ---    │
    │ i64      ┆ str                  ┆ i64   ┆ i64  ┆ i64     ┆ i64       ┆ i64    ┆ i64    │
    ╞══════════╪══════════════════════╪═══════╪══════╪═════════╪═══════════╪════════╪════════╡
    │ 1        ┆ Kölner Haie          ┆ 52    ┆ 36   ┆ 3       ┆ 2         ┆ 11     ┆ 116    │
    │ 2        ┆ Adler Mannheim       ┆ 52    ┆ 29   ┆ 6       ┆ 4         ┆ 13     ┆ 103    │
    │ 3        ┆ Straubing Tigers     ┆ 52    ┆ 32   ┆ 2       ┆ 1         ┆ 17     ┆ 101    │
    │ 4        ┆ EHC Red Bull München ┆ 52    ┆ 29   ┆ 5       ┆ 3         ┆ 15     ┆ 100    │
    │ 5        ┆ ERC Ingolstadt       ┆ 52    ┆ 28   ┆ 5       ┆ 0         ┆ 19     ┆ 94     │
    │ 6        ┆ Eisbären Berlin      ┆ 52    ┆ 23   ┆ 6       ┆ 4         ┆ 19     ┆ 85     │
    │ 7        ┆ Pinguins Bremerhaven ┆ 52    ┆ 24   ┆ 4       ┆ 3         ┆ 21     ┆ 83     │
    │ 8        ┆ Grizzlys Wolfsburg   ┆ 52    ┆ 20   ┆ 3       ┆ 7         ┆ 22     ┆ 73     │
    └──────────┴──────────────────────┴───────┴──────┴─────────┴───────────┴────────┴────────┘



Every shot has a place on the ice, in the league's own units: both directions run from about -100 to 100, whatever the size of
the rink. The home team's shots are blue and the visitors' orange, and the goals have a ring:


```python
schedule = del_.del_schedule(SEASON).drop_nulls("final_score_home")
match = schedule.row(-1, named=True)
shots = del_.del_shots(match["match_id"])

fig, ax = plt.subplots(figsize=(8, 4.5))
for side, name, color in [("home", match["home_name"], "#1f6fb2"), ("visitor", match["guest_name"], "#e07b1a")]:
    dots = shots.filter(pl.col("team_side") == side)
    ax.scatter(dots["coordinate_x"], dots["coordinate_y"], s=26, alpha=0.6, color=color, label=name)
goals = shots.filter(pl.col("is_goal") == True)
ax.scatter(
    goals["coordinate_x"],
    goals["coordinate_y"],
    s=150,
    facecolors="none",
    edgecolors="black",
    linewidths=1.5,
    label="goal",
)
ax.axvline(0, color="#c8102e", linewidth=1)
ax.set(xlim=(-105, 105), ylim=(-105, 105), xticks=[], yticks=[])
ax.legend(loc="upper center", bbox_to_anchor=(0.5, 0), ncol=3, frameon=False)
score = f"{match['home_name']} {match['final_score_home']}, {match['guest_name']} {match['final_score_guest']}"
ax.set_title(f"{score}\n{match['start_date'][:10]}", loc="left")
plt.show()
```



![png](17_european_college_hockey_intro_files/17_european_college_hockey_intro_18_0.png)



## Russia: KHL

`khl_standings` stacks the whole league, the two conferences and the four divisions, tagged by `table`. Club names come in
Russian, as on the site:


```python
khl.khl_standings(season=SEASON).filter(pl.col("table") == "league").select(
    "rank", "name", "gp", "w", "l", "pts", "goals_for", "goals_against"
).head(8)
```




    shape: (8, 8)
    ┌──────┬──────────────┬─────┬─────┬─────┬─────┬───────────┬───────────────┐
    │ rank ┆ name         ┆ gp  ┆ w   ┆ l   ┆ pts ┆ goals_for ┆ goals_against │
    │ ---  ┆ ---          ┆ --- ┆ --- ┆ --- ┆ --- ┆ ---       ┆ ---           │
    │ i64  ┆ str          ┆ i64 ┆ i64 ┆ i64 ┆ i64 ┆ i64       ┆ i64           │
    ╞══════╪══════════════╪═════╪═════╪═════╪═════╪═══════════╪═══════════════╡
    │ 1    ┆ Металлург Мг ┆ 68  ┆ 37  ┆ 12  ┆ 105 ┆ 252       ┆ 184           │
    │ 2    ┆ Авангард     ┆ 68  ┆ 36  ┆ 16  ┆ 99  ┆ 228       ┆ 159           │
    │ 3    ┆ Локомотив    ┆ 68  ┆ 34  ┆ 16  ┆ 98  ┆ 185       ┆ 135           │
    │ 4    ┆ Ак Барс      ┆ 68  ┆ 38  ┆ 17  ┆ 94  ┆ 212       ┆ 169           │
    │ 5    ┆ Динамо Мн    ┆ 68  ┆ 33  ┆ 19  ┆ 88  ┆ 247       ┆ 173           │
    │ 6    ┆ Северсталь   ┆ 68  ┆ 29  ┆ 22  ┆ 86  ┆ 197       ┆ 185           │
    │ 7    ┆ ЦСКА         ┆ 68  ┆ 33  ┆ 22  ┆ 84  ┆ 162       ┆ 144           │
    │ 8    ┆ Автомобилист ┆ 68  ┆ 32  ┆ 24  ┆ 84  ┆ 206       ┆ 164           │
    └──────┴──────────────┴─────┴─────┴─────┴─────┴───────────┴───────────────┘



## College hockey

Men's and women's NCAA hockey use the same ESPN functions as the big leagues. The men's teams with the most wins, in their own
colors from [sdvplot](https://sdvplot.sportsdataverse.org):


```python
top = mch.espn_mch_standings(season=SEASON).sort("wins", "win_percent", descending=True).head(12).reverse()
colors = [color or "#8a949e" for color in sdvplot.team_colors("ncaa_mhockey", [str(team) for team in top["team_id"]])]
fig, ax = plt.subplots(figsize=(8, 5))
bars = ax.barh(top["team_display_name"], top["wins"], color=colors)
ax.bar_label(bars, fmt="%d", padding=3)
ax.set_xticks([])
ax.set_title("Most wins, NCAA men's hockey, 2025-26", loc="left")
ax.spines[["top", "right", "bottom"]].set_visible(False)
plt.show()
```



![png](17_european_college_hockey_intro_files/17_european_college_hockey_intro_22_0.png)



A scoreboard takes one day at a time. The two national championship games of 2026:


```python
columns = ["short_name", "home_display_name", "home_score", "away_display_name", "away_score"]
pl.concat(
    [
        mch.espn_mch_scoreboard(dates="20260411").select("date", *columns),
        wch.espn_wch_scoreboard(dates="20260322").select("date", *columns),
    ]
)
```




    shape: (2, 6)
    ┌───────────────────┬────────────┬───────────────────┬────────────┬───────────────────┬────────────┐
    │ date              ┆ short_name ┆ home_display_name ┆ home_score ┆ away_display_name ┆ away_score │
    │ ---               ┆ ---        ┆ ---               ┆ ---        ┆ ---               ┆ ---        │
    │ str               ┆ str        ┆ str               ┆ str        ┆ str               ┆ str        │
    ╞═══════════════════╪════════════╪═══════════════════╪════════════╪═══════════════════╪════════════╡
    │ 2026-04-11T21:30Z ┆ WISC @ DEN ┆ Denver Pioneers   ┆ 2          ┆ Wisconsin Badgers ┆ 1          │
    │ 2026-03-22T20:00Z ┆ WIS @ OSU  ┆ Ohio State        ┆ 2          ┆ Wisconsin Badgers ┆ 3          │
    │                   ┆            ┆ Buckeyes          ┆            ┆                   ┆            │
    └───────────────────┴────────────┴───────────────────┴────────────┴───────────────────┴────────────┘



## Recipe: should the board fire the coach?

**The brief:** the season is half over and your team has been outscored. The board wants a new coach. You have one question to
answer first: is this a bad team, or a decent one the puck hasn't bounced for? A bad team needs a change. An unlucky one needs
patience.

### 1. Get the data

Liiga has published expected goals for every game since 2020-21. That is six finished seasons to learn from.


```python
seasons = pl.concat(
    [liiga.liiga_games(season=year, tournament="runkosarja") for year in range(2021, 2027)], how="diagonal_relaxed"
).filter(pl.col("ended") == True)
print(len(seasons), "games")
```

    2732 games


### 2. Split every season in two

For each team, take the first half of its games and the second. In each half, work out two numbers:

- **share of goals:** of all the goals in its games, how many were the team's own
- **share of chances:** the same with expected goals

Above 50% is winning, below is losing.


```python
def team_games(games):
    sides = [
        games.select(
            "season",
            "start",
            team_id=f"{us}_team_id",
            team=f"{us}_name",
            scored=f"{us}_goals",
            allowed=f"{them}_goals",
            xg=f"{us}_expected_goals",
            xg_against=f"{them}_expected_goals",
        )
        for us, them in [("home", "away"), ("away", "home")]
    ]
    return pl.concat(sides).sort("season", "team_id", "start")


def summary(rows):
    return rows.group_by("season", "team_id").agg(
        team=pl.col("team").last(),
        goals=100 * pl.col("scored").sum() / (pl.col("scored") + pl.col("allowed")).sum(),
        chances=100 * pl.col("xg").sum() / (pl.col("xg") + pl.col("xg_against")).sum(),
        wins=100 * (pl.col("scored") > pl.col("allowed")).mean(),
    )


played = team_games(seasons).with_columns(
    second_half=pl.int_range(pl.len()).over("season", "team_id") >= pl.len().over("season", "team_id") // 2
)
halves = summary(played.filter(~pl.col("second_half"))).join(
    summary(played.filter(pl.col("second_half"))).drop("team"), on=["season", "team_id"], suffix="_later"
)
print(len(halves), "teams")
```

    92 teams


### 3. Which number knows the future?

Both are measured at the halfway point. Compare each with what the team did afterwards. A correlation of 1 would be a perfect
forecast, 0 a useless one:


```python
halves.select(
    pl.corr("goals", "wins_later").round(2).alias("share of goals"),
    pl.corr("chances", "wins_later").round(2).alias("share of chances"),
).unpivot(variable_name="known_at_halfway", value_name="correlation_with_wins_later")
```




    shape: (2, 2)
    ┌──────────────────┬─────────────────────────────┐
    │ known_at_halfway ┆ correlation_with_wins_later │
    │ ---              ┆ ---                         │
    │ str              ┆ f64                         │
    ╞══════════════════╪═════════════════════════════╡
    │ share of goals   ┆ 0.56                        │
    │ share of chances ┆ 0.67                        │
    └──────────────────┴─────────────────────────────┘




```python
halves.group_by("season").agg(
    goals=pl.corr("goals", "wins_later").round(2), chances=pl.corr("chances", "wins_later").round(2)
).sort("season")
```




    shape: (6, 3)
    ┌────────┬───────┬─────────┐
    │ season ┆ goals ┆ chances │
    │ ---    ┆ ---   ┆ ---     │
    │ i64    ┆ f64   ┆ f64     │
    ╞════════╪═══════╪═════════╡
    │ 2021   ┆ 0.69  ┆ 0.86    │
    │ 2022   ┆ 0.58  ┆ 0.7     │
    │ 2023   ┆ 0.66  ┆ 0.62    │
    │ 2024   ┆ 0.54  ┆ 0.62    │
    │ 2025   ┆ 0.3   ┆ 0.54    │
    │ 2026   ┆ 0.55  ┆ 0.62    │
    └────────┴───────┴─────────┘



Chances are the better guide to the rest of the season. That is the whole trick: the goals are what happened, and the chances
are closer to how the team plays.

### 4. Bad or unlucky?

Take every team that was clearly losing at halfway, with under 48% of the goals. Call it unlucky if it still had at least half of
the chances, and bad if it didn't.


```python
losing = halves.filter(pl.col("goals") < 48).with_columns(
    verdict=pl.when(pl.col("chances") >= 50).then(pl.lit("unlucky")).otherwise(pl.lit("bad"))
)
losing.group_by("verdict").agg(
    teams=pl.len(),
    wins_first_half=pl.col("wins").mean().round(0),
    wins_second_half=pl.col("wins_later").mean().round(0),
    outscored_opponents_later=(pl.col("goals_later") >= 50).sum(),
).sort("verdict")
```




    shape: (2, 5)
    ┌─────────┬───────┬─────────────────┬──────────────────┬───────────────────────────┐
    │ verdict ┆ teams ┆ wins_first_half ┆ wins_second_half ┆ outscored_opponents_later │
    │ ---     ┆ ---   ┆ ---             ┆ ---              ┆ ---                       │
    │ str     ┆ u32   ┆ f64             ┆ f64              ┆ u32                       │
    ╞═════════╪═══════╪═════════════════╪══════════════════╪═══════════════════════════╡
    │ bad     ┆ 30    ┆ 38.0            ┆ 37.0             ┆ 5                         │
    │ unlucky ┆ 6     ┆ 37.0            ┆ 58.0             ┆ 4                         │
    └─────────┴───────┴─────────────────┴──────────────────┴───────────────────────────┘



The two groups had the same record at halfway. From there the bad teams stayed where they were, and the unlucky ones won more
than half of their games. The six of them:


```python
unlucky = losing.filter(pl.col("verdict") == "unlucky").sort("season")
unlucky.select("season", "team", pl.col("goals", "chances", "wins", "wins_later").round(0))
```




    shape: (6, 6)
    ┌────────┬──────────┬───────┬─────────┬──────┬────────────┐
    │ season ┆ team     ┆ goals ┆ chances ┆ wins ┆ wins_later │
    │ ---    ┆ ---      ┆ ---   ┆ ---     ┆ ---  ┆ ---        │
    │ i64    ┆ str      ┆ f64   ┆ f64     ┆ f64  ┆ f64        │
    ╞════════╪══════════╪═══════╪═════════╪══════╪════════════╡
    │ 2021   ┆ HPK      ┆ 38.0  ┆ 51.0    ┆ 18.0 ┆ 59.0       │
    │ 2022   ┆ KalPa    ┆ 47.0  ┆ 56.0    ┆ 40.0 ┆ 53.0       │
    │ 2023   ┆ HIFK     ┆ 44.0  ┆ 54.0    ┆ 43.0 ┆ 63.0       │
    │ 2024   ┆ Sport    ┆ 48.0  ┆ 51.0    ┆ 40.0 ┆ 47.0       │
    │ 2024   ┆ Pelicans ┆ 46.0  ┆ 50.0    ┆ 43.0 ┆ 73.0       │
    │ 2025   ┆ TPS      ┆ 47.0  ┆ 52.0    ┆ 40.0 ┆ 50.0       │
    └────────┴──────────┴───────┴─────────┴──────┴────────────┘



### 5. The chart


```python
fig, ax = plt.subplots(figsize=(7.5, 5))
for verdict, color, width in [("bad", "#c3cad1", 1), ("unlucky", "#1b7f4b", 2.4)]:
    for row in losing.filter(pl.col("verdict") == verdict).iter_rows(named=True):
        ax.plot([0, 1], [row["wins"], row["wins_later"]], color=color, linewidth=width, marker="o", markersize=4)
for row in unlucky.iter_rows(named=True):
    ax.text(1.03, row["wins_later"], f"{row['team']} {row['season']}", color="#1b7f4b", va="center")
ax.text(-0.03, 31, "30 bad teams", color="#7a858f", ha="right", va="center")
ax.set_xlim(-0.35, 1.45)
ax.set_xticks([0, 1], ["first half", "second half"])
ax.set_yticks([0, 25, 50, 75], ["0%", "25%", "50%", "75%"])
ax.set_title(
    "Losing teams that had the chances came back\nShare of games won, Liiga 2021 to 2026", loc="left", weight="bold"
)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](17_european_college_hockey_intro_files/17_european_college_hockey_intro_37_0.png)



### 6. This season


```python
now = liiga.liiga_games(season=2027, tournament="runkosarja").filter(pl.col("ended") == True)
summary(team_games(now)).sort("goals").select("team", pl.col("goals", "chances", "wins").round(0)).head(8)
```




    shape: (8, 4)
    ┌─────────┬───────┬─────────┬──────┐
    │ team    ┆ goals ┆ chances ┆ wins │
    │ ---     ┆ ---   ┆ ---     ┆ ---  │
    │ str     ┆ f64   ┆ f64     ┆ f64  │
    ╞═════════╪═══════╪═════════╪══════╡
    │ KooKoo  ┆ 37.0  ┆ 45.0    ┆ 24.0 │
    │ Sport   ┆ 42.0  ┆ 46.0    ┆ 42.0 │
    │ Jokerit ┆ 44.0  ┆ 49.0    ┆ 32.0 │
    │ Ässät   ┆ 46.0  ┆ 50.0    ┆ 46.0 │
    │ Kärpät  ┆ 47.0  ┆ 48.0    ┆ 49.0 │
    │ HPK     ┆ 48.0  ┆ 44.0    ┆ 50.0 │
    │ KalPa   ┆ 48.0  ┆ 46.0    ┆ 41.0 │
    │ TPS     ┆ 49.0  ┆ 55.0    ┆ 53.0 │
    └─────────┴───────┴─────────┴──────┘



Read it from the top, the most outscored team first. If `chances` is 50 or more, wait. If it is well below, the record is telling
the truth.

**The answer:** look at the chances before you look for a new coach. Of 36 teams that were losing at halfway, 30 also
gave up the better chances. They won 38% of their games before and 37% after, so for them something has to change. The other six
had at least half of the chances. They won 37% before and 58% after, and four of the six outscored their opponents from then on.

Three limits. Six teams is a small group, and one of them, Sport in 2024, barely moved. Expected goals say nothing about the
goalie: a team with the chances and a poor save percentage may need a goalie, not a coach. And the data doesn't show which of
these teams changed coach along the way.

To run it on another league you need goals and expected goals for both teams in every game. The
[NHL](07_nhl_intro.md) and [PWHL](10_pwhl_intro.md) play-by-play have both.

## Where to next

- More of Europe under `sportsdataverse.hockey`: Austria's [`icehl`](../icehl/index.md), Britain's [`eihl`](../eihl/index.md),
  Czechia's [`elh`](../elh/index.md), Switzerland's [`nl`](../nl/index.md) and [`sihf`](../sihf/index.md), France's
  [`magnus`](../magnus/index.md), Sweden's second league [`ha`](../ha/index.md) and Russia's [`vhl`](../vhl/index.md).
- Closer to home: the [NHL](07_nhl_intro.md), the [PWHL](10_pwhl_intro.md), the
  [minor and junior leagues](11_junior_hockey_intro.md), and [college sports](15_other_espn_leagues_intro.md).
- Rinks and team colors: [sdvplot](https://sdvplot.sportsdataverse.org) and
  [sportypy](https://sportypy.sportsdataverse.org).

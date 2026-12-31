---
title: More international basketball tutorial
description: "EuroLeague, British, Australian and Spanish basketball has a page of its own. This one covers the leagues after that, each read from the league's own site or its stats provider. No key needed."
sidebar_label: More international basketball
sidebar_position: 27
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/27_basketball_leagues_intro.ipynb
---

# 🌏 Basketball in Italy, Germany, Korea, Canada and more

> This page is the executed notebook [`27_basketball_leagues_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/27_basketball_leagues_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/27_basketball_leagues_intro.ipynb) to run it yourself.

[EuroLeague, British, Australian and Spanish basketball](16_international_basketball_intro.md) has a page of its own. This one covers
the leagues after that, each read from the league's own site or its stats provider. No key needed.

It ends with a [recipe](#recipe-where-is-home-court-worth-the-most) that puts six leagues side by side.

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| League | Module | Start with |
|---|---|---|
| Italy, Lega Basket | `lba` | [`lba_players_leaderboard`](../lba/reference/legabasket/player.md#lba_players_leaderboard) |
| Germany, BBL | `scb` | [`scb_games`](../scb/reference/scb/other.md#scb_games), [`scb_player_statistics`](../scb/reference/scb/other.md#scb_player_statistics) |
| Adriatic, ABA League | `aba` | [`aba_standings`](../aba/reference/aba.md#aba_standings), [`aba_calendar`](../aba/reference/aba.md#aba_calendar) |
| Korea, KBL | `kbl` | [`kbl_schedule`](../kbl/reference/kbl/other.md#kbl_schedule), [`kbl_player_totals`](../kbl/reference/kbl/player.md#kbl_player_totals) |
| Canada, CEBL | `cebl` | [`cebl_games`](../cebl/reference/cebl.md#cebl_games), [`cebl_player_stats`](../cebl/reference/cebl.md#cebl_player_stats) |
| Eastern Europe, VTB United League | `vtb` | [`vtb_infobasket_calendar`](../vtb/reference/vtb_infobasket/other.md#vtb_infobasket_calendar) |
| Taiwan, TPBL and P. LEAGUE+ | `tpbl`, `plg` | [`tpbl_games`](../tpbl/reference/tpbl/other.md#tpbl_games), [`pleague_schedule`](../plg/reference/pleague/other.md#pleague_schedule) |

Many more leagues have modules, from Japan (`bleague`) and Lithuania (`lkl`) to Poland (`plk`) and Argentina (`laliganacional`). The
[guide](../guides/families/international-basketball.md) lists them all. China (`cba`) answers home connections only; on a server set `CBA_PROXY`.

For every league on this page a season is the year it ends, so 2025-26 is `2026`. Requests to one site are spaced one or two
seconds apart, so give a whole season a little time.

**The German sites have refused requests since December 2026.** The German tables on this page are from an earlier run. To run the
recipe yourself, take Germany out of `leagues`.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import nba
from sportsdataverse.basketball import aba, cebl, kbl, lba, scb, vtb

SEASON = 2026
```

## Italy

Leading scorers of the Lega Basket regular season. `score` is points per game:


```python
lba.lba_players_leaderboard(season=SEASON).select(
    "name", "surname", "team_name", "presences", pl.col("score").round(1)
).head()
```




    shape: (5, 5)
    ┌───────────┬─────────────┬──────────────────────────┬───────────┬───────┐
    │ name      ┆ surname     ┆ team_name                ┆ presences ┆ score │
    │ ---       ┆ ---         ┆ ---                      ┆ ---       ┆ ---   │
    │ str       ┆ str         ┆ str                      ┆ i64       ┆ f64   │
    ╞═══════════╪═════════════╪══════════════════════════╪═══════════╪═══════╡
    │ Jahmi'us  ┆ Ramsey      ┆ Pallacanestro Trieste    ┆ 33        ┆ 17.8  │
    │ Christian ┆ Vital       ┆ Bertram Derthona Tortona ┆ 33        ┆ 17.1  │
    │ Amedeo    ┆ Della Valle ┆ Germani Brescia          ┆ 35        ┆ 17.0  │
    │ Carsen    ┆ Edwards     ┆ Virtus Olidata Bologna   ┆ 34        ┆ 17.0  │
    │ Ike       ┆ Iroegbu     ┆ Openjobmetis Varese      ┆ 24        ┆ 16.5  │
    └───────────┴─────────────┴──────────────────────────┴───────────┴───────┘



## Germany

One module serves the men's league (`league="bbl"`, the default) and the women's (`league="dbbl"`). These are season totals,
from before the site stopped answering:


```python
scb.scb_player_statistics(season=SEASON, league="bbl").sort("points", descending=True).select(
    "first_name", "last_name", "team_name", "games_played", "points"
).head()
```




    shape: (5, 5)
    ┌─────────────┬───────────┬────────────────────────────────┬──────────────┬────────┐
    │ first_name  ┆ last_name ┆ team_name                      ┆ games_played ┆ points │
    │ ---         ┆ ---       ┆ ---                            ┆ ---          ┆ ---    │
    │ str         ┆ str       ┆ str                            ┆ i64          ┆ i64    │
    ╞═════════════╪═══════════╪════════════════════════════════╪══════════════╪════════╡
    │ Christopher ┆ Clemons   ┆ EWE Baskets Oldenburg          ┆ 34           ┆ 628    │
    │ Jordan      ┆ Roland    ┆ VET-CONCEPT Gladiators Trier   ┆ 34           ┆ 612    │
    │ Alonzo      ┆ Verge Jr. ┆ RASTA Vechta                   ┆ 33           ┆ 599    │
    │ Marcus      ┆ Carr      ┆ Fitness First Würzburg Baskets ┆ 32           ┆ 552    │
    │ Isaiah      ┆ Swope     ┆ SKYLINERS                      ┆ 34           ┆ 534    │
    └─────────────┴───────────┴────────────────────────────────┴──────────────┴────────┘



## The Adriatic

The ABA League splits after its first round robin, so there's a table for each group. This is the top eight:


```python
aba.aba_standings(season=SEASON).filter(pl.col("table").str.starts_with("Top 8")).select(
    "rank", "team_name", "wins", "losses"
)
```




    shape: (8, 4)
    ┌──────┬───────────────────────────┬──────┬────────┐
    │ rank ┆ team_name                 ┆ wins ┆ losses │
    │ ---  ┆ ---                       ┆ ---  ┆ ---    │
    │ i64  ┆ str                       ┆ i64  ┆ i64    │
    ╞══════╪═══════════════════════════╪══════╪════════╡
    │ 1    ┆ Dubai Basketball          ┆ 21   ┆ 3      │
    │ 2    ┆ Partizan Mozzart Bet      ┆ 21   ┆ 3      │
    │ 3    ┆ Crvena zvezda MeridianBet ┆ 18   ┆ 6      │
    │ 4    ┆ Budućnost VOLI            ┆ 18   ┆ 6      │
    │ 5    ┆ U-BT Cluj-Napoca          ┆ 13   ┆ 11     │
    │ 6    ┆ Cedevita Olimpija         ┆ 13   ┆ 11     │
    │ 7    ┆ Bosna BH Telecom          ┆ 10   ┆ 14     │
    │ 8    ┆ Igokea m:tel              ┆ 10   ┆ 14     │
    └──────┴───────────────────────────┴──────┴────────┘



Dubai joined a league of Balkan clubs in 2024 and finished level with Partizan at the top.

## Korea

`player_name` is in Korean; `player_name_en` has the English spelling. [`kbl_teams`](../kbl/reference/kbl/team.md#kbl_teams) has
the English team names:


```python
english = kbl.kbl_teams().select("team_code", team="team_name_full_en")
kbl.kbl_player_totals(season=SEASON).join(english, on="team_code").sort("score", descending=True).select(
    "player_name", "team", "game_count", "score"
).head()
```




    shape: (5, 4)
    ┌───────────────┬─────────────────────────────┬────────────┬───────┐
    │ player_name   ┆ team                        ┆ game_count ┆ score │
    │ ---           ┆ ---                         ┆ ---        ┆ ---   │
    │ str           ┆ str                         ┆ i64        ┆ i64   │
    ╞═══════════════╪═════════════════════════════╪════════════╪═══════╡
    │ 자밀 워니     ┆ SEOUL SK KNIGHTS            ┆ 50         ┆ 1158  │
    │ 헨리 엘런슨   ┆ WONJU DB PROMY              ┆ 53         ┆ 1156  │
    │ 레이션 해먼즈 ┆ ULSAN HYUNDAI MOBIS PHOEBUS ┆ 51         ┆ 1063  │
    │ 숀 롱         ┆ BUSAN KCC EGIS              ┆ 54         ┆ 1051  │
    │ 네이던 나이트 ┆ GOYANG SONO SKY GUNNERS     ┆ 54         ┆ 974   │
    └───────────────┴─────────────────────────────┴────────────┴───────┘



## Canada

The CEBL plays in the summer, so its season is a single year. For a game's box score and plays, pass `genius_match_id` from
[`cebl_games`](../cebl/reference/cebl.md#cebl_games) to [`genius_player_box`](../genius/reference/genius.md#genius_player_box) and
[`genius_pbp`](../genius/reference/genius.md#genius_pbp).


```python
cebl.cebl_player_stats(mode="PER_GAME", season=SEASON).filter(pl.col("played") >= 15).sort("points", descending=True).select(
    "full_name", "team_name_en", "played", "points"
).head()
```




    shape: (5, 4)
    ┌───────────────────┬────────────────────────────┬────────┬────────┐
    │ full_name         ┆ team_name_en               ┆ played ┆ points │
    │ ---               ┆ ---                        ┆ ---    ┆ ---    │
    │ str               ┆ str                        ┆ i64    ┆ f64    │
    ╞═══════════════════╪════════════════════════════╪════════╪════════╡
    │ Teddy Allen       ┆ Winnipeg Sea Bears         ┆ 24     ┆ 27.8   │
    │ Javonte Smart     ┆ Ottawa BlackJacks          ┆ 23     ┆ 23.8   │
    │ Sean East II      ┆ Brampton Honey Badgers     ┆ 19     ┆ 23.3   │
    │ Myles Powell      ┆ Scarborough Shooting Stars ┆ 22     ┆ 22.7   │
    │ Matthew Cleveland ┆ Ottawa BlackJacks          ┆ 20     ┆ 21.2   │
    └───────────────────┴────────────────────────────┴────────┴────────┘



## Recipe: Where is home court worth the most?

**The brief:** your team can finish second and open the playoffs at home, or rest its starters and finish fifth. Coaches in every
country say their fans are worth points. Are they, and is it more in Berlin than in Seoul?

### 1. Get five seasons from six leagues

Regular season only, because in the playoffs the better team starts at home. Each league labels its regular season its own way:


```python
SEASONS = range(SEASON - 4, SEASON + 1)


def results(get, home, away, regular):
    return pl.concat(
        get(season=year).filter(regular).select(
            season=pl.lit(year), home=pl.col(home).cast(pl.Float64), away=pl.col(away).cast(pl.Float64)
        )
        for year in SEASONS
    )


leagues = {
    "Germany": results(
        lambda season: scb.scb_games(league="bbl", season=season),
        "home_score",
        "guest_score",
        (pl.col("competition") == "BBL") & (pl.col("stage") == "MAIN_ROUND"),
    ),
    "Korea": results(kbl.kbl_schedule, "home_score", "away_score", pl.col("game_code") == "01"),
    "Canada": results(cebl.cebl_games, "home_team_score", "away_team_score", pl.col("competition") == "REGULAR"),
}
```


```python
leagues["Adriatic"] = results(aba.aba_calendar, "home_score", "away_score", pl.col("round").str.starts_with("ROUND"))
leagues["VTB"] = results(vtb.vtb_infobasket_calendar, "score_a", "score_b", pl.col("game_number").str.starts_with("RS"))
leagues["NBA"] = nba.load_nba_schedule(list(SEASONS)).filter(
    (pl.col("season_type") == 2) & (pl.col("status_type_completed") == True) & (pl.col("neutral_site") == False)
).select("season", home=pl.col("home_score").cast(pl.Float64), away=pl.col("away_score").cast(pl.Float64))
games = pl.concat(
    [data.with_columns(league=pl.lit(name)) for name, data in leagues.items()], how="vertical_relaxed"
).filter(pl.col("home") + pl.col("away") > 60)
print(games.height, "games")
```

    11723 games


The last filter drops games that were called off and recorded as 20-0.

### 2. Compare them

`plus_minus` is how far the home win rate could be off by chance alone, given the number of games:


```python
games = games.with_columns(margin=pl.col("home") - pl.col("away"))
home = (
    games.group_by("league")
    .agg(
        games=pl.len(),
        home_wins=100 * (pl.col("margin") > 0).mean(),
        home_points=pl.col("margin").mean().round(1),
    )
    .with_columns(plus_minus=2 * (pl.col("home_wins") * (100 - pl.col("home_wins")) / pl.col("games")).sqrt())
    .sort("home_wins", descending=True)
)
home.with_columns(pl.col("home_wins", "plus_minus").round(1))
```




    shape: (6, 5)
    ┌──────────┬───────┬───────────┬─────────────┬────────────┐
    │ league   ┆ games ┆ home_wins ┆ home_points ┆ plus_minus │
    │ ---      ┆ ---   ┆ ---       ┆ ---         ┆ ---        │
    │ str      ┆ u32   ┆ f64       ┆ f64         ┆ f64        │
    ╞══════════╪═══════╪═══════════╪═════════════╪════════════╡
    │ Adriatic ┆ 930   ┆ 59.8      ┆ 3.4         ┆ 3.2        │
    │ Canada   ┆ 542   ┆ 59.2      ┆ 3.1         ┆ 4.2        │
    │ Germany  ┆ 1495  ┆ 58.9      ┆ 2.6         ┆ 2.5        │
    │ NBA      ┆ 6144  ┆ 55.4      ┆ 2.0         ┆ 1.3        │
    │ Korea    ┆ 1578  ┆ 54.8      ┆ 1.3         ┆ 2.5        │
    │ VTB      ┆ 1034  ┆ 53.9      ┆ 1.5         ┆ 3.1        │
    └──────────┴───────┴───────────┴─────────────┴────────────┘



### 3. Is the order real?

Split the seasons in two and see if the same leagues come out on top:


```python
games.with_columns(half=pl.when(pl.col("season") <= SEASON - 3).then(pl.lit("first_two")).otherwise(pl.lit("last_three"))).group_by(
    "league", "half"
).agg(home_wins=(100 * (pl.col("margin") > 0).mean()).round(1)).pivot(
    on="half", index="league", values="home_wins"
).select("league", "first_two", "last_three").sort("last_three", descending=True)
```




    shape: (6, 3)
    ┌──────────┬───────────┬────────────┐
    │ league   ┆ first_two ┆ last_three │
    │ ---      ┆ ---       ┆ ---        │
    │ str      ┆ f64       ┆ f64        │
    ╞══════════╪═══════════╪════════════╡
    │ Canada   ┆ 55.7      ┆ 61.3       │
    │ Germany  ┆ 57.8      ┆ 59.6       │
    │ Adriatic ┆ 60.2      ┆ 59.5       │
    │ NBA      ┆ 56.2      ┆ 54.8       │
    │ Korea    ┆ 55.0      ┆ 54.6       │
    │ VTB      ┆ 55.7      ┆ 53.2       │
    └──────────┴───────────┴────────────┘



Germany and the Adriatic League come out between 58% and 60% both times. The NBA, Korea and the VTB stay around 55%. Canada
jumped from 56% to 61%, but it plays the fewest games, so that much movement can be chance.

### 4. The chart


```python
chart = home.sort("home_wins")
fig, ax = plt.subplots(figsize=(8, 4))
ax.errorbar(chart["home_wins"], chart["league"], xerr=chart["plus_minus"], fmt="o", ms=9, color="#e76f51", ecolor="#e9c7bd", elinewidth=5)
ax.axvline(50, color="#999999", lw=1, ls=":")
ax.set_xlabel("games won by the home team (%), with the range chance alone allows")
ax.set_title("Home court is worth more in Germany than in the NBA", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](27_basketball_leagues_intro_files/27_basketball_leagues_intro_24_0.png)



**The answer:** yes to both questions. Home teams win more than half their games in all six leagues, about 59% of them in Germany against 55%
in Korea. So in Berlin, second place is worth chasing: playing at home turns about one loss in ten games into a win. In Seoul it's
closer to one in twenty, so resting your starters gives up less.

Two cautions. The bars of neighboring leagues overlap, so don't read this as an exact ranking. And it says how much home court is
worth, not why. Crowds, travel and referees all get mixed into the same number.

## Where to next

- [EuroLeague, British, Australian and Spanish basketball](16_international_basketball_intro.md): shot charts and how much you can lose by.
- [NBA](04_nba_intro.md): the same games in far more detail.
- [More European hockey](28_more_european_hockey_intro.md): six leagues side by side on ice.

---
title: Golf tours beyond the PGA tutorial
description: "The LPGA and Epson Tour, the Ladies European Tour, the DP World Tour and the world amateur ranking, each from its own feed. No key needed. The PGA TOUR has its own page: Golf."
sidebar_label: Golf tours beyond the PGA
sidebar_position: 38
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/38_golf_tours_intro.ipynb
---

# ⛳ Golf tours beyond the PGA

> This page is the executed notebook [`38_golf_tours_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/38_golf_tours_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/38_golf_tours_intro.ipynb) to run it yourself.

The LPGA and Epson Tour, the Ladies European Tour, the DP World Tour and the world amateur ranking, each from its own feed. No key needed. The
PGA TOUR has its own page: [Golf](23_golf_intro.md).

The page ends with a [recipe](#recipe-did-the-tee-time-draw-decide-it): half the field plays in the morning, half in the afternoon, and then
the wind gets up. How often is the draw unfair?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| LPGA and Epson Tour schedule | [`lpga_schedule`](../golf/reference/lpga.md#lpga_schedule) |
| LPGA statistics, strokes gained included | [`lpga_stat_tables`](../golf/reference/lpga.md#lpga_stat_tables), then [`lpga_stats`](../golf/reference/lpga.md#lpga_stats) |
| Ladies European Tour scores and tee times | [`let_leaderboard`](../golf/reference/let.md#let_leaderboard), [`let_tee_times`](../golf/reference/let.md#let_tee_times) |
| DP World Tour rankings | [`dpworld_rankings`](../golf/reference/dpworld.md#dpworld_rankings) |
| The world amateur ranking, college players included | [`wagr_rankings`](../golf/reference/wagr.md#wagr_rankings) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import golf

SEASON = 2026
```

## The LPGA season

Pass `tour="epson"` for the Epson Tour.


```python
golf.lpga_schedule(SEASON).select("start_date", "tournament", "course", "purse", "winners").tail(6)
```




    shape: (6, 5)
    ┌────────────┬────────────────────────┬────────────────────────┬──────────┬────────────────────────┐
    │ start_date ┆ tournament             ┆ course                 ┆ purse    ┆ winners                │
    │ ---        ┆ ---                    ┆ ---                    ┆ ---      ┆ ---                    │
    │ date       ┆ str                    ┆ str                    ┆ i64      ┆ list[str]              │
    ╞════════════╪════════════════════════╪════════════════════════╪══════════╪════════════════════════╡
    │ 2026-10-22 ┆ BMW Ladies             ┆ Pine Beach Golf Links, ┆ 2350000  ┆ ["Yuri Yoshida"]       │
    │            ┆ Championship           ┆ Pine Co…               ┆          ┆                        │
    │ 2026-10-29 ┆ Maybank Championship   ┆ Kuala Lumpur Golf &    ┆ 3000000  ┆ ["Miyu Yamashita"]     │
    │            ┆                        ┆ Country Cl…            ┆          ┆                        │
    │ 2026-11-05 ┆ TOTO Japan Classic     ┆ Taiheiyo Club, Minori  ┆ 2100000  ┆ ["Shuri Sakuma"]       │
    │            ┆                        ┆ Course                 ┆          ┆                        │
    │ 2026-11-12 ┆ The ANNIKA driven by   ┆ Pelican Golf Club      ┆ 3250000  ┆ ["Lindy Duncan"]       │
    │            ┆ Gainbridg…             ┆                        ┆          ┆                        │
    │ 2026-11-19 ┆ CME Group Tour         ┆ Ritz Carlton Golf      ┆ 11000000 ┆ ["Jeeno Thitikul"]     │
    │            ┆ Championship           ┆ Resort, Tibu…          ┆          ┆                        │
    │ 2026-12-11 ┆ Grant Thornton         ┆ Ritz Carlton Golf      ┆ 2050000  ┆ ["Lottie Woad", "Alex  │
    │            ┆ Invitational           ┆ Resort, Tibu…          ┆          ┆ Fitzpatr…              │
    └────────────┴────────────────────────┴────────────────────────┴──────────┴────────────────────────┘



## Strokes gained

The LPGA files its statistics in tables, and the tables in sections. Ask a section what it holds, then take the table you want. It has one row
for each player and statistic, so pivot it.


```python
tables = golf.lpga_stat_tables("strokes_gained")
print(tables["table"].to_list())
table_id = tables.filter(pl.col("table") == "SG Tee To Green")["table_id"][0]
golf.lpga_stats(SEASON, table_id).with_columns(player=pl.col("first_name") + " " + pl.col("last_name")).pivot(
    on="statistic_name", index=["table_rank", "player"], values="value"
).head(6)
```

    ['SG Total', 'SG Driving', 'SG Scoring', 'SG Approach', 'SG Around the Green', 'SG Putting', 'SG Tee To Green']





    shape: (6, 7)
    ┌────────────┬────────────────┬───────────┬────────────────┬────────────────┬───────────┬──────────┐
    │ table_rank ┆ player         ┆ SG Tee to ┆ SG Off the Tee ┆ SG Approach    ┆ SG Around ┆ SG Total │
    │ ---        ┆ ---            ┆ Green Avg ┆ Avg            ┆ the Green Avg  ┆ the Green ┆ Rounds   │
    │ i64        ┆ str            ┆ ---       ┆ ---            ┆ ---            ┆ Avg       ┆ ---      │
    │            ┆                ┆ f64       ┆ f64            ┆ f64            ┆ ---       ┆ f64      │
    │            ┆                ┆           ┆                ┆                ┆ f64       ┆          │
    ╞════════════╪════════════════╪═══════════╪════════════════╪════════════════╪═══════════╪══════════╡
    │ 1          ┆ Nelly Korda    ┆ 3.2       ┆ 1.05           ┆ 1.19           ┆ 0.97      ┆ 41.0     │
    │ 2          ┆ Haeran Ryu     ┆ 2.65      ┆ 0.93           ┆ 1.57           ┆ 0.15      ┆ 67.0     │
    │ 3          ┆ Ruoning Yin    ┆ 2.05      ┆ 0.55           ┆ 1.35           ┆ 0.15      ┆ 73.0     │
    │ 4          ┆ Sei Young Kim  ┆ 1.61      ┆ 0.37           ┆ 0.86           ┆ 0.38      ┆ 69.0     │
    │ 5          ┆ Hye-Jin Choi   ┆ 1.43      ┆ 0.52           ┆ 0.97           ┆ -0.07     ┆ 87.0     │
    │ 6          ┆ Esther         ┆ 1.42      ┆ 0.07           ┆ 1.12           ┆ 0.24      ┆ 78.0     │
    │            ┆ Henseleit      ┆           ┆                ┆                ┆           ┆          │
    └────────────┴────────────────┴───────────┴────────────────┴────────────────┴───────────┴──────────┘



## Europe: the Order of Merit and the Race to Dubai


```python
golf.let_standings(SEASON).select("position", "player", "country", "value", "events_played", "wins").head(5)
```




    shape: (5, 6)
    ┌──────────┬───────────────────────┬─────────┬─────────┬───────────────┬──────┐
    │ position ┆ player                ┆ country ┆ value   ┆ events_played ┆ wins │
    │ ---      ┆ ---                   ┆ ---     ┆ ---     ┆ ---           ┆ ---  │
    │ i64      ┆ str                   ┆ str     ┆ f64     ┆ i64           ┆ i64  │
    ╞══════════╪═══════════════════════╪═════════╪═════════╪═══════════════╪══════╡
    │ 1        ┆ Casandra Alexander    ┆ RSA     ┆ 3524.48 ┆ 21            ┆ 3    │
    │ 2        ┆ Anna Huang            ┆ CAN     ┆ 2235.7  ┆ 17            ┆ 3    │
    │ 3        ┆ Alexandra Forsterling ┆ GER     ┆ 1822.44 ┆ 24            ┆ 0    │
    │ 4        ┆ Shannon Tan           ┆ SIN     ┆ 1663.78 ┆ 19            ┆ 0    │
    │ 5        ┆ Kelsey Bennett        ┆ AUS     ┆ 1654.5  ┆ 24            ┆ 1    │
    └──────────┴───────────────────────┴─────────┴─────────┴───────────────┴──────┘



The DP World Tour page lists every ranking it runs at once, so filter on `ranking`. It shows the season being played, which starts in the
autumn and is named for the year it ends.


```python
dubai = golf.dpworld_rankings().filter(pl.col("ranking") == "Race to Dubai")
dubai.sort("rank").select("season", "rank", "first_name", "last_name", "country", "points", "events_played").head(5)
```




    shape: (5, 7)
    ┌────────┬──────┬────────────┬────────────────────┬─────────┬────────┬───────────────┐
    │ season ┆ rank ┆ first_name ┆ last_name          ┆ country ┆ points ┆ events_played │
    │ ---    ┆ ---  ┆ ---        ┆ ---                ┆ ---     ┆ ---    ┆ ---           │
    │ i64    ┆ i64  ┆ str        ┆ str                ┆ str     ┆ f64    ┆ i64           │
    ╞════════╪══════╪════════════╪════════════════════╪═════════╪════════╪═══════════════╡
    │ 2027   ┆ 1    ┆ David      ┆ PUIG               ┆ ESP     ┆ 718.2  ┆ 2             │
    │ 2027   ┆ 2    ┆ Julien     ┆ SALE               ┆ FRA     ┆ 530.15 ┆ 3             │
    │ 2027   ┆ 3    ┆ Nicolai    ┆ VON DELLINGSHAUSEN ┆ GER     ┆ 511.4  ┆ 2             │
    │ 2027   ┆ 4    ┆ Joaquin    ┆ NIEMANN            ┆ CHI     ┆ 500.0  ┆ 1             │
    │ 2027   ┆ 5    ┆ Justin     ┆ ROSE               ┆ ENG     ┆ 445.0  ┆ 1             │
    └────────┴──────┴────────────┴────────────────────┴─────────┴────────┴───────────────┘



## The best amateurs

The World Amateur Golf Ranking counts college events, so this is also the way in to college golf.


```python
golf.wagr_rankings("women").select("rank", "previous_rank", "player", "country", "points_average").head(5)
```




    shape: (5, 5)
    ┌──────┬───────────────┬────────────────────────────┬───────────────┬────────────────┐
    │ rank ┆ previous_rank ┆ player                     ┆ country       ┆ points_average │
    │ ---  ┆ ---           ┆ ---                        ┆ ---           ┆ ---            │
    │ i64  ┆ i64           ┆ str                        ┆ str           ┆ f64            │
    ╞══════╪═══════════════╪════════════════════════════╪═══════════════╪════════════════╡
    │ 1    ┆ 1             ┆ Farah O'Keefe              ┆ United States ┆ 1506.0926      │
    │ 2    ┆ 2             ┆ Asterisk Talley            ┆ United States ┆ 1428.7964      │
    │ 3    ┆ 3             ┆ Meja Ortengren             ┆ Sweden        ┆ 1416.8326      │
    │ 4    ┆ 4             ┆ Andrea Revuelta Goicoechea ┆ Spain         ┆ 1396.9477      │
    │ 5    ┆ 5             ┆ Aphrodite Deng             ┆ Canada        ┆ 1349.12        │
    └──────┴───────────────┴────────────────────────────┴───────────────┴────────────────┘



Data from the [World Amateur Golf Ranking](https://www.wagr.com). Its terms ask you to name it wherever you show the numbers.

## Recipe: did the tee-time draw decide it?

**The brief:** your player went out in the morning on Thursday, in the wind, and missed the cut by two. The afternoon players had it calm. Was
it the draw? You need the scores of each half of the field, and a sense of how big a gap is normal.

### 1. One round, split by the clock

The leaderboard has each player's score by round. The tee sheet has the time. Put them together on `player_id`, and split the
field at the middle tee time: the early half and the late half.


```python
def two_rounds(event_id):
    board = golf.let_leaderboard(SEASON, event_id).select("player_id", "player", "round_scores")
    sheets = []
    for number in (1, 2):
        sheet = golf.let_tee_times(SEASON, event_id, round=number)
        sheets.append(
            sheet.join(board, on="player_id")
            .with_columns(
                round=pl.lit(number),
                score=pl.col("round_scores").list.get(number - 1, null_on_oob=True),
                late=pl.col("tee_time") > pl.col("tee_time").median(),
            )
            .select("player_id", "player", "round", "score", "late")
        )
    return pl.concat(sheets).filter(pl.col("score") > 0)


ford = two_rounds("1904")
ford.group_by("round", "late").agg(players=pl.len(), average=pl.col("score").mean().round(2)).sort("round", "late")
```




    shape: (4, 4)
    ┌───────┬───────┬─────────┬─────────┐
    │ round ┆ late  ┆ players ┆ average │
    │ ---   ┆ ---   ┆ ---     ┆ ---     │
    │ i32   ┆ bool  ┆ u32     ┆ f64     │
    ╞═══════╪═══════╪═════════╪═════════╡
    │ 1     ┆ false ┆ 66      ┆ 75.11   │
    │ 1     ┆ true  ┆ 66      ┆ 72.24   │
    │ 2     ┆ false ┆ 66      ┆ 70.2    │
    │ 2     ┆ true  ┆ 66      ┆ 70.14   │
    └───────┴───────┴─────────┴─────────┘



Event `1904` is the Ford Women's NSW Open. In the first round the late half was almost three strokes better. In the second there was
nothing in it.

### 2. Could that be luck?

Shuffle who played when, thousands of times, and see how wide a gap chance makes.


```python
def gap(scores, late):
    return scores.filter(late).mean() - scores.filter(~late).mean()


def chance_of(table):
    real = gap(table["score"], table["late"])
    shuffled = [abs(gap(table["score"], table["late"].shuffle(seed=seed))) for seed in range(2000)]
    as_wide = sum(value >= abs(real) for value in shuffled) / len(shuffled)
    a_stroke = sum(value >= 1 for value in shuffled) / len(shuffled)
    return real, as_wide, a_stroke


for number in (1, 2):
    real, chance, _ = chance_of(ford.filter(pl.col("round") == number))
    print(f"Round {number}: late half {real:+.2f} strokes, chance alone does that {chance:.1%} of the time")
```

    Round 1: late half -2.86 strokes, chance alone does that 0.0% of the time
    Round 2: late half -0.06 strokes, chance alone does that 94.5% of the time


### 3. Is it normal?

One event picked for its story proves nothing. Take the season's first seven other full-field tournaments, whatever happened in them. `luck` is how
often a shuffled draw makes a gap of a stroke or more in that round.


```python
schedule = golf.let_schedule(SEASON).filter(
    (pl.col("event_type") == "LET Tournament")
    & (pl.col("match_play") == False)
    & (pl.col("final") == True)
    & (pl.col("rounds_played") >= 3)
    & (pl.col("field_size") >= 100)
)
others = schedule.sort("start_date").filter(pl.col("event_id") != "1904").head(7)
rows = []
for event in others.iter_rows(named=True):
    table = two_rounds(event["event_id"])
    for number in (1, 2):
        this_round = table.filter(pl.col("round") == number)
        real, chance, luck = chance_of(this_round)
        rows.append({"event": event["event"], "round": number, "late_half": round(real, 2), "chance": round(chance, 3), "luck": round(luck, 3)})
gaps = pl.DataFrame(rows)
a_stroke = gaps.filter(pl.col("late_half").abs() >= 1).height
print(f"{a_stroke} of {gaps.height} rounds had a gap of a stroke or more. Luck alone would give about {gaps['luck'].sum():.1f}")
gaps.sort("chance").head(6)
```

    6 of 14 rounds had a gap of a stroke or more. Luck alone would give about 1.3





    shape: (6, 5)
    ┌──────────────────────────────┬───────┬───────────┬────────┬───────┐
    │ event                        ┆ round ┆ late_half ┆ chance ┆ luck  │
    │ ---                          ┆ ---   ┆ ---       ┆ ---    ┆ ---   │
    │ str                          ┆ i64   ┆ f64       ┆ f64    ┆ f64   │
    ╞══════════════════════════════╪═══════╪═══════════╪════════╪═══════╡
    │ Women's Australian Open      ┆ 1     ┆ 1.99      ┆ 0.003  ┆ 0.117 │
    │ Aramco Championship          ┆ 1     ┆ 1.33      ┆ 0.013  ┆ 0.076 │
    │ Australian Women's Classic   ┆ 1     ┆ 1.24      ┆ 0.039  ┆ 0.106 │
    │ Australian WPGA Championship ┆ 2     ┆ -1.15     ┆ 0.067  ┆ 0.123 │
    │ Joburg Ladies Open           ┆ 2     ┆ 1.08      ┆ 0.072  ┆ 0.094 │
    │ Australian Women's Classic   ┆ 2     ┆ 1.06      ┆ 0.081  ┆ 0.101 │
    └──────────────────────────────┴───────┴───────────┴────────┴───────┘



### 4. The chart


```python
ford_gaps = [chance_of(ford.filter(pl.col("round") == number))[0] for number in (1, 2)]
labels = [f"{row['event'][:32]}, R{row['round']}" for row in gaps.iter_rows(named=True)]
values = pl.Series([*gaps["late_half"], *ford_gaps])
labels += ["Ford Women's NSW Open, R1", "Ford Women's NSW Open, R2"]
order = values.arg_sort().to_list()
fig, ax = plt.subplots(figsize=(8, 6))
colors = ["#d95f02" if abs(values[i]) >= 1 else "#9db4c0" for i in order]
ax.barh([labels[i] for i in order], [values[i] for i in order], color=colors)
ax.axvline(0, color="#444444", linewidth=1)
ax.set_xlabel("Late half's average minus the early half's (strokes)")
ax.set_title("Gaps of a stroke are common, only one was near three", loc="left", fontweight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](38_golf_tours_intro_files/38_golf_tours_intro_21_0.png)



**The answer:** sometimes, and you can check. In Thursday's round of the Ford Women's NSW Open the draw was worth almost three strokes, which luck
doesn't explain. The widest gap at the other tournaments was two strokes. But gaps of a stroke were common: six rounds in fourteen at the other tournaments, where luck alone
would give about one. So the two halves do differ more often than chance, usually by about a stroke, and a cut missed by two is more than that normally
explains.

Two things this can't see. It doesn't know the weather, only the scores. And the halves aren't always equal in skill: a tour can put its
stars out at the times that suit television. The two halves usually swap times on day two, so a stronger half shows up as two gaps, one each way.

## Where to next

- Every function: [LPGA](../golf/reference/lpga.md), [LET](../golf/reference/let.md), [DP World Tour](../golf/reference/dpworld.md) and
  [WAGR](../golf/reference/wagr.md).
- The PGA TOUR, down to every shot: [Golf](23_golf_intro.md).
- These read the tours' own sites, live. [Leagues' own feeds](../guides/families/league-feeds.md) has the terms.

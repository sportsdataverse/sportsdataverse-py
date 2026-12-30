---
title: MMA and boxing tutorial
description: "Every UFC bout from ESPN with the judges' cards, strike counts from the UFC's own feed, and more than a century of boxing title fights from Open Boxing, an open data set. No key needed."
sidebar_label: MMA and boxing
sidebar_position: 35
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/35_mma_boxing_intro.ipynb
---

# 🥊 MMA and boxing

> This page is the executed notebook [`35_mma_boxing_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/35_mma_boxing_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/35_mma_boxing_intro.ipynb) to run it yourself.

Every UFC bout from ESPN with the judges' cards, strike counts from the UFC's own feed, and more than a century of boxing title fights from
Open Boxing, an open data set. No key needed.

The page ends with a [recipe](#recipe-how-long-does-a-champion-last): a boxer has just won a world title. How long will they keep it?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| UFC, PFL and other cards, with results and scorecards | [`espn_mma_scoreboard`](../mma/reference/site.md#espn_mma_scoreboard) |
| One UFC card from the UFC's own feed, and one fight's statistics | [`ufc_event`](../mma/reference/ufc.md#ufc_event), [`ufc_fight_stats`](../mma/reference/ufc.md#ufc_fight_stats) |
| Boxing title fights, and who held which belt when | [`open_boxing_bouts`](../boxing/reference/open_boxing.md#open_boxing_bouts), [`open_boxing_reigns`](../boxing/reference/open_boxing.md#open_boxing_reigns) |
| Title fights to come | [`open_boxing_scheduled_bouts`](../boxing/reference/open_boxing.md#open_boxing_scheduled_bouts) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import boxing, mma

SEASON = 2026
```

## A year of UFC bouts

One row is one bout. `winner` is 1 or 2, for the fighter in the `fighter_1_*` or `fighter_2_*` columns.


```python
ufc = mma.espn_mma_scoreboard(league="ufc", dates=str(SEASON))
done = ufc.filter((pl.col("completed") == True) & pl.col("method").is_not_null())
done.group_by("method").agg(bouts=pl.len(), average_round=pl.col("end_round").mean().round(1)).sort("bouts", descending=True)
```




    shape: (3, 3)
    ┌────────────┬───────┬───────────────┐
    │ method     ┆ bouts ┆ average_round │
    │ ---        ┆ ---   ┆ ---           │
    │ str        ┆ u32   ┆ f64           │
    ╞════════════╪═══════╪═══════════════╡
    │ decision   ┆ 241   ┆ 3.1           │
    │ ko_tko     ┆ 233   ┆ 1.6           │
    │ submission ┆ 93    ┆ 1.8           │
    └────────────┴───────┴───────────────┘



ESPN only has `method` from part way through 2025. Before that, a bout has its winner and the judges' cards but no way it ended.

## Close decisions

The cards let you find the split decisions: at least one judge for each fighter. Count the votes for both, because a judge can also score a fight
level.


```python
cards = done.filter(pl.col("fighter_1_judge_3").is_not_null() & pl.col("fighter_2_judge_3").is_not_null())
judges = [(pl.col(f"fighter_1_judge_{j}"), pl.col(f"fighter_2_judge_{j}")) for j in (1, 2, 3)]
cards = cards.with_columns(
    votes_1=pl.sum_horizontal([one > two for one, two in judges]), votes_2=pl.sum_horizontal([two > one for one, two in judges])
)
split = cards.filter((pl.col("votes_1") > 0) & (pl.col("votes_2") > 0))
print(f"{split.height} of {cards.height} decisions had a judge for each fighter")
split.select("fighter_1_name", "fighter_2_name", "winner", "votes_1", "votes_2").tail(5)
```

    35 of 241 decisions had a judge for each fighter





    shape: (5, 5)
    ┌────────────────────┬────────────────┬────────┬─────────┬─────────┐
    │ fighter_1_name     ┆ fighter_2_name ┆ winner ┆ votes_1 ┆ votes_2 │
    │ ---                ┆ ---            ┆ ---    ┆ ---     ┆ ---     │
    │ str                ┆ str            ┆ i64    ┆ u32     ┆ u32     │
    ╞════════════════════╪════════════════╪════════╪═════════╪═════════╡
    │ Aleksandre Topuria ┆ Santiago Luna  ┆ 2      ┆ 1       ┆ 2       │
    │ Marco Tulio        ┆ JunYong Park   ┆ 2      ┆ 1       ┆ 2       │
    │ Magomed Tuchalov   ┆ Ion Cutelaba   ┆ 1      ┆ 2       ┆ 1       │
    │ Levan Chokheli     ┆ Islam Dulatov  ┆ 1      ┆ 2       ┆ 1       │
    │ Malcolm Wellmaker  ┆ John Yannis    ┆ 2      ┆ 1       ┆ 2       │
    └────────────────────┴────────────────┴────────┴─────────┴─────────┘



## One card from the UFC's own feed

This feed has the referee, the finishing strike and where it landed. `event_id` is the UFC's own number, not ESPN's.


```python
card = mma.ufc_event(event_id=1290)
card.select("red_name", "red_outcome", "blue_name", "method", "ending_round", "ending_time").head(6)
```




    shape: (6, 6)
    ┌─────────────────────┬─────────────┬────────────────────┬────────────┬──────────────┬─────────────┐
    │ red_name            ┆ red_outcome ┆ blue_name          ┆ method     ┆ ending_round ┆ ending_time │
    │ ---                 ┆ ---         ┆ ---                ┆ ---        ┆ ---          ┆ ---         │
    │ str                 ┆ str         ┆ str                ┆ str        ┆ i64          ┆ str         │
    ╞═════════════════════╪═════════════╪════════════════════╪════════════╪══════════════╪═════════════╡
    │ Steve Garcia        ┆ Win         ┆ David Onama        ┆ KO/TKO     ┆ 1            ┆ 3:34        │
    │ Waldo Cortes Acosta ┆ Win         ┆ Ante Delija        ┆ KO/TKO     ┆ 1            ┆ 3:59        │
    │ Jeremiah Wells      ┆ Win         ┆ Themba Gorimbo     ┆ Decision - ┆ 3            ┆ 5:00        │
    │                     ┆             ┆                    ┆ Unanimous  ┆              ┆             │
    │ Isaac Dulgarian     ┆ Loss        ┆ Yadier del Valle   ┆ Submission ┆ 1            ┆ 3:41        │
    │ Charles Radtke      ┆ Win         ┆ Daniel Frunza      ┆ Submission ┆ 3            ┆ 4:29        │
    │ Allan Nascimento    ┆ Win         ┆ Cody Durden        ┆ Submission ┆ 2            ┆ 3:13        │
    └─────────────────────┴─────────────┴────────────────────┴────────────┴──────────────┴─────────────┘



Take a `fight_id` from the card for the strikes, takedowns and control time, round by round. Rows without a round are the totals.


```python
main_event = card.sort("bout_order")["fight_id"][0]
mma.ufc_fight_stats(main_event).filter(pl.col("round").is_not_null()).select(
    "round", "fighter_name", "sig_strikes_landed", "sig_strikes_attempted", "control_seconds"
)
```




    shape: (2, 5)
    ┌───────┬──────────────┬────────────────────┬───────────────────────┬─────────────────┐
    │ round ┆ fighter_name ┆ sig_strikes_landed ┆ sig_strikes_attempted ┆ control_seconds │
    │ ---   ┆ ---          ┆ ---                ┆ ---                   ┆ ---             │
    │ i64   ┆ str          ┆ i64                ┆ i64                   ┆ i64             │
    ╞═══════╪══════════════╪════════════════════╪═══════════════════════╪═════════════════╡
    │ 1     ┆ Steve Garcia ┆ 33                 ┆ 62                    ┆ 4               │
    │ 1     ┆ David Onama  ┆ 2                  ┆ 16                    ┆ 0               │
    └───────┴──────────────┴────────────────────┴───────────────────────┴─────────────────┘



## Boxing: the next title fights


```python
boxing.open_boxing_scheduled_bouts().select("date", "boxer_a_name", "boxer_b_name", "titles").head(6)
```




    shape: (6, 4)
    ┌────────────┬────────────────┬──────────────────────┬────────────────────────┐
    │ date       ┆ boxer_a_name   ┆ boxer_b_name         ┆ titles                 │
    │ ---        ┆ ---            ┆ ---                  ┆ ---                    │
    │ date       ┆ str            ┆ str                  ┆ list[str]              │
    ╞════════════╪════════════════╪══════════════════════╪════════════════════════╡
    │ 2027-01-09 ┆ Oscar Collazo  ┆ Joey Canoy           ┆ ["WBAS", "RING"]       │
    │ 2027-01-11 ┆ Shokichi Iwata ┆ Rene Santiago        ┆ ["WBC", "WBAS", "WBO"] │
    │ 2027-01-23 ┆ Jacob Bank     ┆ Zhanibek Alimkhanuly ┆ ["WBO"]                │
    │ 2027-01-30 ┆ Daniel Dubois  ┆ Joseph Parker        ┆ ["WBO"]                │
    │ 2027-02-06 ┆ Ryan Garcia    ┆ Teofimo Lopez        ┆ ["WBC"]                │
    │ 2027-02-27 ┆ Jaron Ennis    ┆ Josh Kelly           ┆ ["WBA", "WBO", "IBF"]  │
    └────────────┴────────────────┴──────────────────────┴────────────────────────┘



## Recipe: how long does a champion last?

**The brief:** your favorite has just won a world title. Is this the start of an era or a one-year story? You want the odds of still holding
the belt in one, two and five years.

### 1. Every reign, in one call

One row is one boxer holding one belt. Keep the four big sanctioning bodies since 1990, when all four were running.


```python
BODIES = ["WBA", "WBC", "IBF", "WBO"]
today = boxing.open_boxing_bouts().filter(pl.col("status") == "FINISHED")["date"].max()
reigns = (
    boxing.open_boxing_reigns()
    .filter(pl.col("organization").is_in(BODIES) & (pl.col("begins").dt.year() >= 1990))
    .with_columns(over=pl.col("ends").is_not_null(), last_seen=pl.col("ends").fill_null(today))
    .with_columns(years=(pl.col("last_seen") - pl.col("begins")).dt.total_days() / 365.25)
)
print(f"{reigns.height} reigns, {reigns.filter(~pl.col('over')).height} still going on {today}")
```

    1428 reigns, 52 still going on 2026-12-19


### 2. Don't throw away the champions who still have the belt

Averaging finished reigns only would be wrong: the champions still going are the long ones. A survival curve uses them properly. At each moment
a reign ended, it asks what share of the champions *who had lasted that long* lost it then.


```python
def survival(table):
    steps = table.group_by("years").agg(ended=pl.col("over").sum(), leaving=pl.len()).sort("years")
    at_risk = table.height - pl.col("leaving").cum_sum() + pl.col("leaving")
    return steps.with_columns(at_risk=at_risk).with_columns(
        still_champion=(1 - pl.col("ended") / pl.col("at_risk")).cum_prod()
    )


def still_champion(curve, years):
    return curve.filter(pl.col("years") <= years)["still_champion"][-1]


curve = survival(reigns)
pl.DataFrame({"years": [1, 2, 3, 5], "still_champion": [round(still_champion(curve, y), 2) for y in (1, 2, 3, 5)]})
```




    shape: (4, 2)
    ┌───────┬────────────────┐
    │ years ┆ still_champion │
    │ ---   ┆ ---            │
    │ i64   ┆ f64            │
    ╞═══════╪════════════════╡
    │ 1     ┆ 0.5            │
    │ 2     ┆ 0.23           │
    │ 3     ┆ 0.11           │
    │ 5     ┆ 0.03           │
    └───────┴────────────────┘



### 3. Has it changed?

Try the same curve on the reigns that began before and after 2010. If they agree, the odds are safe to use for a new champion.


```python
early = survival(reigns.filter(pl.col("begins").dt.year() < 2010))
late = survival(reigns.filter(pl.col("begins").dt.year() >= 2010))
pl.DataFrame(
    {
        "years": [1, 2, 3, 5],
        "began_1990_to_2009": [round(still_champion(early, y), 2) for y in (1, 2, 3, 5)],
        "began_since_2010": [round(still_champion(late, y), 2) for y in (1, 2, 3, 5)],
    }
)
```




    shape: (4, 3)
    ┌───────┬────────────────────┬──────────────────┐
    │ years ┆ began_1990_to_2009 ┆ began_since_2010 │
    │ ---   ┆ ---                ┆ ---              │
    │ i64   ┆ f64                ┆ f64              │
    ╞═══════╪════════════════════╪══════════════════╡
    │ 1     ┆ 0.5                ┆ 0.5              │
    │ 2     ┆ 0.23               ┆ 0.22             │
    │ 3     ┆ 0.11               ┆ 0.11             │
    │ 5     ┆ 0.03               ┆ 0.02             │
    └───────┴────────────────────┴──────────────────┘



### 4. The chart


```python
fig, ax = plt.subplots(figsize=(8, 4.5))
for table, color, label in ((early, "#999999", "Began 1990 to 2009"), (late, "#b2182b", "Began since 2010")):
    shown = table.filter(pl.col("years") <= 8)
    ax.step([0, *shown["years"]], [100, *(shown["still_champion"] * 100)], where="post", color=color, linewidth=2, label=label)
ax.set_xlabel("Years since winning the belt")
ax.set_ylabel("Still champion (%)")
ax.set_ylim(0, 100)
ax.set_title("Half of world title reigns end within a year", loc="left", fontweight="bold")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](35_mma_boxing_intro_files/35_mma_boxing_intro_20_0.png)



**The answer:** plan on a one-year story. Half of these reigns were over within a year, fewer than one in four reached two years, and about one in
ten reached three. Reigns that began since 2010 follow almost the same curve as the ones before, for all the talk of champions fighting less
often. The famous exceptions, such as Bernard Hopkins and Wladimir Klitschko, are the two or three in a hundred who go past five years.

Two things this can't see. A reign that ended isn't always a loss: champions also give up a belt to change weight or are stripped of it, and
Open Boxing gives the reason for only a few. Ten of the WBA reigns ended because the boxer was moved up to the WBA's "Super" title, which is filed as a
separate belt. And one boxer with four belts counts four times here, once for each.

## Where to next

- Every function: [ESPN MMA](../mma/reference/site.md), [UFC](../mma/reference/ufc.md), [Open Boxing](../boxing/reference/open_boxing.md) and
  [Boxerbook](../boxing/reference/boxerbook.md).
- [Open Boxing](https://openboxing.org) is free to reuse under the MIT license. If you show data from Boxerbook, its terms ask for a visible
  credit with a link to [boxerbook.com](https://boxerbook.com). [Leagues' own feeds](../guides/families/league-feeds.md) lists what each source asks for.

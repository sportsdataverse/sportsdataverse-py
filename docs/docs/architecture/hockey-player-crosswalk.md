---
title: Hockey players across leagues
sidebar_label: Hockey players across leagues
sidebar_position: 7
description: "How hockey_player_crosswalk matches players of the NHL and 20 HockeyTech leagues, how sure it is, and how many players the leagues share."
---

# Hockey players across leagues

A player who goes from the OHL to the AHL to the NHL has three ids, because every league numbers its own players.
`hockey_player_crosswalk(seasons)` finds that they are one person, for the NHL and the 20 HockeyTech leagues.
`hockey_league_overlap()` then counts the players each pair of leagues shares, which is what a translation between
leagues ("what is a point in the OHL worth in the AHL?") has to be fitted on.

```python
from sportsdataverse.hockeytech import hockey_league_overlap, hockey_player_crosswalk

players = hockey_player_crosswalk(range(2022, 2027), leagues=["nhl", "ahl", "echl", "ohl"])
hockey_league_overlap(players, min_games=10)
```

## Birth dates stay inside the function

Most of these leagues are junior leagues, and many of their players are minors. The matching needs birth dates, so it
reads them from the leagues' feeds while it runs. No column it returns holds one, and none is stored in this repository:
the dates in the test fixture are random.

## The steps

Strictest first. A later step only joins two people when neither has another candidate and they never played the same
season of the same league under two ids.

| Step (`matched_on`) | Same | May differ |
|---|---|---|
| `name and birth date` | First name, last name and birth date, accents folded | Nothing |
| `first name differs` | Last name and birth date | The first name, by a short form, initials, a nickname or a slip: Matt, Matthew |
| `last name differs` | First name and birth date | The last name, by a slip or one part of a double name |
| `birth date differs` | Both names, position and shooting side, with at most two seasons between the records | One of year, month and day, or day and month swapped |

A birth date that would make a junior younger than 16 or older than 21 when the season ends is not used. The OJHL
has many of those: one of its records gave a player the birth date of an NHL forward of the same name.

## How sure it is

Nothing says who is who, so `tools/measure_hockey_crosswalk.py` checks the matches in two ways. The numbers cover
2009-10 to 2025-26: 91,897 league ids that belong to 60,514 people.

**Hometowns.** The matching does not use them. Two records of one person give the same hometown 73% of the time,
because feeds spell them differently. Two people born in the same year do so 0.5% of the time. Where a step falls
between the two tells how many of its matches are right. Brothers share a hometown, so the first-name step is judged on
the shooting side.

| Step | Matches | Judged on | Estimated right |
|---|---|---|---|
| Name and birth date | 28,650 | (the reference) | |
| First name differs | 1,451 | Shooting side | 96% ± 2 |
| Last name differs | 198 | Hometown | 92% ± 6 |
| Birth date differs | 1,084 | Hometown | 99% ± 2 |

**The NHL's career pages.** Each lists the seasons a player spent in other leagues. For 300 NHL players drawn at random,
the crosswalk has 1,628 of the 1,642 seasons listed in leagues it covers (99.1%), with every AHL season among them. It
has 11 seasons the pages do not list, mostly in junior leagues. Two earlier samples of 300 had shown which nicknames were
missing; this one was drawn after they were added, and nothing was changed because of it.

**What it cannot match.** 4,139 ids (4.5%) have no usable birth date and stay alone. The share is highest in the NOJHL
(19%), the OJHL (18%) and the MJHL (11%), so their overlaps are counted low. It is under 1% in the NHL, AHL, ECHL, OHL,
WHL, QMJHL, USHL and AJHL.

## What the leagues share

Players with 10 games or more in both leagues, 2009-10 to 2025-26. *Close together* means in the same season or one
season apart, which is what a translation can use.

| Leagues | Players | Close together | Same season |
|---|---|---|---|
| AHL and NHL | 1,881 | 1,853 | 1,508 |
| AHL and ECHL | 1,897 | 1,798 | 1,446 |
| GOJHL and OJHL | 958 | 819 | 185 |
| AHL and OHL | 697 | 571 | 21 |
| ECHL and SPHL | 590 | 544 | 374 |
| AJHL and BCHL | 577 | 538 | 233 |
| GOJHL and OHL | 547 | 505 | 188 |
| AHL and WHL | 621 | 496 | 26 |
| AJHL and SJHL | 483 | 456 | 203 |
| OHL and OJHL | 474 | 425 | 131 |
| BCHL and USHL | 444 | 407 | 105 |

- **The AHL is the hinge.** The NHL shares 1,853 players close together with the AHL, 105 with the OHL, 88 with the WHL and
  41 with the QMJHL. A junior league reaches the NHL through the AHL.
- **Every league but two can be chained to the NHL** through pairs that share at least 100 players close together: 42 of
  the 164 pairs with anyone in common. The two are the PWHL, which shares nobody with the men's leagues, and the CHL feed,
  which only has the Memorial Cup.
- **The USHL shares 340 players with the NHL and only 3 close together.** Most go through college hockey first, which is
  not in the crosswalk.

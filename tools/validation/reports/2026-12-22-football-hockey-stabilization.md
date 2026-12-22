# How much play a football or hockey rate needs before it means something

Register: ACC-2026-0201, T1.1. Rules fixed beforehand in
[`2026-12-22-stabilization-and-conformal-prereg.md`](../specs/2026-12-22-stabilization-and-conformal-prereg.md). A study:
no published table, floor or gate changes.

## Result

Of 72 rates, 47 have a minimum sample that held up on seasons the fit never saw. Six have one that did not, and 19
never reach half signal inside one season.

- **Quarterbacks.** NFL EPA per dropback needs about 480 dropbacks on 2010-2019 and 210 on 2020-2025; success rate 310
  and 170. In college both sit between 230 and 330. Interception rate never settles in either league.
- **The published floors are low for most rates.** Over a full season the NFL passing floor (238 dropbacks) reaches
  half signal for EPA, success, sack rate and yards per attempt, and the rushing floor (106 carries) only for EPA per
  carry. The receiving floors reach it for nothing: 32 NFL targets against 42 for catch rate and 62 for yards per target,
  22 college targets against 47 for catch rate. In college only sack rate gets there. Players near the floor are ranked
  mostly on noise in the other rates.
- **NFL defense barely repeats inside a season on these rates.** EPA and yards allowed per play took 800 to 960 plays on
  2010-2019 and never settled on 2020-2025. Stuff rate is the exception. College defenses do settle, apart from EPA
  allowed per pass.
- **Hockey volume settles fast and finishing does not.** Hits take under an hour of ice time, shots 2 to 3 hours, points
  5 to 7, goals 12 to 17. No shooting or save percentage held up, for players,
  goalies or teams; only forwards' shooting settled at all, at 221 shots on 2011-2020.

## How to read the table

"Half signal at" is the sample where two halves of a season agree at r = 0.5; r = 0.7 needs 2.33 times as much. The range
resamples player-seasons or team-seasons 200 times. "Never" means past twice the largest sample seen, with the unclipped fit
in brackets. "Published floor" is the qualifying floor over a full season (17 NFL games, 12 college) against the test
seasons' number. The verdict is the reliability on the test seasons at the minimum set on the training seasons: 0.40 holds, 1/3
to 0.40 is weak, under that fails.

A "fails (0.00)" here always means the test-season fit was "never". Three of the six (college EPA per carry, ~217; college
yards per target, ~83; NHL forward shooting, ~249) only just passed the cap, so read those as unproven. College EPA
allowed per pass (~484 against a cap of 413) and the two NFL defensive rates (~1,460 against 974) are clearly past it.

| league | table | rate | unit | half signal at (90% range) | test seasons | published floor | verdict |
|---|---|---|---|---|---|---|---|
| nfl | passing | epa_per_dropback | dropbacks | 477 (319 to never) | 209 (149 to 321) | 238, enough | holds (0.70) |
| nfl | passing | success_rate | dropbacks | 313 (221 to 462) | 174 (124 to 253) | 238, enough | holds (0.65) |
| nfl | passing | sack_rate | dropbacks | 319 (225 to 463) | 215 (145 to 317) | 238, enough | holds (0.60) |
| nfl | passing | comp_pct | Att | 330 (244 to 482) | 336 (215 to never) | 238, short | holds (0.50) |
| nfl | passing | yards_per_att | Att | never (~635) (379 to never) | 195 (143 to 294) | 238, enough | never settles |
| nfl | passing | cpoe | cpoe_att | 312 (227 to 456) | 245 (166 to 352) | 238, short | holds (0.57) |
| nfl | passing | td_rate | Att | never (~571) (350 to never) | 288 (194 to 447) | 238, short | never settles |
| nfl | passing | int_rate | Att | never (~1793) (never to never) | never (~52875) (never to never) | 238, short | never settles |
| nfl | rushing | epa_per_carry | Car | 246 (143 to never) | 99.5 (68 to 167) | 106, enough | holds (0.72) |
| nfl | rushing | success_rate | Car | 181 (122 to never) | 123 (75.6 to never) | 106, short | holds (0.61) |
| nfl | rushing | yards_per_carry | Car | 242 (160 to never) | 209 (142 to never) | 106, short | holds (0.54) |
| nfl | receiving | epa_per_target | Tar | never (~241) (never to never) | 116 (85.7 to never) | 32, short | never settles |
| nfl | receiving | success_rate | Tar | never (~163) (127 to never) | 84.1 (68.7 to 111) | 32, short | never settles |
| nfl | receiving | yards_per_target | Tar | never (~199) (143 to never) | 62.3 (50.3 to 79.6) | 32, short | never settles |
| nfl | receiving | catch_rate | Tar | 44.4 (37.9 to 50.8) | 42.1 (35.1 to 50.3) | 32, short | holds (0.52) |
| nfl | team | off_epa_per_play | scrimmage_plays | 398 (295 to 555) | 309 (230 to 409) |  | holds (0.56) |
| nfl | team | off_yards_per_play | scrimmage_plays | 547 (400 to 805) | 282 (219 to 374) |  | holds (0.66) |
| nfl | team | off_epa_per_pass | passes | 306 (226 to 426) | 238 (170 to 339) |  | holds (0.57) |
| nfl | team | off_epa_per_rush | rushes | never (~526) (336 to never) | 341 (218 to never) |  | never settles |
| nfl | team | off_stuff_rate | rushes | never (~498) (328 to never) | never (~871) (426 to never) |  | never settles |
| nfl | team | off_opportunity_rate | rushes | never (~470) (295 to never) | 401 (260 to never) |  | never settles |
| nfl | team | def_epa_per_play | o_scrimmage_plays | 814 (570 to never) | never (~1471) (874 to never) |  | fails (0.00) |
| nfl | team | def_yards_per_play | o_scrimmage_plays | 959 (695 to never) | never (~1453) (855 to never) |  | fails (0.00) |
| nfl | team | def_epa_per_pass | o_passes | never (~790) (512 to never) | never (~1394) (never to never) |  | never settles |
| nfl | team | def_epa_per_rush | o_rushes | never (~613) (389 to never) | never (~1016) (never to never) |  | never settles |
| nfl | team | def_stuff_rate | o_rushes | 339 (239 to never) | 415 (247 to never) |  | holds (0.45) |
| nfl | team | def_opportunity_rate | o_rushes | never (~634) (407 to never) | never (~789) (423 to never) |  | never settles |
| cfb | passing | epa_per_dropback | dropbacks | 283 (214 to 384) | 331 (235 to never) | 168, short | holds (0.47) |
| cfb | passing | success_rate | dropbacks | 228 (178 to 299) | 240 (184 to 333) | 168, short | holds (0.49) |
| cfb | passing | sack_rate | dropbacks | 224 (185 to 277) | 161 (128 to 201) | 168, enough | holds (0.59) |
| cfb | passing | comp_pct | Att | 187 (154 to 239) | 204 (162 to 274) | 168, short | holds (0.48) |
| cfb | passing | yards_per_att | Att | 189 (146 to 255) | 226 (175 to 291) | 168, short | holds (0.46) |
| cfb | passing | cpoe | cpoe_att | 194 (156 to 249) | 234 (184 to 319) | 168, short | holds (0.46) |
| cfb | passing | td_rate | Att | 284 (212 to never) | 349 (253 to never) | 168, short | holds (0.45) |
| cfb | passing | int_rate | Att | never (~2165) (never to never) | never (~2677) (never to never) | 168, short | never settles |
| cfb | rushing | epa_per_carry | Car | 162 (133 to 205) | never (~217) (166 to never) | 75, short | fails (0.00) |
| cfb | rushing | success_rate | Car | 141 (121 to 172) | 144 (120 to 183) | 75, short | holds (0.51) |
| cfb | rushing | yards_per_carry | Car | 67.9 (57.9 to 80.3) | 89.2 (71.9 to 112) | 75, short | holds (0.43) |
| cfb | receiving | epa_per_target | Tar | never (~130) (102 to never) | never (~106) (63.6 to never) | 22, short | never settles |
| cfb | receiving | success_rate | Tar | never (~114) (92 to never) | 80.7 (55.4 to never) | 22, short | never settles |
| cfb | receiving | yards_per_target | Tar | 82 (68.4 to 98.9) | never (~83) (58.8 to never) | 22, short | fails (0.00) |
| cfb | receiving | catch_rate | Tar | 61.2 (53.2 to 71.5) | 46.9 (35.5 to 67.2) | 22, short | holds (0.57) |
| cfb | team | off_epa_per_play | scrimmage_plays | 355 (297 to 434) | 333 (274 to 410) |  | holds (0.52) |
| cfb | team | off_yards_per_play | scrimmage_plays | 357 (299 to 432) | 380 (304 to 479) |  | holds (0.49) |
| cfb | team | off_epa_per_pass | passes | 224 (187 to 283) | 247 (199 to 318) |  | holds (0.48) |
| cfb | team | off_epa_per_rush | rushes | 364 (278 to 469) | 370 (274 to never) |  | holds (0.50) |
| cfb | team | off_stuff_rate | rushes | 364 (282 to 480) | 381 (287 to never) |  | holds (0.49) |
| cfb | team | off_opportunity_rate | rushes | 336 (275 to 433) | 287 (225 to 368) |  | holds (0.54) |
| cfb | team | def_epa_per_play | o_scrimmage_plays | 464 (381 to 574) | 519 (418 to 669) |  | holds (0.48) |
| cfb | team | def_yards_per_play | o_scrimmage_plays | 476 (391 to 601) | 437 (357 to 548) |  | holds (0.52) |
| cfb | team | def_epa_per_pass | o_passes | 373 (297 to never) | never (~484) (354 to never) |  | fails (0.00) |
| cfb | team | def_epa_per_rush | o_rushes | 412 (320 to never) | 366 (287 to never) |  | holds (0.53) |
| cfb | team | def_stuff_rate | o_rushes | 222 (183 to 263) | 258 (207 to 326) |  | holds (0.47) |
| cfb | team | def_opportunity_rate | o_rushes | 347 (284 to 466) | 284 (217 to 382) |  | holds (0.55) |
| nhl | skater_F | goals_per_60 | hours | 12.2 (10.9 to 13.8) | 12.1 (10.4 to 14) |  | holds (0.52) |
| nhl | skater_F | points_per_60 | hours | 5.92 (5.42 to 6.41) | 4.72 (4.3 to 5.27) |  | holds (0.56) |
| nhl | skater_F | shots_per_60 | hours | 2.26 (2.11 to 2.46) | 2.15 (1.96 to 2.34) |  | holds (0.58) |
| nhl | skater_F | hits_per_60 | hours | 0.377 (0.346 to 0.406) | 0.33 (0.305 to 0.354) |  | holds (0.75) |
| nhl | skater_F | blocks_per_60 | hours | 3.07 (2.81 to 3.35) | 3.1 (2.74 to 3.4) |  | holds (0.56) |
| nhl | skater_F | shooting_pct | shots_on_goal | 221 (183 to never) | never (~249) (201 to never) |  | fails (0.00) |
| nhl | skater_D | goals_per_60 | hours | 17.2 (14.2 to 20.2) | 16.1 (12.5 to 20.2) |  | holds (0.53) |
| nhl | skater_D | points_per_60 | hours | 6.59 (5.73 to 7.58) | 5.49 (4.8 to 6.26) |  | holds (0.56) |
| nhl | skater_D | shots_per_60 | hours | 2.5 (2.27 to 2.76) | 2.96 (2.62 to 3.32) |  | holds (0.50) |
| nhl | skater_D | hits_per_60 | hours | 0.784 (0.721 to 0.858) | 0.613 (0.549 to 0.686) |  | holds (0.62) |
| nhl | skater_D | blocks_per_60 | hours | 3.51 (3.19 to 3.86) | 3.55 (3.08 to 4.08) |  | holds (0.53) |
| nhl | skater_D | shooting_pct | shots_on_goal | never (~296) (never to never) | never (~243) (never to never) |  | never settles |
| nhl | goalie | save_pct | shots_against | never (~8604) (never to never) | never (~5725) (never to never) |  | never settles |
| nhl | nhl_team | goals_per_game | games | 48.8 (36 to 67.9) | 37 (25.7 to 52.1) |  | holds (0.57) |
| nhl | nhl_team | goals_against_per_game | games | 64 (43.7 to never) | 38.8 (28.3 to 56.9) |  | holds (0.63) |
| nhl | nhl_team | shot_share | shots_both | 699 (543 to 889) | 470 (361 to 613) |  | holds (0.60) |
| nhl | nhl_team | shooting_pct | shots_on_goal | never (~2619) (1723 to never) | never (~2597) (1571 to never) |  | never settles |
| nhl | nhl_team | save_pct | o_shots_on_goal | never (~3741) (2252 to never) | never (~3908) (2144 to never) |  | never settles |

## Change made after the first run

The first run gave a strange college yards-per-play curve (half signal at 778 plays on offense, never on defense). The cause is
two impossible team-games in the published `espn_cfb_adv_team`:

- UConn at Virginia, 2017 (game 400937467): 11,571 yards. ESPN's text reads "Personal Foul (11131 Yards)", and the parser
  takes it as the play's yards.
- Arkansas, 2014 (game 400547851): 1,091 yards, against 502 rushing plus passing.

The team table now drops a game when total yards sit more than 200 from rushing plus passing yards, which is
those two of 20,590 rows. No NFL row comes near it (largest gap 155). Yards per play then needs 357 plays on offense and
476 on defense. Offense "holds" with or without the change; defense goes from "never settles" to "holds". The published
rows are unchanged: correcting them is a college football reprocess, which is on hold.

## Limits

- College receiving rates cover targets that name a receiver, about 78% of attempts. The holdout is 2025 alone, because
  the feed left the receiver off most incompletions in 2021-2024.
- Rates are not adjusted for opponent, so some of what repeats is schedule.
- 72 rates were read at once, so a few verdicts near a line would flip on other seasons. The ranges show which.
- Player populations are those over the published floors, plus 400 minutes (skaters) and 500 shots against (goalies), which
  are this study's own.

## Rerun

`uv run python -m tools.fit_football_hockey_stabilization --data /tmp/stab --write`. Curves:
`tests/fixtures/stabilization/football_hockey_fits.csv`.

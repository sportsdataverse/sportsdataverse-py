<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [overtime_feed](#overtime_feed)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# overtime_feed

ESPN college football summaries (`site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=<id>`),
each reduced to `boxscore`, `drives`, `gameInfo`, `header`, `pickcenter` and `scoringPlays` (the `trimmed` form in
`../README.md`; the whole game is kept) and named `<id>_trimmed.json.gz`. `tests/cfb/test_cfb_overtime_feed.py` reads
them; its docstring says what each game's overtime feed gets wrong.

| Game | Source |
|---|---|
| 401641021, 400869820, 401282717, 401426542, 400787460, 263630135, 262430066, 323152633, 293250087, 312742426, 272860096, 252600228 | `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`, read from its `main` branch 2026-12-20 |

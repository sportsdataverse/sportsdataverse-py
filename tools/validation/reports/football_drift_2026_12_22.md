<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Football release replay, December 22, 2026](#football-release-replay-december-22-2026)
  - [Reproduce](#reproduce)
  - [Participant evidence](#participant-evidence)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Football release replay, December 22, 2026

[Issue #415](https://github.com/sportsdataverse/sportsdataverse-py/issues/415) compares published seasons.
A parser repair does not change an asset already in a release.

## Reproduce

Download the annual Parquet files from the three release tags of
[sportsdataverse-data](https://github.com/sportsdataverse/sportsdataverse-data/releases).
Put each group in its own directory named after the tag, then run

```sh
python -m tools.validation.football_drift "$ROOT" > findings.jsonl
```

Each file gets a row count followed by any schema and definitional findings. A finding carries the rule,
the full count, and a bounded sample of keys and evidence. The script reads one season at a time.
It is a diagnostic. The full validation workflow also checks parity and other contracts.

| Tag | Season assets | Rows | Definitional errors by season | Schema errors |
| --- | ---: | ---: | ---: | ---: |
| nfl_model_pbp | 28 (1999–2026) | 1,264,845 | 36 | 0 |
| espn_cfb_model_pbp | 23 (2004–2026) | 3,430,503 | 26 | 0 |
| espn_nfl_adv_team | 7 (2020–2026) | 3,934 | 0 | 0 |

The four first-down fields from the issue are now in the NFL team contract. The CFB cron pools seasons,
so the same 26 season findings appear as five rules. One completion lacks the pass flag. Six downs, eight
distances and four field positions fail their bounds. Sixty-two passes lack a passer.

## Participant evidence

In 1999, 169 NFL passer, 101 rusher and 142 receiver violations have a bracketed number in the relevant role
in the description. A number alone cannot supply a name. The report keeps the errors and shows the count
under `locator.numeric_role_tokens`. Other missing participants and name mismatches remain open.

Of the 62 CFB passer rows, 28 start with numeric role markers. The remaining cases were checked against
`cfb/json/raw` in [cfbfastR-cfb-raw](https://github.com/sportsdataverse/cfbfastR-cfb-raw/tree/8635008a8cc/cfb/json/raw).

- 400795589 has 32 plays spelling the name Esayah Obad0. The passing box gives Esayah Obado 16 completions
  on 27 attempts. The other five plays were sacks. Keep the distinct IDs in the participant feed and box.
- 313350058237 names Geno Smith after a rush clause. The offense's passing box confirms the name.
- 401279833101877708 already yields Will McElvain on a fresh parse.

On December 23 the replay split the NFL name mismatches by source. The 2001 and 2002
backfills have 13,453 role names with a space after the initial whose compact spelling
occurs in the play. The 188 role findings from 2010 and 2011 have the literal placeholder
`*** play under review ***`. The lone 2014 receiver mismatch is a spike in 2014_09_NO_CAR
at play 1995. Preserve that discrepancy until the credited target can be verified.

The reviewed 1999 ledger in [nfl-data #136](https://github.com/sportsdataverse/nfl-data/pull/136)
reconciles all 444 role findings across 366 plays when applied to the published rows, including
19 touchdowns and 13 placeholder rusher IDs. This verifies the repair locally. The release
still needs a separate rebuild. A fresh check of all 25 annual `espn_nfl_adv_team` files
(2002–26, 13,524 rows) found zero schema violations. The four first-down counts flagged
by the cron are already Int64 in the contract.

Do not suppress a rule based on this report. Recheck fresh assets after a producer rebuild.

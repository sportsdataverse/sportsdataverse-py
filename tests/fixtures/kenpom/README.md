<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [kenpom fixtures](#kenpom-fixtures)
  - [Returns-table captures (2026-10-07)](#returns-table-captures-2026-10-07)
  - [Re-captures (2026-12-15)](#re-captures-2026-12-15)
  - [Logged-out page (2026-10-19)](#logged-out-page-2026-10-19)
  - [Lapsed-subscription notice (reconstructed, 2026-12-15)](#lapsed-subscription-notice-reconstructed-2026-12-15)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# kenpom fixtures

| File | Provenance |
|---|---|
| `ratings_2025.trim.html` | `GET https://kenpom.com/index.php?y=2025`, captured 2026-09-02 with a live subscription. **Trimmed**: 3 of the page's 10 `<thead>` blocks and the first 8 `<tbody>` rows; nothing else modified. |

The trim keeps what the tests need and nothing more. KenPom is subscription
content, so only enough rows to pin parsing behavior are committed.

Why 3 `<thead>` blocks: KenPom re-renders its 2-row header roughly every 40 data
rows as **10 separate `<thead>` elements in one table**, so `pandas.read_html`
reports a **20-level** MultiIndex on the live page. Three blocks reproduce the
same bug class (6 levels, group/name labels repeating non-adjacently) at a
fraction of the size. The rows include a seeded team (`"Duke 1"`) and a blank
separator row.

## Returns-table captures (2026-10-07)

One page per endpoint, captured with a live subscription by `tools/codegen/capture_fixtures.py`
and stored as the wrapper's raw HTML string. Same rule as above: each page is cut to a minimal
excerpt -- `<script>`/`<style>` removed and every table body capped at 3 rows (40 for `conference`, `efficiency`, `foul_trouble`, `four_factors`, `point_distribution`, whose
header re-renders every ~40 rows; `team` keeps its scripts, which carry its depth chart) -- and
the trim was kept only where the endpoint's parser returns exactly the columns it returns on the
full page. The logged-in bar is blanked in every page (2026-12-15): `REDACTED` replaces Cloudflare's
obfuscated account e-mail (`data-cfemail`, reversible), the favorite team and the subscription's expiry
date. `tests/test_fixture_privacy.py` fails on a page whose bar is not blanked this way.

| file | URL |
|---|---|
| `archive_ratings.json` | `https://kenpom.com/archive.php?d=2025-02-01` |
| `arenas.json` | `https://kenpom.com/arenas.php?y=2025` |
| `box.json` | `https://kenpom.com/box.php?g=1097&y=2025` |
| `coach_history.json` | `https://kenpom.com/history.php?c=Jon+Scheyer` |
| `conference.json` | `https://kenpom.com/conf.php?c=ACC&y=2025` |
| `conference_history.json` | `https://kenpom.com/confhistory.php?c=ACC` |
| `conference_stats.json` | `https://kenpom.com/confstats.php?y=2025` |
| `efficiency.json` | `https://kenpom.com/summary.php?y=2025` |
| `fan_match.json` | `https://kenpom.com/fanmatch.php?d=2025-02-01` |
| `foul_trouble.json` | `https://kenpom.com/foul_trouble.php?y=2025` |
| `four_factors.json` | `https://kenpom.com/stats.php?y=2025` |
| `game_attributes.json` | `https://kenpom.com/game_attrs.php?y=2025&s=Excitement` |
| `game_plan.json` | `https://kenpom.com/gameplan.php?team=Duke&y=2025` |
| `height.json` | `https://kenpom.com/height.php?y=2025` |
| `home_court_advantage.json` | `https://kenpom.com/hca.php` |
| `kpoy.json` | `https://kenpom.com/kpoy.php?y=2025` |
| `officials.json` | `https://kenpom.com/officials.php?y=2025` |
| `opponent_tracker.json` | `https://kenpom.com/opptracker.php?team=Duke&y=2025&t=o` |
| `player_career.json` | `https://kenpom.com/player.php?p=51234` |
| `player_stats.json` | `https://kenpom.com/playerstats.php?y=2025&s=eFG` |
| `point_distribution.json` | `https://kenpom.com/pointdist.php?y=2025` |
| `program_ratings.json` | `https://kenpom.com/programs.php` |
| `ratings.json` | `https://kenpom.com/index.php?y=2025` |
| `referee.json` | `https://kenpom.com/referee.php?r=714294&y=2025` |
| `team.json` | `https://kenpom.com/team.php?team=Duke&y=2025` |
| `team_history.json` | `https://kenpom.com/history.php?t=Duke` |
| `team_players_expanded.json` | `https://kenpom.com/player-expanded.php?team=Duke&y=2025` |
| `team_stats.json` | `https://kenpom.com/teamstats.php?y=2025&od=o` |
| `trends.json` | `https://kenpom.com/trends.php` |

## Re-captures (2026-12-15)

A live sweep of every wrapper (one request at a time, 2 s apart, after the subscription was renewed) found
these replies changed shape, so they were re-captured the same way. `efficiency` now repeats its header as
`<thead>` blocks inside the `<tbody>`, so its trim keeps the first two repeats with 3 rows after each (a flat
40-row cap no longer reproduces the full page's columns).

| file | URL | why |
|---|---|---|
| `win_probability.json` | `https://kenpom.com/winprob.php?g=3577&y=2025` | new: Kansas at Baylor, 2025-02-01, `<title>Win probability graph</title>`; keeps only the `var dataset` script `parse_kenpom_win_probability` reads |
| `efficiency.json` | `https://kenpom.com/summary.php?y=2025` | column set changed (`avg_poss_length_off_rk`, `tempo_adjusted_rk_rk`) |
| `team.json` | `https://kenpom.com/team.php?team=Duke&y=2025` | depth chart gained `number`; 8 rows per table kept (the jersey tests read 8), and the jersey cell now uses single-quoted `style` |
| `player_career.json` | `https://kenpom.com/player.php?p=51234` | schedule tables gained `fd_s` / `fd_s_rk`, lost `pf_rk` |
| `box.json` | `https://kenpom.com/box.php?g=1097&y=2025` | player tables gained `fd_s` |
| `team_history.json` | `https://kenpom.com/history.php?t=Duke` | gained `offense_2_pad` / `defense_2_pad` |
| `coach_history.json` | `https://kenpom.com/history.php?c=Jon+Scheyer` | gained `offense_2_pad` / `defense_2_pad` |
| `game_attributes.json` | `https://kenpom.com/game_attrs.php?y=2025&s=Excitement` | the old example slug `ThrillScore` is not one KenPom serves: it answered the current season's Excitement list |

## Logged-out page (2026-10-19)

| file | source | notes |
|---|---|---|
| `summary_logged_out.html` | `GET https://kenpom.com/summary.php?y=2025` with no session cookie, the package's own `User-Agent` and `Referer`; HTTP 200, `text/html`, 35,142 bytes, redirected to `register-kenpom.php?frompage=1`; captured 2026-10-19 from a residential IP | What a dead or superseded KenPom session gets for any member page (A-M19): the subscription/login page, with the `email` + `password` login form and no data table. Byte-for-byte except the per-request `idempotency` form value and the two Stripe publishable keys, replaced with `REDACTED`. Used by `tests/mbb/test_kenpom.py`: `get_html` must raise `AssetFetchError` on it instead of returning it for `parse_kenpom_page` to read as an empty answer. |

## Lapsed-subscription notice (reconstructed, 2026-12-15)

| file | source | notes |
|---|---|---|
| `subscription_lapsed_notice.html` | **Not a byte capture.** Built by hand from the page `kenpom.com/winprob.php?g=3577&y=2025` (and every other member page) served on 2026-12-15 to a logged-in account whose subscription had expired: HTTP 200, 23-34 KB, no `<title>` text, no data table, no `password` input. The raw page was not kept (it carried account details) | Keeps only the parts seen on that page: the `logged-in` bar (e-mail, favorite team and expiry date as `REDACTED`), the notice sentences "The page you are requesting is available to active subscribers only." and the renewal offer, and the `form-area` / `payment-form` / `card-element` / `card-errors` / `submit-button` ids of the renewal form. `get_html` must raise `AssetFetchError` on it (`KENPOM.lapsed_marker`) instead of letting it parse to `{}`. |

"""The model write-ups (``docs/docs/guides/models/``) quote the saved results, not numbers typed once.

Each check builds a line of the page from the committed evidence of that model. After a refit the evidence changes, the
line no longer matches, and the page has to be brought up to date in the same pull request.
"""

from __future__ import annotations

import functools
import importlib
import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from sportsdataverse.pwhl import pwhl_in_game_win_prob
from sportsdataverse.wnba import wnba_in_game_win_prob

pytestmark = pytest.mark.guard

ROOT = Path(__file__).resolve().parents[1]
PAGES = ROOT / "docs" / "docs" / "guides" / "models"
WRITE_UPS = (
    "basketball-live-win-probability",
    "possession-value",
    "current-player-impact",
    "mlb-player-value",
    "pwhl-live-win-probability",
    "nba-shot-making",
    "nba-chance-of-playing",
    "college-blended-rating",
    "minor-league-hockey-xg",
)

#: A WNBA tip-off: no score, all 40 minutes left, the away team's play.
_TIP = pl.DataFrame(
    {"start_game_seconds_remaining": [2400], "home_score": [0], "away_score": [0], "team_id": [2], "home_team_id": [1]}
)


def _read(path: str) -> Any:
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def _page(name: str) -> str:
    """The page with every run of whitespace as one space, so a wrapped line still matches."""
    return " ".join((PAGES / f"{name}.md").read_text(encoding="utf-8").split())


def _range(ci: list[float], places: int, scale: float = 1.0) -> str:
    return f"({ci[0] * scale:.{places}f} to {ci[1] * scale:.{places}f})"


def _row(*cells: object) -> str:
    return "| " + " | ".join(str(c) for c in cells) + " |"


def _nba_formula_against_its_trees() -> Iterator[str]:
    """The two comparison tables, the lopsided-start example and the two checks the formula missed."""
    design = _read("tools/models/nba_prediction/in_game_wp_nba_design.json")
    seasons = {"2026": "2025-26", "2027": "2026-27 through late December", "2024": "2023-24"}
    gaps = design["calibration"]["largest_gap"]
    for season, label in seasons.items():
        d = design["against_the_shipped_booster"][season]
        change = f"{d['difference']:.3f} ({2 * d['se']:.3f})"
        yield _row(label, f"{d['games']:,}", f"{d['new']:.3f}", f"{d['old']:.3f}", change)
        gap = gaps[season]
        yield _row(label, f"{gap['games']:,}", f"{gap['formula'] * 100:.1f}", f"{gap['booster'] * 100:.1f}")
    pooled = design["calibration"]["largest_gap_pooled"]
    games = sum(g["games"] for g in gaps.values())
    yield _row("All three", f"{games:,}", f"{pooled['formula'] * 100:.1f}", f"{pooled['booster'] * 100:.1f}")
    old, new = (design[k]["underdog_up_25_5_min"] for k in ("shipped_booster_shape", "formula_shape"))
    assert new > 0.99
    yield f"a 10% underdog up 25 with five minutes left still showed {old:.0%}. The formula shows over 99%."
    assert design["check_1_passed"] is False
    limit, reached = design["check_1_limit"], design["against_the_shipped_booster"]["2026"]["difference_plus_2se"]
    yield f"It had to rule out being worse by more than {limit}. It could only rule out {reached:.3f}."
    sample, most = design["calibration"]["old_sample_399_games"], design["calibration"]["limit"]
    assert sample["booster"] <= most < sample["formula"]
    yield f"Its largest gap was {sample['formula'] * 100:.1f} points, over the limit of {most * 100:.0f}."
    yield f"The trees passed at {sample['booster'] * 100:.1f}."
    chance = design["calibration"]["share_over_the_limit_by_chance"]
    assert min(chance["399_games_every_play"], chance["399_games_every_30th_play"]) > 0.6
    assert 0.45 < chance["478_games_every_play"] < 0.55


def _wnba_opening_band() -> Iterator[str]:
    """The band the WNBA booster opens in, the start that caused it and the formula that waits for 2027."""
    design = _read("tools/models/nba_prediction/in_game_wp_wnba_design.json")
    weekly = design["starts"]["weekly"]
    yield f"starts of 80% or more said {weekly['said']:.1%} and won {weekly['won']:.1%}"
    looks = design["second_look_rated_start"]
    assert [n for n, r in looks.items() if r["passes_every_shape_check"]] == [next(iter(looks))] == ["formula"]
    assert not any(r["passes_every_shape_check"] for r in design["first_look_weekly_start"].values())
    for run in [*looks.values(), *design["first_look_weekly_start"].values()]:  # the rule in the script's docstring
        within = all(
            f["largest_opening_gap"] <= 0.06
            and f["underdog_up_25_5_min"] >= 0.95
            and f["favorite_down_25_5_min"] <= 0.05
            for f in run["folds"].values()
        )
        assert run["passes_every_shape_check"] is within
    formula = looks["formula"]
    assert formula["difference_plus_2se"] < 0
    assert max(f["largest_opening_gap"] for f in formula["folds"].values()) < 0.03
    yield "opens within 3 points of any start and did better on four past seasons"
    assert len(formula["folds"]) == 4
    served = looks["booster_as_served_today"]["folds"]
    assert sum(formula["folds"][s]["largest_gap"] > served[s]["largest_gap"] for s in served) == 3
    yield "in three of them its largest calibration gap was a little bigger"
    yield "Give it a good pregame number of 95% and it still opens at 80%"
    yield f"(log loss {formula['new']:.3f} against {formula['old']:.3f})"
    opening = [
        wnba_in_game_win_prob(_TIP, start)["home_win_prob"][0] for start in (0.001, 0.03, 0.5, 0.8, 0.95, 0.97, 0.999)
    ]
    assert opening == sorted(opening)
    assert 0.095 < opening[0]
    assert opening[4] == pytest.approx(0.80, abs=0.005) == opening[-1]


def _live_win_probability() -> Iterator[str]:
    folder = {"nba": "nba", "wnba": "nba", "mbb": "mbb", "wbb": "mbb"}
    cards = {lg: _read(f"sportsdataverse/{d}/models/{lg}_in_game_wp.card.json") for lg, d in folder.items()}
    names = {"nba": "NBA", "wnba": "WNBA", "mbb": "Men's college", "wbb": "Women's college"}
    for lg, seasons in {
        "nba": "2013 to 2023 and 2025",
        "wnba": "2021 to 2024",
        "mbb": "2022, 2023, 2025",
        "wbb": "2022, 2023, 2025",
    }.items():
        fitted = cards[lg]["training_seasons"]
        years = [int(y) for y in re.findall(r"\d{4}", seasons)]
        assert fitted == ([*range(years[0], years[1] + 1), *years[2:]] if "to" in seasons else years)
        plays = f"{cards[lg]['n_training_rows']:,} plays" + (", each game counted once" if lg == "nba" else "")
        yield _row(names[lg], f"{seasons} ({plays})", cards[lg]["holdout_seasons"][0])
    line, rating, home = "Betting line", "Team rating", "Home court only"
    for lg, key, label in [
        ("nba", "line_or_hfa", line),
        ("nba", "lineless_rated", rating),
        ("nba", "lineless_hfa", home),
        ("wnba", "line_or_rated", rating),
        ("wnba", "line_or_hfa", home),
        ("mbb", "rated", rating),
        ("mbb", "hfa", home),
        ("wbb", "rated", rating),
        ("wbb", "hfa", home),
    ]:
        block = cards[lg]["holdout_metrics"][key]
        live = block["live"]
        scores = f"{live['brier']:.3f}", f"{live['log_loss']:.3f}", f"{live['calibration_slope']:.2f}"
        yield _row(names[lg], label, f"{block['games']:,}", *scores)
    # the WNBA's "home court only" row is that only while the release has no WNBA betting lines
    assert cards["wnba"]["pregame_prior"]["gate"]["games_with_line"] == 0
    for lg in ("mbb", "wbb"):
        holdout = _read(f"tools/models/mbb_prediction/in_game_wp_{lg}_holdout.json")["holdout"]
        for key, label in (("rated_prior", rating), ("hfa_prior", home)):
            gap = holdout[key]["refit_vs_naive"]
            cells = [f"{gap[m]['delta']:.4f} {_range(gap[m]['ci95'], 4)}" for m in ("brier", "log_loss")]
            yield _row(names[lg], label, *cells)
    yield f"lowers the Brier score by {-cards['mbb']['rated_minus_hfa_in_game']['holdout']['brier']['delta']:.4f}"
    fit = cards["wnba"]["fit_holdout"]
    yield f"from {fit['baseline']['log_loss']:.3f} to {fit['refit']['log_loss']:.3f} (home court only)"
    yield from _nba_formula_against_its_trees()
    yield from _wnba_opening_band()
    nba = cards["nba"]["holdout_metrics"]["line_or_hfa"]
    for period, label in {"1": "1st", "2": "2nd", "3": "3rd", "4": "4th", "ot": "Overtime"}.items():
        by = nba["by_period"][period]
        yield _row(label, f"{by['n']:,}", f"{by['brier']:.3f}")
    extra, women = nba["by_period"]["ot"], cards["wbb"]["holdout_metrics"]["rated"]["by_period"]["ot"]
    yield f"The calibration slope there is {extra['calibration_slope']:.2f}, from {extra['n']:,} plays"
    yield f"{women['calibration_slope']:.2f}, from {women['n']:,} plays, in the women's college game with a team rating"
    men, wnba = (
        cards[lg]["holdout_metrics"][k]["by_period"]["ot"] for lg, k in (("mbb", "rated"), ("wnba", "line_or_rated"))
    )
    yield f"The men's college model is closer ({men['calibration_slope']:.2f}), and {wnba['n']} plays are too few"
    # a check that a shipped model missed has to be on the page
    gates = {lg: cards[lg]["holdout_gate"]["by_prior"] for lg in ("mbb", "wbb")}
    missed = [
        (lg, p, k) for lg, g in gates.items() for p, checks in g.items() for k, v in checks.items() if not v["pass"]
    ]
    assert missed == [("mbb", "rated", "abs_citl:1")]
    first_half = gates["mbb"]["rated"]["abs_citl:1"]
    yield "The men's college model missed one of its checks"
    yield f"({first_half['shipped']:.3f} against {first_half['replaced']:.3f})"
    refit = _read("tools/models/mbb_prediction/in_game_wp_mbb_clock_refit.json")
    assert refit["adopted"] is False
    clock = refit["seasons"]["2026_holdout"]
    home_gap, rated_gap = (clock[p]["share_0_minus_shipped"]["brier"]["ci95"] for p in ("hfa_prior", "rated_prior"))
    assert home_gap[0] > 0, "the page says the refit did worse with home court only"
    assert rated_gap[0] < 0 < rated_gap[1], "the page says the refit tied with a team rating"
    clear = [d for d in nba["reliability_deciles"] if d["gap_ci"][0] > 0 or d["gap_ci"][1] < 0]
    assert [d["bin_mid"] for d in clear] == [0.85], "the page names the one tenth whose gap is clear of zero"
    high = clear[0]
    yield f"({high['mean_pred']:.0%} on average), the home team won {high['mean_actual']:.0%} of the time"


def _possession_value() -> Iterator[str]:
    reports = {lg: _read(f"tools/models/nba_epv/epv_{lg}_holdout.json") for lg in ("nba", "wnba", "mbb", "wbb")}
    names = {"nba": "NBA", "wnba": "WNBA", "mbb": "Men's college", "wbb": "Women's college"}
    start = [f"{r['start_epv_mean']:.2f}" for r in reports.values()]
    yield (
        f"{start[0]} points in the NBA, {start[1]} in the WNBA, {start[2]} in men's college basketball and "
        f"{start[3]} in women's"
    )
    for lg, report in reports.items():
        s = report["seasons"]["2026"]
        gap = s["paired_vs_cell_mean"]
        errors = [f"{s[k]:.3f}" for k in ("mse_constant", "mse_cell_mean", "mse")]
        change = f"{gap['mean']:.4f} {_range([gap['ci_lo'], gap['ci_hi']], 4)}"
        yield _row(names[lg], f"{gap['games']:,}", f"{s['possessions']:,}", *errors, change)
        yield _row(names[lg], f"{s['large_bias']:.3f}", f"{s['calibration_slope']:.2f}")
        assert not report["failed_gates"]
    share = {lg: 1 - r["seasons"]["2026"]["mse"] / r["seasons"]["2026"]["mse_cell_mean"] for lg, r in reports.items()}
    assert min(share, key=share.__getitem__) == "nba"
    assert max(share, key=share.__getitem__) == "wbb"
    yield f"another {share['nba']:.1%} in the NBA and up to {share['wbb']:.1%} in the women's college game"
    limit = {lg: r["gates"]["max_large_bias"] for lg, r in reports.items()}
    assert limit["nba"] == limit["mbb"] == limit["wbb"] == 0.02
    yield f"The WNBA's limit was set wider than the others' after that miss ({limit['wnba']:.3f} against {limit['nba']})"
    assert abs(reports["wnba"]["seasons"]["2026"]["large_bias"]) < limit["nba"], "the page says inside 0.02 too"
    low = {lg: -reports[lg]["seasons"]["2026"]["large_bias_without_level"] for lg in ("wnba", "mbb")}
    yield f"{low['wnba']:.3f} points low in 2026 and the men's college model's {low['mbb']:.3f}"
    nba = reports["nba"]["seasons"]["2026"]
    yield f"the NBA model's error is {nba['mse_start']:.3f} against {nba['mse_start_constant']:.3f} for one number"


def _current_impact() -> Iterator[str]:
    nba, wnba = (_read(f"tests/fixtures/{d}_current_impact/report.json") for d in ("bb", "wnba"))
    for label, key in {
        "**Current impact**": "current",
        "Season-to-date rating, at its strongest": "season_to_date_window_prior_tuned",
        "Box score guess alone": "window_prior",
        "Season-to-date rating": "season_to_date",
    }.items():
        yield _row(label, *(f"{r['gate_pooled_mse'][key]:.6f}" for r in (nba, wnba)))
    for label, block, key in [
        ("Season-to-date rating", "current_vs_baselines", "season_to_date"),
        (
            "Season-to-date rating, at its strongest",
            "current_vs_baselines",
            "season_to_date_window_prior_tuned",
        ),
        ("Box score guess alone", "ablations_vs_current", "window_prior"),
    ]:
        cells = []
        for r in (nba, wnba):
            m = r[block][key]
            won = f"{m['seasons_better']} of {m['seasons']}"
            cells += [f"{m['margin_bp']:.1f} {_range(m['boot_ci95_bp'], 1)}", won]
        yield _row(label, *cells)
    for label, key in {"0 to 27": "0-27", "28 to 83": "28-83", "84 and later": "84+"}.items():
        yield _row(label, *(f"{r['gate_by_days_in'][key]['margin_bp']:.1f}" for r in (nba, wnba)))
    parts = ("current_no_season", "current_no_team", "current_no_drift")
    most = [max(abs(r["ablations_vs_current"][k]["margin_bp"]) for k in parts) for r in (nba, wnba)]
    yield f"by {most[0]:.2f} of the units above or less, and the WNBA error by {most[1]:.2f} or less"
    assert nba["fit"]["nfev"] == wnba["fit"]["nfev"]
    yield f"stopped at its limit of {nba['fit']['nfev']} tries"


def _mlb_player_value() -> Iterator[str]:
    rule = _read("tools/models/mlb_player_value/pass_rule.json")
    kept = set(rule["earns_its_place"]["passed"])
    test = rule["predicts"]["returning_players"]
    assert rule["adds_up"]["passed"] is True
    assert rule["predicts"]["passed"] is False
    yield f"run difference by {rule['adds_up']['team_rmse_runs']} runs a season"
    yield _row("Last season's run difference", f"{test['run_difference_rmse_wins']:.2f}")
    yield _row("Returning players' value, all twelve parts", f"{test['rmse_wins']:.2f}")
    yield _row("The same guess for every club", f"{test['same_guess_for_all_rmse_wins']:.2f}")
    low, high = test["gap_80"]
    yield f"ran from {-low:.2f} wins better to {high:.2f} wins worse"
    assert round(test["chance_better"], 1) == 0.2
    yield "came out better about one time in five"
    yield f"That is {test['club_seasons']} club seasons"
    names = {"arm": "Outfield arms", "extra_bases": "Extra bases taken", "double_plays": "Double plays"}
    assert len(test["without"]) == 12
    for part, miss in test["without"].items():
        change = f"{miss - test['rmse_wins']:+.3f}".replace("-0.000", "0.000")
        yield _row(names.get(part, part.capitalize()), f"{miss:.3f}", change, "yes" if part in kept else "no")
    assert len(kept) == 7
    yield f"they miss by {rule['not_part_of_the_rule']['team_rmse_runs_passing_parts_only']}"
    seven = rule["not_part_of_the_rule"]["returning_players_passing_parts_only"]
    yield f"the miss is {seven['rmse_wins']:.2f} wins"


@functools.cache
def _pwhl_home_gap() -> tuple[float, float, float]:
    """Actual minus predicted home win rate over the held-out plays, with its 95% range from redrawing whole games."""
    plays = pl.read_parquet(ROOT / "tests/fixtures/pwhl_prediction/in_game_wp_holdout_plays.parquet")
    games = plays.partition_by("game_id", maintain_order=True)
    size = np.array([g.height for g in games])
    gap = np.array(
        [(g["home_win"] - pwhl_in_game_win_prob(g, g["pregame"][0])["home_win_prob"]).sum() for g in games]  # per game
    )
    draws = np.random.default_rng(0).integers(0, len(games), (10_000, len(games)))
    low, high = np.percentile(gap[draws].sum(axis=1) / size[draws].sum(axis=1), [2.5, 97.5])
    return gap.sum() / size.sum(), low, high


def _pwhl_live_win_probability() -> Iterator[str]:
    report = _read("tools/models/pwhl_prediction/in_game_wp_pwhl_holdout.json")
    tried = {m["model"]: m for m in report["development"]["cross_validation"]}
    ridges = [m for name, m in tried.items() if name.startswith("ridge_")]
    best = min(tried.values(), key=lambda m: m["log_loss"])
    assert best in ridges
    assert len(ridges) == 5
    assert max(m["minus_best"] for m in ridges) < 0.003
    assert report["chosen"] == report["shipped"] == "nhl"
    yield f"on the {report['development']['games']} games"
    yield _row("Refit, held close to the NHL's (the best)", f"{best['log_loss']:.4f}", "").replace("|  |", "| |")
    for label, key in {
        "**NHL model as it is (chosen)**": "nhl",
        "Refit freely": "refit",
        "NHL model, stretched to fit": "nhl_recalibrated",
        "Score and time alone": "score_time",
        "Pregame chance, never updated": "pregame",
    }.items():
        m = tried[key]
        yield _row(label, f"{m['log_loss']:.4f}", f"{m['minus_best']:.4f} ({m['se']:.4f})")
    test = report["holdout"]["nhl"]
    yield f"on {test['games']} later games"
    yield f"({report['holdout']['plays']:,} plays)"
    nhl = test["scores"]["nhl"]
    yield _row("**NHL model as it is**", f"{nhl['log_loss']:.3f}", f"{nhl['brier']:.3f}", "").replace("|  |", "| |")
    for label, key in {
        "Score and time alone": "score_time",
        "Refit freely": "refit",
        "Pregame chance, never updated": "pregame",
    }.items():
        gap = test["minus"][key]["log_loss"]
        scores = [f"{test['scores'][key][k]:.3f}" for k in ("log_loss", "brier")]
        yield _row(label, *scores, f"{gap['diff']:.3f} {_range(gap['ci95'], 3)}")
    yield f"scored {test['scores'][best['model']]['log_loss']:.3f} here, a tie too"
    low, high = test["minus"][best["model"]]["log_loss"]["ci95"]
    assert low < 0 < high
    assert all(test["tests"].values())
    yield f"a calibration slope ({nhl['calibration_slope']:.2f}) whose 95% range holds 1"
    low, high = test["minus"]["calibration"]["slope_ci95"]
    yield f"The range on the calibration slope runs from {low:.2f} to {high:.2f}"
    yield f"gave the home team {nhl['mean_pred']:.1%}, and {nhl['mean_actual']:.1%} of plays"
    gap, low, high = _pwhl_home_gap()
    assert gap == pytest.approx(nhl["mean_actual"] - nhl["mean_pred"], abs=1e-4)
    assert low < 0 < high, "the page says that gap may be chance"
    yield f"that {100 * gap:.1f}-point gap, from whole games, is {100 * low:.1f} to {100 * high:.1f}"
    extra = nhl["by_phase"]["OT/SO"]["nhl"]
    yield f"it said {extra['mean_pred']:.0%}, and {extra['mean_actual']:.0%} of the plays"
    yield f"That is {extra['n']} plays"
    model = _read("sportsdataverse/nhl/models/pwhl_in_game_wp.json")
    first, last = model["trained_seasons"]
    yield f"fitted on {model['n_games']:,} NHL games from {first} to {last}"


def _ledger(league: str, model: str) -> dict[str, Any]:
    rows = [
        r for r in _read("tools/models/model_ledger.json")["models"] if (r["league"], r["model"]) == (league, model)
    ]
    assert len(rows) == 1
    return rows[0]


def _nba_shot_making() -> Iterator[str]:
    nba, wnba = (_read(f"tools/models/nba_shot_value/shot_make_{lg}_holdout.json") for lg in ("nba", "wnba"))
    scored = {year: s for year, s in nba["seasons"].items() if s["split"] != "monitor"}
    assert list(scored) == [str(y) for y in range(2019, 2027)]
    for year, s in scored.items():
        table, model, gain = s["zone_served"]["log_loss"], s["model"]["log_loss"], s["vs_zone_served"]
        level = f"{100 * s['model']['large_bias']:+.1f} points"
        yield _row(year, f"{s['shots']:,}", f"{table:.3f}", f"{model:.3f}", f"{gain['rel_log_loss']:.1%}", level)
        assert gain["d_log_loss_lo"] > 0.018, "the page says the range never came near zero"
    limit = nba["gates"]["max_large_bias"]
    assert limit == 0.01
    assert [y for y, s in scored.items() if abs(s["model"]["large_bias"]) > limit] == ["2019", "2021", "2023"]
    yield "It missed in 2019, 2021 and 2023"
    assert (nba["shipped"]["train_seasons"], nba["shipped"]["holdout_season"]) == ([2023, 2024, 2025], 2026)
    yield "fitted on 2023 to 2025"
    band = {k: v["rel_log_loss"] for k, v in scored["2026"]["vs_zone_served_by_band"].items()}
    yield f"took {band['rim 0-3 ft']:.1%} off the error on shots from 0 to 3 feet, {band['2PA 4+ ft']:.1%} on longer twos"
    assert band["3PA"] == 0
    failed = {gate.split(":")[0].split()[-1] for gate in wnba["failed_gates"]}
    assert failed == {"2016", "2017", "2018", "2019", "2020", "2022"}
    yield "failed there in 2016 to 2020 and in 2022, mostly on level"


def _nba_chance_of_playing() -> Iterator[str]:
    entry = _ledger("nba", "play_chance")
    model, guess = re.findall(r"0\.\d{4}", entry["lifecycle_note"])[:2]
    yield _row("Share of the last ten games", guess)
    yield _row("**Model**", model)
    assert 0.18 < 1 - float(model) / float(guess) < 0.21, "the overview says a fifth"
    yield "400 small decision trees on 23 inputs, fitted on the 2022 to 2024 regular seasons"
    assert "400 boosted trees on 23 as-of inputs" in entry["rationale"]
    assert (entry["trained_seasons"], entry["holdout_seasons"]) == ([2022, 2024], [2025, 2026])
    module = " ".join((ROOT / "sportsdataverse/nba/nba_projected_box.py").read_text(encoding="utf-8").split())
    found = re.search(r"from the 10 AM ET report .*? Brier score (0\.\d+) / (0\.\d+)", module)
    assert found is not None
    early, late = found.groups()
    yield f"the Brier score was {early}, against {late} from the last one (2027 season to December 23)"


def _college_blended_rating() -> Iterator[str]:
    men, women = (_read(f"tools/models/cbb_blended_rating/result_{g}.json") for g in ("mens", "womens"))
    for label, rival in {
        "Box score alone": "box_only",
        "On-court results alone": "on_court_only",
        "Team ratings alone": "team_only",
        "Its own start, before the update": "starting_values_only",
    }.items():
        cells = []
        for r in (men, women):
            pooled = r["against"][rival]["pooled"]
            lower = f"{-pooled['difference']:.2f} ({-pooled['high']:.2f} to {-pooled['low']:.2f})"
            cells += [lower, f"{r['against'][rival]['seasons_won']} of {len(r['seasons'])}"]
        yield _row(label, *cells)
    games = [r["against"]["box_only"]["pooled"]["games"] for r in (men, women)]
    yield f"The men's test had {games[0]:,} games and the women's {games[1]:,}"
    error = [r["error"]["blend"]["per_possession"] for r in (men, women)]
    yield f"about {error[0]:,.0f} for the men and {error[1]:,.0f} for the women"
    later = {k: [r["next_season_mean"][k] for r in (men, women)] for k in ("blend", "box_only", "on_court_only")}
    yield f"was {later['blend'][0]:.2f} for the men and {later['blend'][1]:.2f} for the women"
    yield f"against {later['box_only'][0]:.2f} and {later['box_only'][1]:.2f} for the box score alone"
    yield f"and {later['on_court_only'][0]:.2f} and {later['on_court_only'][1]:.2f} for this season's on-court results"
    miss = [[r["error"][k]["game_margin_mae"] for k in ("blend", "box_only", "team_only")] for r in (men, women)]
    yield f"is {miss[0][0]:.2f} points for the men, against {miss[0][1]:.2f} for the box score alone and {miss[0][2]:.2f} for"
    yield f"For the women it is {miss[1][0]:.2f} against {miss[1][1]:.2f} and {miss[1][2]:.2f}"
    newest = [-r["newest_season"]["box_only"]["difference"] for r in (men, women)]
    yield f"In 2026 it beat the box score alone by {newest[0]:.1f} (men) and {newest[1]:.1f} (women)"


def _minor_league_hockey_xg() -> Iterator[str]:
    entry = _ledger("hockeytech", "shot_xg")
    note, metric = entry["lifecycle_note"], entry["primary_metric"]
    gain = {
        lg: (float(g), float(s)) for lg, g, s in re.findall(r"(AHL|OHL|QMJHL) -(0\.\d+) \((?:SE )?(0\.\d+)\)", note)
    }
    gain["ECHL"] = (-entry["adoption_margin"], float(re.search(r"ECHL, SE (0\.\d+)", metric)[1]))  # type: ignore[index]
    auc = dict(zip(("AHL", "OHL", "QMJHL", "ECHL"), re.findall(r"0\.\d{4}(?!\d)", note.split("AUC")[1]), strict=True))
    for lg, (mean, se) in gain.items():
        yield _row(lg, f"{mean:.5f} ({se:.5f})", f"{float(auc[lg]):.3f}")
    assert 9 <= min(mean / se for mean, se in gain.values()) < 10
    yield "It won by at least nine"
    model = importlib.import_module("sportsdataverse.hockeytech._shot_model")
    yield f"**Penalty shots** get {model.PENALTY_SHOT_XG} each, the share that went in over two seasons (93 of 347)"
    assert model.PENALTY_SHOT_XG == round(93 / 347, 3)
    yield f"late in a game get {model.EMPTY_NET_XG}"
    card = _read("sportsdataverse/hockeytech/models/hockeytech_xg.card.json")
    assert (card["gate_training_seasons"], card["gate_holdout_season"]) == ([2025], 2026)
    assert card["training_seasons"] == [2025, 2026]


LINES = {
    "basketball-live-win-probability": _live_win_probability,
    "possession-value": _possession_value,
    "current-player-impact": _current_impact,
    "mlb-player-value": _mlb_player_value,
    "pwhl-live-win-probability": _pwhl_live_win_probability,
    "nba-shot-making": _nba_shot_making,
    "nba-chance-of-playing": _nba_chance_of_playing,
    "college-blended-rating": _college_blended_rating,
    "minor-league-hockey-xg": _minor_league_hockey_xg,
}


@pytest.mark.parametrize("name", WRITE_UPS)
def test_the_page_quotes_its_saved_results(name: str) -> None:
    page = _page(name)
    missing = [line for line in LINES[name]() if line not in page]
    assert not missing, f"{name}.md no longer says what its evidence says; bring these lines up to date: {missing}"


@pytest.mark.parametrize("name", WRITE_UPS)
def test_every_number_row_of_a_table_is_checked(name: str) -> None:
    """A row added by hand with a number in it needs its evidence in ``LINES`` too."""
    text = (PAGES / f"{name}.md").read_text(encoding="utf-8")
    checked = set(LINES[name]())
    rows = [" ".join(r.split()) for r in re.findall(r"^\|.*\|$(?!\n\|---)", text, flags=re.M)]  # not the headers
    loose = [r for r in rows if re.search(r"\d", r) and r not in checked]
    assert not loose, f"{name}.md has table rows no check covers: {loose}"


def test_every_write_up_is_on_the_overview_and_names_files_that_exist() -> None:
    assert {p.stem for p in PAGES.glob("*.md")} == {*WRITE_UPS, "index"}
    overview = _page("index")
    for name in WRITE_UPS:
        assert f"(./{name}.md)" in overview
        for path in re.findall(r"`((?:tools|tests|sportsdataverse)/[\w./-]+)`", _page(name)):
            assert (ROOT / path).is_file(), f"{name}.md names {path}, which is not in the repository"

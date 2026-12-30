"""The blended college rating's code, on real games: one conference's 2018 to 2020 seasons.

The fixtures are too small to say anything about the rating. They check that the pieces do what they claim: who is
linked, that starting values add up to the team, that nothing later leaks in, and that the held-out seasons stay shut.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import asdict, replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mbb.mbb_ncaa_rapm_input import normalize_player_key
from tools.models.cbb_blended_rating import fit, model, rate, run, score
from tools.models.cbb_blended_rating.data import DATASETS, Season, build_season, person_bridge, split
from tools.models.cbb_blended_rating.identity import link_floor_names

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/cbb_blended_rating"
YEARS = (2018, 2019, 2020)


def _frame(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"{name}.parquet")


@pytest.fixture(scope="module")
def seasons() -> "dict[int, Season]":
    changes = run.name_changes("mens")
    bridge = person_bridge([_frame(f"team_rosters_{y}") for y in YEARS], changes)
    return {y: build_season(y, {d: _frame(f"{d}_{y}") for d in DATASETS}, bridge, changes) for y in YEARS}


@pytest.fixture(scope="module")
def constants(seasons) -> model.Constants:
    start = model.Constants(model.box_moments(list(seasons.values())), team_carry=0.5, alpha=100.0)
    return fit.fit_coefficients(seasons, start, [2019, 2020])


@pytest.fixture(scope="module")
def walked(seasons, constants):
    return fit.walk(seasons, constants, "P1", [2019, 2020])


# ---------------------------------------------------------------- identity


def test_links_agree_with_the_id_bound_name_changes():
    """Oracle: the box page binds both spellings to one player id. The matcher never sees that file here."""
    possessions, rosters = _frame("names_possessions_2019"), _frame("names_rosters_2019")
    links = link_floor_names(possessions, rosters)
    truth = (
        run.name_changes("mens")
        .filter(pl.col("season") == "2019")
        .select(
            "team",
            normalize_player_key(pl.col("name_game_time")).alias("player_key"),
            normalize_player_key(pl.col("name_current")).alias("now"),
        )
        .join(
            rosters.select(
                "team", normalize_player_key(pl.col("player")).alias("now"), pl.col("player_id").alias("id")
            ),
            on=["team", "now"],
        )
    )
    found = truth.join(links, on=["team", "player_key"]).filter(pl.col("how") == "matched")
    assert found.height == 9  # of the twelve teams' changes, those whose current name is on the roster
    assert found.filter(pl.col("player_id") != pl.col("id")).height == 0


def test_a_misspelled_starter_and_a_player_listed_twice_are_linked():
    links = link_floor_names(_frame("names_possessions_2013"), _frame("names_rosters_2013"))
    how = {(t, k): h for t, k, h in links.select("team", "player_key", "how").rows()}
    assert how[("Missouri", "PHIL.PRESSEY")] == "matched"  # PHL.PRESSEY on the roster
    assert how[("Fordham", "BRANDEN.FRAZIER")] == "matched"  # BRANDON.FRAZIER
    assert how[("Drake", "RICHARD.CARTER")] == "listed twice"
    twice = _frame("names_rosters_2013").filter((pl.col("team") == "Drake") & (pl.col("player") == "RICHARD.CARTER"))
    played = twice.sort(pl.col("gp").cast(pl.Int64), descending=True)["player_id"][0]
    assert links.filter(pl.col("player_key") == "RICHARD.CARTER")["player_id"].to_list() == [played]


def test_two_names_in_one_game_are_never_one_player():
    possessions, rosters = _frame("names_possessions_2013"), _frame("names_rosters_2013")
    links = link_floor_names(possessions, rosters).filter(pl.col("team") == "Missouri")
    shared = links.group_by("player_id").agg("player_key").filter(pl.col("player_key").list.len() > 1)
    for names in shared["player_key"].to_list():
        for side in ("home", "away"):
            on = possessions.filter(pl.col(side) == "Missouri").select(
                "contest_id", pl.concat_list([normalize_player_key(pl.col(f"{side}_{i}")) for i in range(1, 6)])
            )
            assert on.filter(pl.all_horizontal([pl.nth(1).list.contains(n) for n in names])).height == 0


# -------------------------------------------------------------------- data


def test_every_possession_and_point_is_kept_or_dropped_for_a_reason(seasons):
    raw = _frame("possessions_2019")
    s = seasons[2019]
    assert s.coverage["complete"] >= s.coverage["rated"] > 0.9
    assert s.coverage["mostly_rated"] >= s.coverage["rated"]
    kept = s.stints["n_poss"].sum() / raw.height
    assert 0.97 <= kept <= 1.0
    assert s.stints["pts"].sum() <= raw["pts"].sum()


def test_a_season_splits_on_february_first(seasons):
    seen, later = split(seasons[2020], fit.cutoff(2020))
    assert str(seen.stints["game_date"].max()) <= "2020-02-01" < str(later.stints["game_date"].min())
    assert seen.stints.height + later.stints.height == seasons[2020].stints.height
    assert str(seen.box["game_date"].max()) <= "2020-02-01"


# ------------------------------------------------------------------- model


@pytest.mark.parametrize("name", ["box", "P1", "P2"])
def test_starting_values_add_up_to_the_team_rating(walked, constants, name):
    look = walked[0][2020]
    prior = model.starting_values(look.features, model.FEATURES[name], constants.coef[name])
    j = look.features.join(prior, left_on="person_id", right_on="player_id")
    w = pl.col("minutes") / pl.col("minutes").sum()
    sums = j.group_by("team").agg(
        (5 * (pl.col("orapm_prior") * w).sum() - pl.col("team_o").first()).alias("o"),
        (5 * (pl.col("drapm_prior") * w).sum() - pl.col("team_d").first()).alias("d"),
    )
    assert sums.select(pl.max_horizontal(pl.col("o", "d").abs()).max()).item() < 1e-9
    assert j["orapm_prior"].std() > 0.1  # and players still differ


def test_a_player_without_a_starting_value_stops_the_run(walked, constants):
    look = walked[0][2020]
    prior = model.starting_values(look.features, model.FEATURES["P1"], constants.coef["P1"])
    someone = look.seen.stints["off_ids"][0][0]
    with pytest.raises(ValueError, match="1 players on the floor have no starting value"):
        model.require_prior(look.seen.stints, prior.filter(pl.col("player_id") != someone))
    model.require_prior(look.seen.stints, prior)


def test_groups_follow_last_season(walked, seasons):
    features = walked[0][2020].features
    last = set(seasons[2019].people["person_id"].to_list())
    returning = features.filter(pl.col("group") == "returning")
    assert returning.height > 40 and set(returning["person_id"].to_list()) <= last | set(
        seasons[2018].people["person_id"].to_list()
    )
    assert set(features["group"].unique().to_list()) <= set(model.GROUPS)
    new = features.filter(pl.col("group") == "new")
    assert new["freshman"].max() == 0.0 and new["new"].min() == 1.0 and new["back_o"].abs().max() == 0.0


def test_coefficients_solve_the_stint_regression(walked, constants):
    """The normal equations against ordinary least squares on the same rows, written out."""
    look = walked[0][2020]
    names = model.FEATURES["P2"]
    f, st = look.features, look.later.stints
    against = dict(zip(f["person_id"].to_list(), model._against_team(f, names)))
    team = {t: (o, d) for t, o, d in f.select("team", "team_o", "team_d").unique().rows()}
    rows, y, n = [], [], st["n_poss"].to_numpy().astype(float)
    for off, dfn, ot, dt, home, poss, pts in st.select(
        "off_ids", "def_ids", "off_team", "def_team", "is_home_offense", "n_poss", "pts"
    ).rows():
        rows.append(np.concatenate([sum(against[p] for p in off), -sum(against[p] for p in dfn), [1.0]]))
        expected = look.intercept + look.hca * (1 if home else -1) + team[ot][0] - team[dt][1]
        y.append(100.0 * pts / poss - expected)
    w = np.sqrt(n)[:, None]
    slow = np.linalg.lstsq(np.array(rows) * w, np.array(y) * w[:, 0], rcond=None)[0][:-1]
    fast = model.ridge([model.gram(look.later, f, names, look.intercept, look.hca)], 1e-9)
    np.testing.assert_allclose(fast, slow, rtol=1e-5)


def test_nothing_after_the_cutoff_changes_what_was_rated(seasons, constants):
    """Rewrite every later game and the whole next season: ratings at the cutoff must not move."""
    clean = seasons[2019]
    late = pl.col("game_date") > fit.cutoff(2019)
    tampered = replace(
        clean,
        stints=clean.stints.with_columns(
            pl.when(late).then(3 * pl.col("n_poss")).otherwise(pl.col("pts")).alias("pts")
        ),
        box=clean.box.with_columns(pl.when(late).then(40.0).otherwise(pl.col("points")).alias("points")),
    )
    a, _ = fit.walk(seasons, constants, "P1", [2019])
    b, _ = fit.walk({2018: seasons[2018], 2019: tampered}, constants, "P1", [2019])
    ra, rb = (model.blend(v[2019].seen, v[2019].features, v[2019].team, "P1", constants) for v in (a, b))
    assert_frame_equal(ra.players, rb.players, check_exact=False, abs_tol=1e-9)
    assert score.game_errors(a[2019].later, ra)["sse"].sum() != score.game_errors(b[2019].later, rb)["sse"].sum()


def test_a_heavy_penalty_returns_the_starting_values(walked, constants):
    look = walked[0][2020]
    stiff = model.blend(look.seen, look.features, look.team, "P1", replace(constants, blend_lambda=1e12))
    prior = model.starting_values(look.features, model.FEATURES["P1"], constants.coef["P1"])
    j = stiff.players.join(prior, left_on="person_id", right_on="player_id")
    assert j.height == look.seen.people.height
    assert (j["orapm"] - j["orapm_prior"]).abs().max() < 1e-4


# ------------------------------------------------------------------- score


def test_game_errors_match_a_plain_loop(walked, constants):
    look = walked[0][2020]
    rating = model.blend(look.seen, look.features, look.team, "P1", constants)
    o = dict(rating.players.select("person_id", "orapm").rows())
    d = dict(rating.players.select("person_id", "drapm").rows())
    stints: "dict[tuple[str, int], list[float]]" = {}
    for game, floor, off, dfn, home, n, pts in look.later.stints.select(
        "contest_id", "floor", "off_ids", "def_ids", "is_home_offense", "n_poss", "pts"
    ).rows():
        s = 1 if home else -1
        rate = rating.intercept + sum(o[p] for p in off) - sum(d[p] for p in dfn) + s * rating.hca
        cell = stints.setdefault((game, floor), [0.0, 0.0, 0.0])
        cell[0] += s * pts
        cell[1] += s * rate * n / 100
        cell[2] += n
    slow: "dict[str, float]" = {}
    for (game, _), (margin, predicted, n) in stints.items():
        slow[game] = slow.get(game, 0.0) + n * (100 * (margin - predicted) / n) ** 2
    fast = dict(score.game_errors(look.later, rating).select("contest_id", "sse").rows())
    assert fast.keys() == slow.keys()
    np.testing.assert_allclose([fast[g] for g in slow], list(slow.values()), rtol=1e-9)


def test_one_beaten_rival_or_two_seasons_is_not_a_pass(walked, constants):
    look = walked[0][2020]
    base = score.game_errors(look.later, model.team_only(look.features, look.intercept, look.hca))

    def years(scale: "list[float]") -> pl.DataFrame:
        return pl.concat(
            [base.with_columns(pl.col("sse") * m, pl.lit(2000 + i).alias("season")) for i, m in enumerate(scale)]
        )

    rival = years([1.0] * 4)
    assert score.beats(years([0.9, 0.9, 0.9, 1.01]), rival)["pass"] is True
    two = score.beats(years([0.8, 0.8, 1.01, 1.01]), rival)
    assert two["pooled"]["high"] < 0 and two["seasons_won"] == 2 and two["pass"] is False
    assert score.beats(rival, rival)["pass"] is False


def test_carrying_over_shrinks_teammates_and_keeps_the_team(walked):
    rating = walked[1][2020]
    whole, half, none = (score.carried(rating, m).join(rating.players, on="person_id") for m in (1.0, 0.5, 0.0))
    np.testing.assert_allclose(whole["x"], rating.players["orapm"] + rating.players["drapm"], atol=1e-12)
    np.testing.assert_allclose(none["x"], none["team_net"] / 5, atol=1e-12)
    np.testing.assert_allclose(half["x"], (whole["x"] + none["x"]) / 2, atol=1e-12)


def test_the_range_factor_makes_the_range_hold_80_percent():
    misses = np.random.default_rng(0).exponential(size=5000)
    scale = fit.range_scale(misses)
    assert abs((misses <= fit.Z80 * scale).mean() - 0.8) < 0.001


# ------------------------------------------------------------------ guards


def test_held_out_seasons_stay_shut(tmp_path, constants):
    with pytest.raises(SystemExit, match="held out"):
        run.main(["coverage", "--root", str(tmp_path), "--seasons", "2022", "2023"])
    assert max(run.HISTORY) < min(run.HELD_OUT) and max(fit.FIT_TARGETS) < min(run.HELD_OUT)

    path = tmp_path / "constants.json"
    constants = replace(constants, carry_over=dict.fromkeys(run.end_raters(constants), 0.5))
    saved = {"league": "mens", "final_inputs": False, "constants": asdict(constants), "inputs": {}}
    path.write_text(json.dumps(saved))
    go = ["score", "--root", str(tmp_path), "--constants", str(path), "--out", str(tmp_path / "result.json")]
    with pytest.raises(SystemExit, match="rehearsal"):
        run.main(go)
    path.write_text(json.dumps({**saved, "final_inputs": True}))
    with pytest.raises(SystemExit, match="commit the constants"):
        run.main(go)

    def git(*args: str) -> None:
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", "-C", str(tmp_path), *who, *args], check=True, capture_output=True)

    git("init")
    git("add", "constants.json")
    git("commit", "-m", "freeze")
    k, inputs = run.frozen_constants(path, "mens")
    with pytest.raises(SystemExit, match="mens seasons, not the womens"):
        run.main([*go, "--league", "womens"])
    assert inputs == {} and k.coef == constants.coef and k.moments["ts_pct"][0] == constants.moments["ts_pct"][0]
    for change, why in (
        ({"carry_over": {}}, "no carry-over"),
        ({"coef": {"box": [0.0]}}, "other features"),
        ({"on_court": {"on_court_only": 0.75}}, "other on-court rivals"),
    ):
        path.write_text(json.dumps({**saved, "final_inputs": True, "constants": {**saved["constants"], **change}}))
        git("commit", "-am", why)
        with pytest.raises(SystemExit, match=why):
            run.main(go)
    path.write_text(path.read_text() + "\n")
    with pytest.raises(SystemExit, match="commit the constants"):
        run.main(go)
    (tmp_path / "result.json").write_text("{}")
    with pytest.raises(SystemExit, match="looked at once"):
        run.main(go)


def test_seasons_before_the_data_are_refused(tmp_path, capsys):
    with pytest.raises(SystemExit):
        run.main(["rate", "--root", str(tmp_path), "--out", str(tmp_path / "out"), "--seasons", "2011", "2020"])
    assert "the data start at 2012" in capsys.readouterr().err


def test_the_whole_pass_rule_runs(seasons, constants):
    constants = replace(constants, on_court=model.ON_COURT["womens"])  # both on-court rivals
    looks, finals = fit.walk(seasons, constants, "P1", [2019])
    factors = run.carry_over(seasons, looks, finals, constants)
    assert set(factors) == {"blend", "box_only", "on_court_only", "on_court_only_075"} and all(
        m in run.CARRY_OVER for m in factors.values()
    )
    report = run.evaluate(seasons, replace(constants, carry_over=factors), [2019, 2020])
    assert set(report["checks"]) == {
        "3 beats box only", "3 beats on-court only", "4 next season", "5 error bars", "6 team sum",
    }  # fmt: skip
    against = report["against"]
    assert against["on_court_only"]["pooled"]["difference"] != against["on_court_only_075"]["pooled"]["difference"]
    assert report["pass"] is False  # two seasons can never pass a rule that needs three
    assert set(report["next_season"]) == {2019}
    ahead = report["next_season"][2019]["blend"]
    assert 0 < ahead["all"] < 1 and ahead["transfers"] is None  # nobody moved within the conference
    assert next(iter(report)) == "newest_season" and report["newest_season"]["season"] == 2020
    assert report["newest_season"]["box_only"] == report["against"]["box_only"]["by_season"][2020]
    assert report["range_80_next_season"]["players"] > 20 and 0 <= report["range_80_next_season"]["held"] <= 1
    assert sum(g["possessions"] for g in report["by_group"]["blend"][2020].values()) == pytest.approx(
        split(seasons[2020], fit.cutoff(2020))[1].stints["n_poss"].sum()
    )
    json.dumps(report)


def test_fitting_uses_only_its_own_seasons(seasons):
    """Every setting comes from its grid, and a season after the last target is never read."""
    k, tried = run.fitted(seasons, [2018, 2019], league="womens")
    assert k.team_lambda in fit.TEAM_LAMBDAS and k.blend_lambda in fit.BLEND_LAMBDAS
    assert k.box_minutes in fit.BOX_MINUTES and k.alpha in fit.ALPHAS and k.range_scale > 0
    assert k.on_court == {"on_court_only": 0.5, "on_court_only_075": 0.75} and set(k.carry_over) == set(
        run.end_raters(k)
    )
    assert k.starting in ("P1", "P2") and len(tried["blend_lambda"]) == 2 * len(fit.BLEND_LAMBDAS)
    without = {y: s for y, s in seasons.items() if y < 2020}
    again, _ = run.fitted(without, [2018, 2019])
    assert again.starting == k.starting and again.box_minutes == k.box_minutes
    for name, pair in k.moments.items():
        assert again.moments[name] == pytest.approx(pair)
    np.testing.assert_allclose(again.coef["P1"], k.coef["P1"], rtol=1e-6)


@pytest.mark.parametrize(("league", "code"), [("mens", "mbb"), ("womens", "wbb")])
def test_the_committed_result_follows_from_its_own_numbers(league, code):
    """The held-out verdict, re-read from the committed file, and the ledger row that quotes it."""
    folder = Path(run.__file__).parent
    result = json.loads((folder / f"result_{league}.json").read_text(encoding="utf-8"))
    frozen = json.loads((folder / f"constants_{league}.json").read_text(encoding="utf-8"))
    assert (
        frozen["league"] == league
        and frozen["final_inputs"] is True
        and set(frozen["inputs"]) == {f"{d}_{y}.parquet" for y in run.HISTORY for d in DATASETS}
    )
    assert result["seasons"] == run.HELD_OUT
    on_court = list(model.ON_COURT[league])
    assert list(frozen["constants"].get("on_court", ["on_court_only"])) == on_court
    for rival in ("box_only", *on_court):
        found = result["against"][rival]
        won = sum(s["high"] < 0 for s in found["by_season"].values())
        assert won == found["seasons_won"] >= score.SEASONS_NEEDED and found["pooled"]["high"] < 0
    ahead = result["next_season_mean"]
    assert ahead["blend"] > ahead["box_only"] > max(ahead[r] for r in on_court)
    assert 0.75 <= result["range_80"]["held"] <= 0.85
    assert min(t["within_1"] for t in result["team_sum"].values()) >= 0.90
    assert result["pass"] is True and all(result["checks"].values())
    ledger = json.loads((folder.parents[0] / "model_ledger.json").read_text(encoding="utf-8"))["models"]
    row = next(r for r in ledger if (r["league"], r["model"]) == (code, "blended_rating"))
    assert row["adoption_margin"] == round(result["against"]["box_only"]["pooled"]["difference"], 3)
    assert row["holdout_seasons"] == [min(run.HELD_OUT), max(run.HELD_OUT)]


def test_season_tables_repeat_the_final_ratings(seasons, constants, walked):
    """The table is the walk's own season-end rating, named from the roster, with short stays left unrated."""
    rosters = {y: _frame(f"team_rosters_{y}").with_columns(pl.lit("1").alias("team_id")) for y in YEARS}
    rosters = {
        y: r.with_columns(pl.col("player").alias("name"), pl.lit("G").alias("position")) for y, r in rosters.items()
    }
    bridge = person_bridge(list(rosters.values()), run.name_changes("mens"))
    season, features, rating = rate.ratings(seasons, constants)[2020]
    table = rate.season_table(season, features, rating, rosters[2020], bridge, constants)
    assert table.schema == pl.Schema(rate.SCHEMA) and table["person_id"].n_unique() == table.height
    j = table.join(walked[1][2020].players, on="person_id", how="inner")
    assert j.height == table.height == seasons[2020].people.height
    rated = j.filter(pl.col("has_rating"))
    assert 0 < rated.height < table.height
    np.testing.assert_allclose(rated["rating"], rated["rapm_net"], atol=1e-9)
    np.testing.assert_allclose(rated["offense"] + rated["defense"], rated["rating"], atol=1e-9)
    short = table.filter(pl.col("has_rating") == False)  # noqa: E712
    assert short["rating"].null_count() == short["offense"].null_count() == short.height
    assert table["player"].null_count() == 0


def test_the_range_is_shown_only_where_it_was_tested(seasons):
    called_off = seasons[2020]  # the fixture's last game is in early March, and that season never resumed
    shifted = called_off.stints.with_columns(pl.col("game_date").dt.offset_by("7y"))
    whole = replace(called_off, season=2027, stints=shifted)
    december = replace(whole, stints=shifted.filter(pl.col("game_date") < pl.date(2027, 1, 15)))
    finished = replace(whole, stints=shifted.with_columns(pl.date(2027, 4, 5).alias("game_date")))
    assert rate.range_applies(called_off) is False
    assert rate.range_applies(whole) is True
    assert rate.range_applies(december) is False and rate.range_applies(finished) is False


def test_team_centering_uses_minutes_and_preserves_coefficient_order(walked):
    features = walked[0][2020].features
    names = list(reversed(model.FEATURES["box"]))
    group = features.filter(pl.col("team") == features["team"][0])
    values = group.select(names).to_numpy()
    weights = group["minutes"].to_numpy()
    np.testing.assert_allclose(model._against_team(group, names), values - np.average(values, axis=0, weights=weights))
    no_minutes = group.with_columns(pl.col("minutes") * 0)
    np.testing.assert_allclose(model._against_team(no_minutes, names), values - values.mean(axis=0))
    grams = list(fit.grams(walked[0], "box").values())
    assert model.ridge(grams, 100.0).shape == (2 * len(names),)
    with pytest.raises(ValueError, match="one ridge target"):
        model.ridge([grams[0], replace(grams[1], xy=grams[1].xy[:1])], 100.0)


def test_range_misses_count_only_matched_players_and_reject_bad_pairs(walked, constants):
    looks, finals = walked
    view, late = looks[2020], finals[2020]
    early = model.blend(view.seen, view.features, view.team, "P1", constants, compute_se=True)
    later = dict(late.players.select("person_id", "rapm_net").rows())
    rows = [p for p in early.players.to_dicts() if p["off_poss"] + p["def_poss"] >= 1000 and p["person_id"] in later]
    expected = [abs(later[p["person_id"]] - p["rapm_net"]) / p["rapm_net_se"] for p in rows]
    assert len(rows) > 1
    np.testing.assert_array_equal(np.sort(fit.range_misses(early, late)), sorted(expected))
    missing = pl.col("person_id") == rows[0]["person_id"]
    partial = replace(late, players=late.players.filter(~missing))
    np.testing.assert_array_equal(np.sort(fit.range_misses(early, partial)), sorted(expected[1:]))
    bad = late.players.with_columns(pl.when(~missing).then(pl.col("rapm_net")).alias("rapm_net"))
    with pytest.raises(ValueError, match="finite paired ratings"):
        fit.range_misses(early, replace(late, players=bad))
    no_error = early.players.with_columns(
        pl.when(missing).then(0.0).otherwise(pl.col("rapm_net_se")).alias("rapm_net_se")
    )
    with pytest.raises(ValueError, match="positive standard errors"):
        fit.range_misses(replace(early, players=no_error), late)

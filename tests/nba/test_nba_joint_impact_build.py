"""A season of joint impact from its files (``_joint_impact_build``), against the same steps taken one by one.

The fixture (README beside it) has 22 games of the WNBA's 1999 season and the pack of the seasons before it. The WNBA
version has no per-stat forecasts, so the steps of the box prior are checked on the box priors themselves.
"""

from __future__ import annotations

import datetime as dt
import importlib
import json
import pickle
import shutil
import zipfile
from dataclasses import replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba import _joint_impact_build as build
from sportsdataverse.nba._joint_impact_build import SIDES, SeasonBuild, SeasonFiles, SeasonPack
from sportsdataverse.nba.nba_box_prior import BoxPriorModel, apply_box_prior, box_prior_features
from sportsdataverse.nba.nba_joint_impact import JointImpactParams, joint_impact_season
from sportsdataverse.nba.nba_joint_impact_steps import BLEND_POSS, FADING_PENALTY, fading_rapm
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY
from sportsdataverse.nba.nba_stat_memory import player_stat_games

#: The module: the package's own name ``nba_joint_impact`` is the function.
_joint = importlib.import_module("sportsdataverse.nba.nba_joint_impact")
_FX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_joint_impact_build"
_LINEUP = [f"{s}_player_{i}" for s in ("off", "def") for i in range(1, 6)]
_NO_COACHES = pl.DataFrame(
    schema={"season": pl.Int64, "team_id": pl.Int64, "coach_id": pl.Int64, "is_interim": pl.Boolean}
    | {"first_date": pl.Date, "last_date": pl.Date, "games": pl.Int64}
)
#: A day with half of the 20 regular-season games behind it.
MIDWAY = dt.date(1999, 6, 14)


def _read(tag: str, name: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / name)


def _files(box_prior: pl.DataFrame | None = None) -> SeasonFiles:
    return build.season_files(1999, "10", read=_read, raw=str(_FX / "raw"), coaches=_NO_COACHES, box_prior=box_prior)


@pytest.fixture(scope="module")
def packed(tmp_path_factory) -> Path:
    """The pack with its model put back."""
    path = tmp_path_factory.mktemp("pack") / "pack_1999.zip"
    shutil.copy(_FX / "pack_1999.zip", path)
    words = json.loads((_FX / "box_prior_model.json").read_text(encoding="utf-8"))
    numbers = ("o_coef", "o_intercept", "d_coef", "d_intercept")
    model = BoxPriorModel(**words | {n: np.array(words[n]) for n in numbers})
    with zipfile.ZipFile(path, "a") as z:
        z.writestr("models.pkl", pickle.dumps({"models": {"base": model}, "combiners": {}}))
    return path


@pytest.fixture(scope="module")
def pack(packed) -> SeasonPack:
    return SeasonPack.load(packed)


@pytest.fixture(scope="module")
def season(pack) -> SeasonBuild:
    return SeasonBuild(pack, _files())


def _same(a: pl.DataFrame, b: pl.DataFrame) -> None:
    assert a.columns == b.columns
    assert a["player_id"].to_list() == b["player_id"].to_list()
    for c in a.columns:
        np.testing.assert_allclose(a[c].to_numpy(), b[c].to_numpy(), atol=1e-9, err_msg=c)


def test_the_season_is_its_rows_rated_from_the_belief_then_blended(pack, season) -> None:
    f = season.files
    rows, preseason = build.season_rows(f.possessions, f.logs, f.plays, 1999, "10")
    assert preseason.is_empty()
    assert rows["game_id"].n_unique() == 22
    assert rows.filter(pl.col("playoffs"))["game_id"].n_unique() == 2
    box = f.box_prior
    params = JointImpactParams(**pack.settings)
    state = pack.belief.with_columns(league_id=pl.lit("10"))
    ratings, belief = joint_impact_season(
        rows, box, season.ages, 1999, state=state, league_id="10", params=params, players=season.players
    )
    got, got_belief = season.on()
    _same(got.drop("projected_rating"), ratings.drop("projected_rating"))
    _same(got_belief, belief.select(got_belief.columns))

    regular = rows.filter(pl.col("game_id").str.starts_with("102"))
    penalty = FADING_PENALTY * RAPM_PENALTY["10"] / RAPM_PENALTY["00"]
    court = fading_rapm(pack.grams | {1999: build.luck_gram(regular)}, 1999, decay=0.6, penalty=penalty)
    j = ratings.join(court, on=["player_id", "season"], how="left").join(box, on=["player_id", "season"], how="left")
    gap, poss = np.zeros(j.height), (j["off_poss"] + j["def_poss"]).to_numpy().astype(float)
    for s, half in zip("od", BLEND_POSS, strict=True):
        h = (j["faded_poss"] / (j["faded_poss"] + half)).to_numpy()
        plus = j[f"{s}_fading_rapm"].to_numpy()
        gap += h * (plus - (plus * poss).sum() / poss.sum()) + (1 - h) * j[f"{s}_box_prior"].to_numpy()
    gap -= j["joint_impact"].to_numpy()
    gap = np.nan_to_num(gap - np.nansum(gap * poss) / poss[~np.isnan(gap)].sum())
    want = ratings["projected_rating"].to_numpy() + 0.15 * gap
    np.testing.assert_allclose(got["projected_rating"].to_numpy(), want, atol=1e-9)
    assert np.abs(got["projected_rating"] - ratings["projected_rating"]).max() > 0.01


def test_a_day_reads_nothing_after_it(pack, season) -> None:
    f = season.files
    played = season.days.filter(pl.col("day") <= MIDWAY)
    assert 5 <= played.height < 20

    def kept(x: pl.DataFrame) -> pl.DataFrame:
        return build.whole_ids(x).join(played, on="game_id", how="semi")

    cut = replace(
        f,
        possessions=kept(f.possessions),
        logs=kept(f.logs),
        plays=f.plays | {1999: kept(f.plays[1999])},
        player_logs=kept(f.player_logs),
        team_logs=kept(f.team_logs),
        box_prior=f.box_prior.clear(),
    )
    for a, b in zip(season.on(MIDWAY), SeasonBuild(pack, cut).on(), strict=True):
        _same(a, b)


def test_newcomers_are_read_at_the_pace_of_the_season(pack, season, monkeypatch) -> None:
    """With the season's game count in the pack, a newcomer's possessions are read at the season's pace.

    Ten of the fixture's 20 regular-season games are played by ``MIDWAY``; the WNBA's 1999 season had 192.
    """
    asked: list[float] = []
    real = build._rate

    def spy(*args, **kwargs):
        asked.append(args[7])
        return real(*args, **kwargs)

    monkeypatch.setattr(build, "_rate", spy)
    done = season.days.filter((pl.col("day") <= MIDWAY) & pl.col("game_id").str.starts_with("102")).height
    plain, _ = season.on(MIDWAY)
    paced, _ = SeasonBuild(replace(pack, season_games=192), season.files).on(MIDWAY)
    whole, _ = SeasonBuild(replace(pack, season_games=done), season.files).on(MIDWAY)
    assert asked == [1.0, done / 192, 1.0]
    _same(whole, plain)
    both = plain.join(paced, on="player_id", suffix="_paced")
    assert (both["joint_impact"] - both["joint_impact_paced"]).abs().max() > 0.01

    # a newcomer with w possessions starts where one with w * 192 / done starts without the count; nobody else moves
    p = JointImpactParams(**pack.settings)
    assert p.entry_low != 0
    j = plain.sort("player_id")
    pids, w = j["player_id"].to_numpy(), (j["off_poss"] + j["def_poss"]).to_numpy().astype(np.float64)
    state = build._roll(pack.belief, 1999, p, build._moved(season.players, 1999, p))
    enter, share = _joint._enter, done / 192
    at_pace = enter(state, pids, w, 1999, season.ages, p, season.players, share)
    _same(at_pace, enter(state, pids, w / share, 1999, season.ages, p, season.players))
    as_is = enter(state, pids, w, 1999, season.ages, p, season.players)
    gap = at_pace.join(as_is, on="player_id", suffix="_as_is").select(
        "player_id", gap=pl.col("o_skill") - pl.col("o_skill_as_is")
    )
    new = set(pids.tolist()) - set(pack.belief["player_id"].to_list())
    assert len(new) >= 10
    assert set(gap.filter(pl.col("gap").abs() > 1e-12)["player_id"].to_list()) == new
    poss = dict(zip(pids.tolist(), w.tolist(), strict=True))
    for i, got in gap.filter(pl.col("player_id").is_in(sorted(new))).iter_rows():
        lows = [1.0 / (1.0 + x / _joint.LOW_POSS) for x in (poss[i] / share, poss[i])]
        assert got == pytest.approx(p.entry_low * (lows[0] - lows[1]), abs=1e-12)
    with pytest.raises(ValueError, match="played must be above 0"):
        enter(state, pids, w, 1999, season.ages, p, season.players, 0.0)


def test_a_season_without_a_box_prior_makes_its_own(pack, season) -> None:
    f = season.files
    own = SeasonBuild(pack, _files(box_prior=f.box_prior.clear()))
    regular = f.possessions.filter(pl.col("game_id").str.starts_with("102"))
    bio = season.ages.filter(pl.col("season") == 1999).join(f.static, on="player_id", how="left")
    made = apply_box_prior(
        box_prior_features(
            build.whole_ids(f.player_logs),
            build.whole_ids(f.team_logs),
            regular.drop_nulls(["points", *_LINEUP]),
            bio.select("player_id", "season", "age", "height_in", "position_num"),
            pad_poss=pack.pad_poss,
        ),
        pack.models["base"],
    )
    want = made.select("player_id", *(pl.col(f"{s}_prior").alias(f"{s}_box_prior") for s in "od"))
    _same(own.on()[0], SeasonBuild(pack, _files(box_prior=want)).on()[0])
    assert (own.on()[0]["joint_impact"] - season.on()[0]["joint_impact"]).abs().max() > 0.01


def test_a_pack_on_its_own_box_prior_leaves_the_published_one_unread(pack, season, tmp_path) -> None:
    own = replace(pack, own_box_prior=True)
    assert own.own_prior is True and pack.own_prior is False and _height_free(pack).own_prior is True
    ratings, belief = SeasonBuild(own, _files()).on()
    # the season's published box prior is in the files and is not read: the rating is the one of a build without it
    none = SeasonBuild(pack, _files(box_prior=season.files.box_prior.clear())).on()
    _same(ratings, none[0])
    _same(belief, none[1])
    assert (ratings["joint_impact"] - season.on()[0]["joint_impact"]).abs().max() > 0.01
    # nor does a published prior with other numbers move it, while the pack without the word moves with them
    other = season.files.box_prior.with_columns(pl.col(SIDES[0]) + 1.0)
    _same(ratings, SeasonBuild(own, _files(box_prior=other)).on()[0])
    assert (
        SeasonBuild(pack, _files(box_prior=other)).on()[0]["joint_impact"] - ratings["joint_impact"]
    ).abs().max() > 0.01
    # unlike a height-free pack it still reads height and position
    moved = SeasonBuild(own, _other_bodies(_files())).on()[0]
    assert (moved["joint_impact"] - ratings["joint_impact"]).abs().max() > 0.01
    with pytest.raises(ValueError, match="on its own box prior with the tracking correction needs"):
        replace(own, amounts={"tracking": 1.0})
    priors = season.files.box_prior.select(pl.col("player_id", "season").cast(pl.Int64), *SIDES)
    tracked = replace(own, amounts={"tracking": 1.0}, priors=priors)
    tracked.save(tmp_path / "own.zip")
    again = SeasonPack.load(tmp_path / "own.zip")
    assert again.own_box_prior is True and again.height_free is False
    assert again.priors is not None and again.priors.equals(priors)
    with zipfile.ZipFile(tmp_path / "own.zip") as z:
        words = json.loads(z.read("pack.json"))
        assert words["own_box_prior"] is True and "height_free" not in words
    pack.save(tmp_path / "plain.zip")
    with zipfile.ZipFile(tmp_path / "plain.zip") as z:
        assert "own_box_prior" not in json.loads(z.read("pack.json"))  # so the packages before still read it


def _height_free(pack: SeasonPack) -> SeasonPack:
    """The pack as a height-free one: its own model without its two body terms, its two height settings at 0."""
    base = pack.models["base"]
    keep = [i for i, n in enumerate(base.feature_names) if n not in build.BODY_FEATURES]
    names = [base.feature_names[i] for i in keep]
    model = replace(base, feature_names=names, o_coef=base.o_coef[:, keep], d_coef=base.d_coef[:, keep])
    settings = pack.settings | dict.fromkeys(build.HEIGHT_SETTINGS, 0.0)
    return replace(pack, height_free=True, models={"base": model}, settings=settings)


def _other_bodies(files: SeasonFiles) -> SeasonFiles:
    """The files with every listed height and position given to the player after."""
    moved = (pl.col(c).shift(1).fill_null(pl.col(c).last()) for c in ("height_in", "position_num"))
    files.static = files.static.with_columns(*moved)
    return files


def test_a_height_free_season_reads_nobodys_height_or_position(pack, season) -> None:
    free = _height_free(pack)
    assert len(pack.models["base"].feature_names) - len(free.models["base"].feature_names) == 2
    listed = _files().static
    assert listed["height_in"].n_unique() > 5 and listed["position_num"].n_unique() > 2
    given = _files()
    built = SeasonBuild(free, given)
    assert given.static.equals(listed)  # the caller's files keep their bodies, for a build that reads them
    # the fixture's season has no per-stat forecasts; they read these two frames, so they are checked themselves
    assert built.files.static["height_in"].unique().to_list() == [build.SAME_HEIGHT]
    assert built.files.static["position_num"].unique().to_list() == [build.SAME_POSITION]
    assert built.players["height_in"].unique().to_list() == [build.SAME_HEIGHT]
    assert season.players["height_in"].n_unique() > 5
    ratings, belief = built.on()
    again, belief_again = SeasonBuild(free, _other_bodies(_files())).on()
    _same(ratings, again)
    _same(belief, belief_again)
    _same(SeasonBuild(free, _files()).on(MIDWAY)[0], SeasonBuild(free, _other_bodies(_files())).on(MIDWAY)[0])
    # it makes its own box prior: the published one reads height and position
    _same(ratings, SeasonBuild(free, _files(box_prior=season.files.box_prior.clear())).on()[0])
    # the same pack reading bodies does move with them: newcomers start by height, the box prior has both terms
    bodies = replace(free, height_free=False, models=pack.models, settings=pack.settings)
    own = _files(box_prior=season.files.box_prior.clear())
    moved = SeasonBuild(bodies, _other_bodies(_files(box_prior=season.files.box_prior.clear()))).on()[0]
    assert (SeasonBuild(bodies, own).on()[0]["joint_impact"] - moved["joint_impact"]).abs().max() > 0.01
    assert (ratings["joint_impact"] - season.on()[0]["joint_impact"]).abs().max() > 0.01


def test_everyone_gets_the_same_body(season) -> None:
    static = _files().static
    same = build.same_body(static)
    assert same.columns == static.columns and same.height == static.height
    assert same["height_in"].unique().to_list() == [build.SAME_HEIGHT]
    assert same["position_num"].unique().to_list() == [build.SAME_POSITION]
    assert same.drop("height_in", "position_num").equals(static.drop("height_in", "position_num"))
    assert build.same_body(static.drop("position_num")).columns == static.drop("position_num").columns


def test_a_height_free_pack_that_reads_height_is_refused(pack, season, tmp_path) -> None:
    free = _height_free(pack)
    with pytest.raises(ValueError, match=r"reads height or position: \['height_rel', 'position_c'\]"):
        replace(free, models=pack.models)
    with pytest.raises(ValueError, match=r"reads height or position: \['entry_height_def'\]"):
        replace(free, settings=free.settings | {"entry_height_def": pack.settings["entry_height_def"]})
    with pytest.raises(ValueError, match=r"reads height or position: \['per_inch d'\]"):
        replace(free, per_inch={"o": 0.0, "d": 0.16})
    with pytest.raises(ValueError, match="needs the earlier seasons' priors"):
        replace(free, amounts={"tracking": 1.0})
    priors = season.files.box_prior.select(pl.col("player_id", "season").cast(pl.Int64), *SIDES)
    tracked = replace(free, amounts={"tracking": 1.0}, priors=priors)
    tracked.save(tmp_path / "free.zip")
    again = SeasonPack.load(tmp_path / "free.zip")
    assert again.height_free is True and again.priors is not None and again.priors.equals(priors)
    assert pack.height_free is False and pack.priors is None  # a pack written before there was one
    pack.save(tmp_path / "plain.zip")
    with zipfile.ZipFile(tmp_path / "plain.zip") as z:
        assert "height_free" not in json.loads(z.read("pack.json"))  # so the packages before still read it
    with zipfile.ZipFile(tmp_path / "free.zip") as z:
        assert json.loads(z.read("pack.json"))["height_free"] is True


def test_a_game_without_a_log_stops_the_build(pack) -> None:
    files = _files()
    first = files.logs["game_id"].min()
    files.logs = files.logs.filter(pl.col("game_id") != first)
    with pytest.raises(ValueError, match=f"1 games have possessions but no game log yet.*{first}"):
        SeasonBuild(pack, files)


def test_files_the_raw_store_lacks(tmp_path) -> None:
    shutil.copytree(_FX / "raw", tmp_path / "raw")
    (tmp_path / "raw/leaguegamelog/1999/playoffs_p.json").unlink()

    def files() -> SeasonFiles:
        return build.season_files(1999, "10", read=_read, raw=str(tmp_path / "raw"), coaches=_NO_COACHES)

    assert files().logs.height == files().player_logs.height == 405  # no playoffs yet
    (tmp_path / "raw/leaguegamelog/1999/regular-season.json").unlink()
    with pytest.raises(FileNotFoundError, match="leaguegamelog/1999/regular-season is not in the raw store"):
        files()


def test_a_pack_reads_back_what_it_wrote(pack, tmp_path) -> None:
    pack.save(tmp_path / "again.zip")
    again = SeasonPack.load(tmp_path / "again.zip")
    for name in ("season", "league_id", "settings", "amounts", "blend", "pad_poss", "next_opening", "per_inch"):
        assert getattr(again, name) == getattr(pack, name), name
    for name in ("belief", "games", "mix", "ages"):
        assert getattr(again, name).equals(getattr(pack, name)), name
    assert again.goal is None
    assert sorted(again.grams) == sorted(pack.grams) == [1997, 1998]
    for y, g in pack.grams.items():
        assert np.array_equal(again.grams[y].gram, g.gram)
        assert np.array_equal(g.gram, g.gram.T)
        assert np.array_equal(again.grams[y].xty, g.xty)
    halves = replace(pack, grams={1998: replace(pack.grams[1998], gram=pack.grams[1998].gram / 2)})
    with pytest.raises(ValueError, match="1998 are not whole numbers"):
        halves.save(tmp_path / "halves.zip")


def test_packed_games_give_the_same_games_back(season) -> None:
    f = season.files
    regular = f.possessions.filter(pl.col("game_id").str.starts_with("102"))
    games = player_stat_games(f.player_logs, regular.drop_nulls(_LINEUP).with_columns(season=pl.lit(1999)))
    games = games.sort("player_id", "game_date", "game_id")
    again = build.unpacked_games(build.packed_games(games)).select(games.columns)
    assert games.height == again.height > 300
    for c in games.columns:
        if games[c].dtype == pl.Float64:
            np.testing.assert_allclose(again[c].to_numpy(), games[c].to_numpy(), atol=1e-9, err_msg=c)
        else:
            assert again[c].to_list() == games[c].to_list(), c


def test_every_play_gets_the_possession_that_ends_at_or_after_it(season) -> None:
    plays, poss = _read("", "wnba_play_by_play_1999.parquet"), season.files.possessions
    ends: dict[str, list[tuple[int, int]]] = {}
    for g, n, at in poss.select("game_id", "possession_number", "end_order_index").iter_rows():
        ends.setdefault(g, []).append((at, n))
    want = [
        min(((at, n) for at, n in ends[str(g).zfill(10)] if at >= i), default=(0, None))[1]
        for g, i in plays.select("game_id", "order_index").iter_rows()
    ]
    got = season.files.plays[1999]
    assert got["order_index"].to_list() == plays["order_index"].to_list()
    assert got["possession_number"].to_list() == want
    assert build.numbered_plays(got, poss) is got


def test_points_for_height(season) -> None:
    box = season.files.box_prior.with_columns(o_box_next="o_box_prior", d_box_next="d_box_prior")
    tall = dict(season.players.select("player_id", "height_in").iter_rows())
    gone = box["player_id"][0]
    players = season.players.filter(pl.col("player_id") != gone)
    got = build.lean_by_height(box, players, {"o": 0.0, "d": 0.178}, "10")
    for new, old in zip(got.iter_rows(named=True), box.iter_rows(named=True), strict=True):
        inches = 0.0 if old["player_id"] == gone else (tall[old["player_id"]] or 73) - 73
        assert new["player_id"] == old["player_id"]
        for c in ("d_box_prior", "d_box_next"):
            assert new[c] == pytest.approx(old[c] + 0.178 * inches)
        assert (new["o_box_prior"], new["o_box_next"]) == (old["o_box_prior"], old["o_box_next"])
    assert build.lean_by_height(box, players, {"o": 0.0, "d": 0.0}, "10") is box


def test_the_steps_of_the_box_prior_add_up(season) -> None:
    plain = season.files.box_prior
    # real box priors standing in for the versions: each player's own, moved on by a different number of players
    shifted = {
        name: plain.with_columns(pl.col(c).shift(k, fill_value=0.0) for c in SIDES)
        for k, name in enumerate(("base", "line", "line_more", "shot_mix", "line_next", "line_more_next"))
    }
    got = build.box_with_steps(plain, shifted, {"line": 0.9, "shot_mix": 0.4, "line_more": 0.7, "goaltends": 0.0})
    v = {n: f[SIDES].to_numpy() for n, f in shifted.items()}
    now = plain[SIDES].to_numpy() + 0.9 * (v["line"] - v["base"])
    now = now + 0.4 * (v["shot_mix"] - v["line"]) + 0.7 * (v["line_more"] - v["line"])
    ahead = now + 0.3 * (v["line_next"] - v["line"]) + 0.7 * (v["line_more_next"] - v["line_more"])
    np.testing.assert_allclose(got[SIDES].to_numpy(), now, atol=1e-12)
    np.testing.assert_allclose(got[["o_box_next", "d_box_next"]].to_numpy(), ahead, atol=1e-12)


@pytest.mark.parametrize(
    ("league_id", "season", "want"), [("00", 2026, (4, 720)), ("10", 2005, (2, 1200)), ("10", 2006, (4, 600))]
)
def test_how_long_a_game_is(league_id, season, want) -> None:
    assert tuple(build.game_length(league_id, season).values()) == want


def test_how_decided_a_game_of_two_halves_is(season) -> None:
    rows = build.game_decided(season.files.possessions, **build.game_length("10", 1999))
    assert rows["period"].max() == 2
    lead: dict[str, dict[int, float]] = {}
    in_order = rows.with_row_index("i").sort("game_id", "period", "possession_number")
    want = np.zeros(rows.height)
    for r in in_order.iter_rows(named=True):
        points = lead.setdefault(r["game_id"], {})
        us = r["offense_team_id"]
        ahead = points.get(us, 0.0) - sum(v for t, v in points.items() if t != us)
        left = max(r["start_seconds_remaining"] + (1200 if r["period"] == 1 else 0), 30)
        want[r["i"]] = 1 - np.exp(-((ahead / (13 * np.sqrt(left / 2400))) ** 2) / 2)
        points[us] = points.get(us, 0.0) + r["points"]
    np.testing.assert_allclose(rows["decided"], want, atol=1e-12)
    assert want.max() > 0.99

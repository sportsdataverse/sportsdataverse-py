"""Running-score rebuild in the shared ESPN basketball pbp builder (nba / wnba / mbb / wbb).

Every payload is a real ESPN summary: the committed ``summary_*.json`` captures or verbatim
copies of the hoopR / wehoop raw stores (provenance in ``fixtures/espn/basketball_pbp/README.md``).
Two tests mutate a real payload in-test (a dropped header score, nulled per-play scores) to
reach branches no committed game exercises; they say so where they do it.
"""

from __future__ import annotations

import math

import copy
import gzip
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mbb import mbb_pbp
from sportsdataverse.mbb.mbb_play_by_play import helper_mbb_play_by_play
from sportsdataverse.nba import nba_pbp
from sportsdataverse.nba.nba_play_by_play import helper_nba_play_by_play
from sportsdataverse.wbb import wbb_pbp
from sportsdataverse.wbb.wbb_play_by_play import (
    _fill_free_throw_value,
    _fill_missing_points,
    helper_wbb_play_by_play,
)
from sportsdataverse.wnba import wnba_pbp
from sportsdataverse.wnba.wnba_play_by_play import helper_wnba_play_by_play

FIX = Path(__file__).parent / "fixtures" / "espn"
BB = FIX / "basketball_pbp"
MODULES = {"nba": nba_pbp, "wnba": wnba_pbp, "mbb": mbb_pbp, "wbb": wbb_pbp}
BUILDERS = {
    "nba": helper_nba_play_by_play,
    "wnba": helper_wnba_play_by_play,
    "mbb": helper_mbb_play_by_play,
    "wbb": helper_wbb_play_by_play,
}


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return self._payload


def _raw(name: str) -> dict:
    if name.endswith(".gz"):
        with gzip.open(BB / name, "rt", encoding="utf-8") as f:
            return json.load(f)
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def _final(lg: str, name: str, monkeypatch: pytest.MonkeyPatch) -> dict:
    """The processed payload the producers store and the builder reads (espn_<lg>_pbp output)."""
    raw = _raw(name)
    mod = MODULES[lg]
    monkeypatch.setattr(mod, "download", lambda url, **kwargs: _Resp(copy.deepcopy(raw)))
    # espn_<lg>_pbp defaults to the release frame; the builder reads the processed dict
    kw = {"return_parsed": False}
    return getattr(mod, f"espn_{lg}_pbp")(game_id=int(raw["header"]["id"]), **kw)


def _espn(final: dict) -> pl.DataFrame:
    """ESPN's own per-play scores, in the payload's array order."""
    return pl.DataFrame(
        {
            "home": [p.get("homeScore") for p in final["plays"]],
            "away": [p.get("awayScore") for p in final["plays"]],
        },
        schema={"home": pl.Int32, "away": pl.Int32},
        strict=False,
    )


def _build(lg: str, final: dict) -> tuple[pl.DataFrame, pl.DataFrame]:
    return BUILDERS[lg](final), _espn(final)


def _at_seq(df: pl.DataFrame, seq: int) -> tuple[int, int]:
    row = df.filter(pl.col("sequence_number") == seq).row(0, named=True)
    return row["home_score"], row["away_score"]


def _last(df: pl.DataFrame) -> tuple[int, int]:
    row = df.row(df.height - 1, named=True)
    return row["home_score"], row["away_score"]


def _changed_rows(out: pl.DataFrame, espn: pl.DataFrame) -> int:
    return int(((out["home_score"] != espn["home"]) | (out["away_score"] != espn["away"])).sum())


def _never_falls(out: pl.DataFrame) -> bool:
    return bool(
        (out["home_score"].diff().drop_nulls() >= 0).all() and (out["away_score"].diff().drop_nulls() >= 0).all()
    )


def test_late_keyed_play_rebases_every_later_row(monkeypatch: pytest.MonkeyPatch) -> None:
    out, espn = _build("nba", _final("nba", "nba_401766458.json.gz", monkeypatch))
    assert out.height == 496 and out.columns[-1] == "score_source"
    assert out["score_source"].unique().to_list() == ["rebuilt"]
    # array order: the late-keyed seq 738 sits before seq 658 and is never moved
    seqs = out["sequence_number"].to_list()
    assert seqs.index(738) == 438 and seqs.index(658) == 439
    assert _at_seq(out, 738) == (109, 87)
    assert _at_seq(out, 658) == _at_seq(out, 659) == (109, 87)  # ESPN: 108-87
    assert _at_seq(out, 660) == (111, 87)  # ESPN: 110-87
    assert _last(out) == (120, 95)  # ESPN: 119-95; header final 120-95
    assert _changed_rows(out, espn) == 57
    assert _never_falls(out)


def test_made_free_throws_with_zero_score_value_count_one(monkeypatch: pytest.MonkeyPatch) -> None:
    final = _final("nba", "nba_400829116.json.gz", monkeypatch)
    fts = [p for p in final["plays"] if p.get("scoringPlay") and "Free Throw" in (p.get("type.text") or "")]
    assert fts and all((p.get("scoreValue") or 0) == 0 for p in fts)  # the 2013-2019 feed shape
    out, espn = _build("nba", final)
    assert out["score_source"].unique().to_list() == ["rebuilt"]
    assert _last(out) == (114, 105) and (espn["home"][-1], espn["away"][-1]) == (112, 105)
    assert _never_falls(out)
    made = out.filter(pl.col("scoring_play"))
    assert set(made.filter(pl.col("type_text").str.contains("Free Throw"))["score_value"]) == {1}
    assert made["score_value"].sum() == 114 + 105


def test_free_throw_value_fills_only_made_free_throws_with_no_value() -> None:
    rows = [
        (True, 0, "Free Throw - 1 of 2", 1),
        (True, None, "MadeFreeThrow", 1),
        (True, 0, "Free_Throw_Clear_Path_1_of_2", 1),  # WNBA 2013-2018
        (True, 2, "Jump Shot", 2),
        (True, 0, "Layup Shot", 0),
        (False, 0, "Free Throw - 2 of 2", 0),
        (None, 0, "Free Throw - 1 of 1", 0),
        (True, 0, None, 0),
    ]
    cols = {"scoring_play": pl.Boolean, "score_value": pl.Int32, "type_text": pl.String, "want": pl.Int32}
    df = pl.DataFrame(rows, schema=cols, orient="row")
    out = _fill_free_throw_value(df)
    assert out["score_value"].to_list() == df["want"].to_list() and out.schema == df.schema


def test_existing_nba_fixture_rebuilds_its_one_dip(monkeypatch: pytest.MonkeyPatch) -> None:
    out, espn = _build("nba", _final("nba", "summary_nba.json", monkeypatch))
    assert out.height == 450 and out["score_source"].unique().to_list() == ["rebuilt"]
    assert _changed_rows(out, espn) == 17
    assert (espn["home"][90], espn["away"][90]) == (26, 22) and _at_seq(out, 128) == (26, 24)
    assert _last(out) == (111, 96)
    assert _never_falls(out)


def test_rebuild_that_misses_the_final_keeps_every_espn_value(monkeypatch: pytest.MonkeyPatch) -> None:
    out, espn = _build("nba", _final("nba", "nba_401704638.json.gz", monkeypatch))
    assert out.height == 531
    assert out["score_source"].unique().to_list() == ["espn"]
    assert _changed_rows(out, espn) == 0
    assert _last(out) == (104, 140)  # ESPN's last row; the scoring plays only sum to 104-139


# --- a feed that is missing scoring plays, whose ESPN score dips on its way to the final -------------


def _stored(name: str) -> dict:
    with gzip.open(BB / "final" / f"{name}.json.gz", "rt", encoding="utf-8") as f:
        return json.load(f)


def _summed(out: pl.DataFrame, side: str) -> pl.Series:
    """The side's scoring plays summed in feed order (what the rebuild gives)."""
    ours = pl.col("scoring_play") & (pl.col("team_id") == pl.col(f"{side}_team_id"))
    return out.select(pl.when(ours).then(pl.col("score_value")).otherwise(0).cum_sum().alias("s"))["s"]


def _rows_off_the_league_score(out: pl.DataFrame, v3: pl.DataFrame, slack: float) -> int:
    """Rows whose score the league's play-by-play never shows within ``slack`` seconds of their clock."""
    steps = v3.sort("order_index").select(
        "period", "seconds_remaining", pl.col("score_home", "score_away").cast(pl.Int64, strict=False)
    )
    off = 0
    for period, clock, home, away in out.select(
        "period_number", "clock_display_value", "home_score", "away_score"
    ).iter_rows():
        minutes, seconds = clock.split(":") if ":" in clock else ("0", clock)
        left = int(minutes) * 60 + float(seconds)
        before = pl.col("period") < period
        low, high = (
            [
                value or 0
                for value in steps.filter(before | ((pl.col("period") == period) & seen))
                .select(pl.col("score_home", "score_away").max())
                .row(0)
            ]
            for seen in (pl.col("seconds_remaining") > left + slack, pl.col("seconds_remaining") >= left - slack)
        )
        off += not (low[0] <= home <= high[0] and low[1] <= away <= high[1])
    return off


def test_a_feed_missing_plays_is_patched_where_espn_dips() -> None:
    # WBB 401588218 (2023-24): the plays sum short of 82-55, and ESPN shows two free throws at 3rd 2:11 as
    # 50 then 49. The patch orders them; ESPN's running maximum would call both 50.
    final = _stored("wbb_final_401588218")
    out, espn = helper_wbb_play_by_play(final), _espn(final)
    assert out["score_source"].unique().to_list() == ["patched"]
    assert out.schema["home_score"] == out.schema["away_score"] == pl.Int32
    assert _summed(out, "home")[-1] < 82 or _summed(out, "away")[-1] < 55
    assert _last(out) == (82, 55)
    assert _never_falls(out)
    changed = (out["home_score"] != espn["home"]).arg_true().to_list()
    assert espn["home"].gather(changed).to_list() == [50, 49]
    assert out["home_score"].gather(changed).to_list() == [49, 50]
    assert out["away_score"].equals(espn["away"], null_equal=True)


def test_a_patched_score_agrees_with_the_league_play_by_play() -> None:
    # NBA 400579512 (2014-15): ESPN drops from 73 to 72 for two substitutions; the league's feed says 73
    final = _stored("nba_final_400579512")
    out, espn = helper_nba_play_by_play(final), _espn(final)
    assert out["score_source"].unique().to_list() == ["patched"]
    assert _last(out) == (95, 83)
    assert _never_falls(out)
    changed = (out["home_score"] != espn["home"]).arg_true().to_list()
    assert espn["home"].gather(changed).to_list() == [72, 72]
    assert out["home_score"].gather(changed).to_list() == [73, 73]

    games = pl.read_parquet(BB / "v3" / "nba_schedule_crosswalk_2015.parquet")
    (v3_id,) = games.filter(pl.col("espn_game_id") == "400579512")["nba_game_id"].to_list()
    v3 = pl.read_parquet(BB / "v3" / "nba_play_by_play_2015.parquet").filter(pl.col("game_id") == v3_id)
    # no row's score is more than a second away from a moment the league's feed shows that score
    assert _rows_off_the_league_score(out, v3, slack=1) == 0
    # and the league keyed both substitutions after the free throw that made it 73
    league = v3.sort("order_index").with_columns(pl.col("score_home").cast(pl.Int64, strict=False).cum_max())
    subs = league.with_columns(pl.col("score_home").forward_fill()).filter(
        pl.col("description").is_in(["SUB: Miles FOR Mahinmi", "SUB: Je. Green FOR Randolph"])
        & (pl.col("period") == 3)
        & (pl.col("seconds_remaining") == 16.9)
    )
    assert subs["score_home"].to_list() == [73, 73]


@pytest.mark.parametrize(("name", "missing"), [("nba_final_400579512", [4, 4]), ("wbb_final_401588218", [2, 0])])
def test_missing_points_are_placed_with_the_least_disagreement(name: str, missing: list[int]) -> None:
    # an independent way to the smallest disagreement on the real rows: |count - gap| is the sum over k of
    # |[count >= k] - [gap >= k]|, so each missing point picks its own first row, all of them tried
    final = _stored(name)
    build = helper_nba_play_by_play if name.startswith("nba") else helper_wbb_play_by_play
    out, espn = build(final), _espn(final)
    shortfalls = []
    for side in ("home", "away"):
        posted, summed = espn[side].to_numpy(), _summed(out, side).to_numpy()
        total = _last(out)[side == "away"]
        short = int(total - summed[-1])
        shortfalls.append(short)
        filled = _fill_missing_points(posted, summed, total)
        assert filled.tolist() == out[f"{side}_score"].to_list()
        gap = posted.astype(int) - summed
        least = np.maximum(-gap, 0).sum() + np.maximum(gap - short, 0).sum()
        for k in range(1, short + 1):
            seen = gap >= k
            least += min(seen[:row].sum() + (~seen[row:]).sum() for row in range(len(gap)))
        assert np.abs(filled - posted).sum() == least
    assert shortfalls == missing


def test_missing_official_final_keeps_espn(monkeypatch: pytest.MonkeyPatch) -> None:
    final = _final("nba", "nba_401766458.json.gz", monkeypatch)
    # In-test mutation of the real payload: a pre-tip live header carries no score.
    final["header"]["competitions"][0]["competitors"][0].pop("score")
    out, espn = _build("nba", final)
    assert out["score_source"].unique().to_list() == ["espn"]
    assert _changed_rows(out, espn) == 0 and _last(out) == (119, 95)


def test_null_espn_scores_are_filled_when_rebuilt(monkeypatch: pytest.MonkeyPatch) -> None:
    final = _final("nba", "nba_401766458.json.gz", monkeypatch)
    # In-test mutation of the real payload: ten rows with no per-play home score.
    for p in final["plays"][100:110]:
        p["homeScore"] = None
    out, espn = _build("nba", final)
    assert espn["home"].null_count() == 10
    assert out["score_source"].unique().to_list() == ["rebuilt"]
    assert out["home_score"].null_count() == 0 and _last(out) == (120, 95)
    assert out.schema["home_score"] == pl.Int32 and out.schema["score_source"] == pl.String


@pytest.mark.parametrize(
    ("lg", "name", "rows", "periods", "final"),
    [
        ("wnba", "summary_wnba.json", 418, 5, (67, 62)),  # quarters + OT
        ("mbb", "summary_mbb.json", 294, 2, (75, 60)),  # halves
        ("wbb", "summary_wbb.json", 360, 4, (87, 75)),  # quarters
        ("mbb", "mbb_401830342.json.gz", 426, 4, (75, 81)),  # halves + 2OT
    ],
)
def test_clean_feeds_rebuild_to_espn_exactly(
    monkeypatch: pytest.MonkeyPatch, lg: str, name: str, rows: int, periods: int, final: tuple[int, int]
) -> None:
    out, espn = _build(lg, _final(lg, name, monkeypatch))
    assert out.height == rows and out["period_number"].max() == periods
    assert out["score_source"].unique().to_list() == ["rebuilt"]
    assert _changed_rows(out, espn) == 0 and _last(out) == final


def test_wnba_halves_era_stale_base(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2004-06-18, two 20-minute halves: ESPN ends 61-69, official 63-69
    out, espn = _build("wnba", _final("wnba", "wnba_240618004.json.gz", monkeypatch))
    assert out["period_number"].max() == 2 and out["score_source"].unique().to_list() == ["rebuilt"]
    assert (espn["home"][-1], espn["away"][-1]) == (61, 69) and _last(out) == (63, 69)
    assert (espn["home"][116], espn["away"][116]) == (12, 22) and _at_seq(out, 119) == (14, 22)
    assert _changed_rows(out, espn) == 245
    assert _never_falls(out)


def test_mbb_neutral_site_scores_follow_the_header_sides(monkeypatch: pytest.MonkeyPatch) -> None:
    final = _final("mbb", "mbb_401829457.json.gz", monkeypatch)
    assert final["header"]["competitions"][0]["neutralSite"] is True
    out, espn = _build("mbb", final)
    assert out["home_team_id"].unique().to_list() == [155]  # UND, header home, 58 points
    assert (espn["home"][-1], espn["away"][-1]) == (75, 58)  # ESPN's rows carry CCU in homeScore
    assert out["score_source"].unique().to_list() == ["rebuilt"] and _last(out) == (58, 75)
    first = out.filter(pl.col("scoring_play") == True).row(0, named=True)
    assert first["team_id"] == 155 and (first["home_score"], first["away_score"]) == (3, 0)
    assert _changed_rows(out, espn) == 533
    assert _never_falls(out)


def test_wbb_halves_era_late_free_throws(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2013-14, two halves: ESPN ends 52-54, official 54-56; the last two rows were never re-based
    out, espn = _build("wbb", _final("wbb", "wbb_400550784.json.gz", monkeypatch))
    assert out["period_number"].max() == 2 and out["score_source"].unique().to_list() == ["rebuilt"]
    assert (espn["home"][-1], espn["away"][-1]) == (52, 54) and _last(out) == (54, 56)
    assert _changed_rows(out, espn) == 2
    assert _never_falls(out)


@pytest.mark.parametrize("lg", ["nba", "wbb"])
def test_a_stored_game_spread_is_published_signed(lg: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Old captures baked ESPN's signed spread into ``gameSpread``, newer ones an unsigned one; the release
    publishes ESPN's signed home line, ``-home_team_spread``, either way (ACC-0214).

    Mutated in-test: the real ``summary_nba.json`` payload with every play's line rewritten to the old shape
    (available, a -4.5 ``gameSpread``, home favored, ``homeTeamSpread`` +4.5). The builder is shared, so
    the WBB builder reads the same payload.
    """
    final = _final("nba", "summary_nba.json", monkeypatch)
    old = {"gameSpread": -4.5, "homeFavorite": True, "gameSpreadAvailable": True, "homeTeamSpread": 4.5}
    final["plays"] = [{**p, **old} for p in final["plays"]]
    out = BUILDERS[lg](final)
    assert out["game_spread"].unique().to_list() == [-4.5]
    unsigned = {**final, "plays": [{**p, "gameSpread": 4.5} for p in final["plays"]]}
    assert BUILDERS[lg](unsigned)["game_spread"].unique().to_list() == [-4.5]
    assert out["home_team_spread"].unique().to_list() == [4.5]  # the side is kept, positive = home favored
    assert out["home_favorite"].unique().to_list() == [True]
    # a stored flag that disagrees with the signed spread follows the spread; a pick'em keeps its flag
    final["plays"] = [{**p, "homeFavorite": False} for p in final["plays"]]
    assert BUILDERS[lg](final)["home_favorite"].unique().to_list() == [True]
    final["plays"] = [{**p, "gameSpread": 0.0, "homeTeamSpread": 0.0} for p in final["plays"]]
    pickem = BUILDERS[lg](final)
    assert pickem["home_favorite"].unique().to_list() == [False]
    assert [math.copysign(1.0, v) for v in pickem["game_spread"].unique()] == [1.0]  # 0.0, never -0.0
    # a payload without homeTeamSpread is signed by homeFavorite
    no_margin = [{k: v for k, v in p.items() if k != "homeTeamSpread"} for p in final["plays"]]
    final["plays"] = [{**p, "gameSpread": 4.5, "homeFavorite": True} for p in no_margin]
    assert BUILDERS[lg](final)["game_spread"].unique().to_list() == [-4.5]
    final["plays"] = [{**p, "gameSpread": 0.0, "homeFavorite": True} for p in no_margin]
    assert [math.copysign(1.0, v) for v in BUILDERS[lg](final)["game_spread"].unique()] == [1.0]


@pytest.mark.parametrize(
    ("name", "rows", "source"),
    [
        ("nba_401161490", 430, "rebuilt"),
        ("nba_400578427", 440, "patched"),
        ("wnba_290630017", 390, "rebuilt"),
        ("nba_401810469", 0, None),  # ends 129-107 with 14.4 seconds left; the final is 138-110
        ("wnba_401105109", 0, None),  # stops with 2:08 left
    ],
)
def test_a_none_source_game_is_kept_when_its_plays_reach_the_final(
    name: str, rows: int, source: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ESPN writes ``playByPlaySource: "none"`` on real games it still sends plays for."""
    lg = name.split("_")[0]
    raw = _raw(f"none_source/{name}.json.gz")
    comp = raw["header"]["competitions"][0]
    assert comp["playByPlaySource"] == "none"
    final = _final(lg, f"none_source/{name}.json.gz", monkeypatch)
    assert len(final["plays"]) == len(raw["plays"]) > 10  # the stored game keeps what ESPN sent either way
    df = BUILDERS[lg](final)
    assert df.height == rows
    if rows:
        score = {c["homeAway"]: int(c["score"]) for c in comp["competitors"]}
        assert df["score_source"].unique().to_list() == [source]
        assert df.select("home_score", "away_score").row(-1) == (score["home"], score["away"])


@pytest.mark.parametrize("name", ["nba_401161490", "wnba_290630017"])
def test_a_none_source_game_in_progress_stays_out(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # the real payload with its status set back to in progress
    lg = name.split("_")[0]
    final = _final(lg, f"none_source/{name}.json.gz", monkeypatch)
    final["header"]["competitions"][0]["status"]["type"]["completed"] = False
    assert BUILDERS[lg](final).height == 0

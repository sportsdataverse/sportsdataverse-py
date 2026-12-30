"""``espn_{mbb,nba,wbb,wnba}_pbp`` return the release play-by-play frame, offline.

Payloads are the committed ESPN summary captures in ``tests/fixtures/espn/basketball_pbp/``
(provenance in its README), served as the HTTP body. The release contract is the committed
``load_<lg>_pbp`` returns table (``_returns_schemas.SCHEMAS``, captured from the published
parquets): every column the function emits must be a release column with the release dtype, except
processor columns a release may lack (from ``_espn_basketball_roles.ROLE_COLUMNS``,
``_basketball_pbp_flags.ESPN_DESCRIPTOR_SCHEMA`` and ``_basketball_possession_context.ESPN_CONTEXT_SCHEMA``),
which come last, after the release columns, with their own dtypes.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse._basketball_pbp_flags import ESPN_DESCRIPTOR_SCHEMA
from sportsdataverse._basketball_possession_context import ESPN_CONTEXT_SCHEMA
from sportsdataverse._espn_basketball_roles import ROLE_COLUMNS
from sportsdataverse._returns_schemas import SCHEMAS
from sportsdataverse.basketball.espn_order_repairs import ORDER_COLUMNS
from sportsdataverse.basketball.espn_v3_placement import PLACEMENT_COLUMNS
from sportsdataverse.mbb import mbb_pbp
from sportsdataverse.nba import nba_pbp
from sportsdataverse.wbb import wbb_pbp
from sportsdataverse.wnba import wnba_pbp

#: The columns the processor adds, all of them published.
EXTRA = {**ROLE_COLUMNS, **ESPN_DESCRIPTOR_SCHEMA, **ESPN_CONTEXT_SCHEMA}

BB = Path(__file__).parent / "fixtures" / "espn" / "basketball_pbp"
MODULES = {"nba": nba_pbp, "mbb": mbb_pbp, "wbb": wbb_pbp, "wnba": wnba_pbp}
CASES = [("mbb", g) for g in (401830342, 401856600, 401829457, 401812161, 401828345)] + [
    ("nba", g) for g in (401766458, 400829116, 401704638, 260312029)
]
CASES += [("wbb", g) for g in (401364640, 400509734, 293170052, 273130043, 283430164)] + [
    ("wnba", g) for g in (400927398, 250603003, 240618004, 401726992)
]
# 2024 WNBA Finals G5, the committed Site v2 summary (tests/fixtures/espn/README.md): sub-second clocks
SUMMARIES = {("wnba", 401726992): BB.parent / "summary_wnba.json"}
# Columns every season of the four releases carries (play_id: derived from id at load, not shipped).
CORE = {
    "game_play_number", "id", "play_id", "sequence_number", "type_id", "type_text", "text", "away_score", "home_score",
    "period_number", "clock_display_value", "scoring_play", "shooting_play", "score_value", "team_id",
    "athlete_id_1", "athlete_id_2", "game_id", "season", "season_type", "home_team_id", "away_team_id",
    "game_spread", "home_team_spread", "game_date", "game_date_time", "coordinate_x", "coordinate_y",
    "coordinate_x_raw", "coordinate_y_raw", "athlete_name_1", "athlete_name_2", "athlete_name_3", "score_source",
}  # fmt: skip
# Release columns a single game does not emit: the MBB season-level win-probability enrichment,
# and payload fields only some games' plays carry (MBB and WBB mediaId; NBA type.abbreviation, and
# pointsAttempted / shortDescription / wallclock, which the 2006 and 2016 payloads predate).
NOT_PER_GAME = {
    "mbb": {"pregame_home_prob", "home_win_prob", "media_id"},
    "nba": {"type_abbreviation", "points_attempted", "short_description", "wallclock"},
    # WBB: the season-level win-probability enrichment, and the fields older payloads predate
    "wbb": {"espn_home_wp", "espn_away_wp", "espn_tie_percentage", "pregame_home_prob", "home_win_prob"}
    | {"points_attempted", "short_description", "wallclock", "media_id"},
    "wnba": {"type_abbreviation", "points_attempted", "short_description", "wallclock"},
}
# Added when the release files are built, or only on request (``order_repairs`` / ``v3_placement``).
_SECOND_CHANCE = {"chance_number", "is_second_chance_play", "is_second_chance_possession", "sc_play_pts"}
RELEASE_ONLY = {
    **dict.fromkeys(("nba", "wnba"), _SECOND_CHANCE | set(PLACEMENT_COLUMNS)),
    **dict.fromkeys(("mbb", "wbb"), _SECOND_CHANCE | set(ORDER_COLUMNS) | {"wp_pace_prior"}),
}
# In the WBB files up to 2023 only: later builds no longer carry the neighbouring plays' game_half.
RELEASE_ONLY["wbb"] |= {"lag_game_half", "lead_game_half"}
# In the WNBA release (2005-2010) and the MBB release (2027 on) only.
NOT_IN_RELEASE = {"nba": ["shot_value"], "mbb": [], "wbb": ["shot_value"], "wnba": []}


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return copy.deepcopy(self._payload)


def _raw(lg: str, gid: int) -> dict:
    if (lg, gid) in SUMMARIES:
        return json.loads(SUMMARIES[(lg, gid)].read_text(encoding="utf-8"))
    with gzip.open(BB / f"{lg}_{gid}.json.gz", "rt", encoding="utf-8") as f:
        return json.load(f)


def _call(monkeypatch: pytest.MonkeyPatch, lg: str, payload: dict, **kw):
    monkeypatch.setattr(MODULES[lg], "download", lambda url, **kwargs: _Resp(payload))
    return getattr(MODULES[lg], f"espn_{lg}_pbp")(game_id=int(payload["header"]["id"]), **kw)


@pytest.mark.parametrize(("lg", "gid"), CASES)
def test_default_is_the_release_frame(monkeypatch: pytest.MonkeyPatch, lg: str, gid: int) -> None:
    raw = _raw(lg, gid)
    df = _call(monkeypatch, lg, raw)
    release = SCHEMAS[f"loader_schemas:load_{lg}_pbp"]

    assert isinstance(df, pl.DataFrame)
    assert [c for c in df.columns if c not in release] == NOT_IN_RELEASE[lg]
    assert {c: str(df.schema[c]) for c in df.columns if c in release and df.schema[c] != release[c]} == {}
    assert {c: df.schema[c] for c in EXTRA} == EXTRA
    assert CORE <= set(df.columns)
    assert set(release) - set(df.columns) <= NOT_PER_GAME[lg] | RELEASE_ONLY[lg]
    assert not RELEASE_ONLY[lg] & set(df.columns)
    assert df.schema["id"] == pl.Int64 and df.schema["team_id"] == pl.Int32 == df.schema["athlete_id_1"]

    assert df["id"].to_list() == [int(p["id"]) for p in raw["plays"]]
    # play_id: the id again, as an Int64, right after it (the name the game-story / WP frames use)
    assert df.schema["play_id"] == pl.Int64 and df["play_id"].to_list() == df["id"].to_list()
    assert df.columns.index("play_id") == df.columns.index("id") + 1
    assert df["game_id"].unique().to_list() == [gid]
    comp = raw["header"]["competitions"][0]
    home = next(c for c in comp["competitors"] if c["homeAway"] == "home")
    away = next(c for c in comp["competitors"] if c["homeAway"] == "away")
    assert df["home_team_id"].unique().to_list() == [int(home["team"]["id"])]
    assert df["away_team_id"].unique().to_list() == [int(away["team"]["id"])]
    last = df.row(-1, named=True)
    if last["score_source"] == "rebuilt":
        assert (last["home_score"], last["away_score"]) == (int(home["score"]), int(away["score"]))

    names = {
        int(a["athlete"]["id"]): a["athlete"]["displayName"]
        for t in raw["boxscore"]["players"]
        for s in t["statistics"]
        for a in s["athletes"]
    }
    named = df.filter(pl.col("athlete_id_1").is_in(list(names)))
    assert named.height > 0
    assert named["athlete_name_1"].to_list() == [names[i] for i in named["athlete_id_1"]]

    # the docstring's shot-chart example runs on the frame
    shots = df.filter(pl.col("shooting_play") == True).select(  # noqa: E712
        "period_number", "clock_display_value", "team_id", "coordinate_x", "coordinate_y", "score_value", "text"
    )
    assert shots.height > 0


@pytest.mark.parametrize("lg", list(MODULES))
def test_return_parsed_false_keeps_the_game_dict(monkeypatch: pytest.MonkeyPatch, lg: str) -> None:
    gid = next(g for x, g in CASES if x == lg)
    raw = _raw(lg, gid)
    game = _call(monkeypatch, lg, raw, return_parsed=False)
    assert isinstance(game, dict) and game["gameId"] == gid
    assert [p["id"] for p in game["plays"]] == [int(p["id"]) for p in raw["plays"]]
    assert "period.number" in game["plays"][0]
    assert _call(monkeypatch, lg, raw, raw=True)["plays"] == raw["plays"]


@pytest.mark.parametrize("lg", list(MODULES))
def test_return_as_pandas(monkeypatch: pytest.MonkeyPatch, lg: str) -> None:
    raw = _raw(lg, next(g for x, g in CASES if x == lg))
    pdf = _call(monkeypatch, lg, raw, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    df = _call(monkeypatch, lg, raw)
    assert list(pdf.columns) == df.columns
    # nullable ids stay integer, as load_<lg>_pbp(return_as_pandas=True) returns them (never float)
    assert df["athlete_id_2"].null_count() > 0
    assert str(pdf["athlete_id_2"].dtype) == "int32[pyarrow]"
    assert dict(pdf.dtypes) == dict(df.to_pandas(use_pyarrow_extension_array=True).dtypes)


@pytest.mark.parametrize("lg", list(MODULES))
@pytest.mark.parametrize("empty", ["ten_plays", "no_pbp_source", "no_pbp_source_live"])
def test_a_game_without_play_by_play_is_the_release_schema(
    monkeypatch: pytest.MonkeyPatch, lg: str, empty: str
) -> None:
    # hoopR's helper returns NULL on <= 10 plays; the frame is the release's zero-row schema
    raw = _raw(lg, next(g for x, g in CASES if x == lg))
    if empty == "ten_plays":
        raw["plays"] = raw["plays"][:10]
    else:
        comp = raw["header"]["competitions"][0]
        comp["playByPlaySource"] = "none"
        if empty == "no_pbp_source":  # the feed breaks off before the last points
            raw["plays"] = raw["plays"][: len(raw["plays"]) // 2]
        else:  # every play is there, but the game is not over
            comp["status"]["type"]["completed"] = False
    df = _call(monkeypatch, lg, raw)
    release = SCHEMAS[f"loader_schemas:load_{lg}_pbp"]
    assert df.height == 0
    assert dict(df.schema) == {**release, **EXTRA}
    assert df.columns == [*release, *NOT_IN_RELEASE[lg]]


@pytest.mark.parametrize(("lg", "gid"), CASES)
def test_columns_come_in_the_release_order(monkeypatch: pytest.MonkeyPatch, lg: str, gid: int) -> None:
    # so the frame stacks with load_<lg>_pbp output (pl.concat how="vertical" needs the same order)
    df = _call(monkeypatch, lg, _raw(lg, gid))
    assert df.columns == [c for c in SCHEMAS[f"loader_schemas:load_{lg}_pbp"] if c in df.columns] + NOT_IN_RELEASE[lg]


def test_wnba_sub_second_clocks_are_float(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2024 payloads carry "53.1"-style clocks in the last minute; the release keeps them Float64
    df = _call(monkeypatch, "wnba", _raw("wnba", 401726992))
    assert df.schema["clock_seconds"] == pl.Float64
    assert (df["clock_seconds"] % 1 != 0).any()


def test_unattributed_plays_retain_event_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = _raw("mbb", 401830342)
    sparse = [int(p["id"]) for p in payload["plays"] if "team" not in p and "participants" not in p]
    assert sparse and sparse[0] == 401830342114335176
    frame = _call(monkeypatch, "mbb", payload)
    rows = frame.filter(pl.col("id").is_in(sparse))
    assert rows["id"].to_list() == rows["play_id"].to_list() == sparse
    assert rows["game_id"].unique().to_list() == [401830342]

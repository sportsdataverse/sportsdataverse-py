"""season_type / season_type_id / is_postseason on the CFB game-level loaders (offline, real rows).

Fixtures (tests/cfb/fixtures/season_type/): the first rows of five real 2024 games from the
published espn_cfb_pbp / espn_cfb_model_pbp / espn_cfb_drives / espn_cfb_team_box /
espn_cfb_player_box assets, and those games' rows of the published cfb_schedules asset --
Alabama vs Western Kentucky (regular season, week 1), the first FBS bowl (postseason week 1),
two FCS playoff games (the 2024-12-21 semifinal and the 2025-01-07 final, both postseason
week 1), and an FCS quarterfinal ESPN labels regular season (week 16).
schedule_championships_2024_2025.parquet holds every 2024 and 2025 schedule row whose notes
mention a championship: the FCS / D-II / D-III brackets and the conference title games.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.cfb._season_type as st
from sportsdataverse.cfb import cfb_loaders
from sportsdataverse.cfb.cfb_player_slots import _SLOT_COLUMNS

FIX = Path(__file__).parent / "fixtures" / "season_type"
REGULAR, BOWL, FCS_SEMI, FCS_FINAL = 401628319, 401677077, 401729786, 401680057
FCS_QF = 401729785  # 2024-12-14 FCS quarterfinal: ESPN season_type "regular", week 16
LOADERS = [
    cfb_loaders.load_cfb_pbp,
    cfb_loaders.load_cfb_model_pbp,
    cfb_loaders.load_cfb_drives,
    cfb_loaders.load_cfb_team_box,
    cfb_loaders.load_cfb_player_box,
]
#: release asset file name -> fixture
_ASSETS = {
    "play_by_play_2024.parquet": "pbp_2024",
    "model_pbp_2024.parquet": "model_pbp_2024",
    "drives_2024.parquet": "drives_2024",
    "team_box_2024.parquet": "team_box_2024",
    "player_box_2024.parquet": "player_box_2024",
}


def _sched() -> pl.DataFrame:
    return pl.read_parquet(FIX / "schedule_2024.parquet")


@pytest.fixture
def schedule(monkeypatch):
    calls = []

    def fake(seasons, return_as_pandas=False):
        calls.append(seasons)
        return _sched()

    monkeypatch.setattr(st, "load_cfb_schedule", fake)
    return calls


@pytest.fixture
def releases(monkeypatch):
    def fake(url):
        name = _ASSETS.get(url.rsplit("/", 1)[-1])
        return pl.read_parquet(FIX / f"{name}.parquet") if name else None

    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", fake)


@pytest.mark.parametrize("loader", LOADERS)
def test_loader_carries_the_schedule_values_and_dtypes(loader, schedule, releases):
    out = loader(2024)
    sched = _sched()
    assert out.schema["season_type"] == sched.schema["season_type"] == pl.String
    assert out.schema["season_type_id"] == sched.schema["season_type_id"] == pl.Int64
    assert out.schema["is_postseason"] == pl.Boolean
    got = out.select("game_id", "season_type", "season_type_id").unique().sort("game_id")
    want = sched.select("game_id", "season_type", "season_type_id").sort("game_id")
    assert got.equals(want)
    assert dict(got.select("game_id", "season_type").iter_rows())[FCS_FINAL] == "postseason"
    assert schedule == [[2024]]


@pytest.mark.parametrize("loader", LOADERS)
def test_is_postseason_marks_the_fcs_round_espn_labels_regular(loader, schedule, releases):
    out = loader(2024)
    games = dict(out.select("game_id", pl.struct("season_type", "is_postseason")).unique().iter_rows())
    assert games[FCS_QF] == {"season_type": "regular", "is_postseason": True}
    assert games[REGULAR] == {"season_type": "regular", "is_postseason": False}
    assert all(games[g]["is_postseason"] for g in (BOWL, FCS_SEMI, FCS_FINAL))
    if "week" in out.columns:  # the through-week cut the docs give keeps only the regular-season game
        regular = (pl.col("season_type") == "regular") & (pl.col("is_postseason") == False)  # noqa: E712
        assert set(out.filter(regular & (pl.col("week") <= 16))["game_id"].to_list()) == {REGULAR}


@pytest.mark.parametrize("season", [2024, 2025])
def test_is_postseason_matches_the_fcs_bracket_and_skips_conference_title_games(monkeypatch, season):
    champ = pl.read_parquet(FIX / "schedule_championships_2024_2025.parquet").filter(pl.col("season") == season)
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: champ)
    out = st._attach_season_type(champ.select("game_id", "season"))
    flag = dict(out.select("game_id", "is_postseason").iter_rows())
    notes = dict(champ.select("game_id", "notes").iter_rows())
    fcs = {g for g, n in notes.items() if n.startswith("FCS Championship")}
    # a 24-team bracket: 8 first-round, 8 second-round, 4 quarterfinal, 2 semifinal games and the final
    assert len(fcs) == 23 and all(flag[g] for g in fcs)
    labelled_regular = champ.filter(pl.col("game_id").is_in(list(fcs)) & (pl.col("season_type") == "regular"))
    assert labelled_regular.height == 20  # every round before the semifinals
    lower = {g for g, n in notes.items() if n.startswith(("Division II Championship", "Division III Championship"))}
    assert lower and all(flag[g] for g in lower)
    title = champ.filter((pl.col("game_id").is_in(list(fcs | lower)) == False) & (pl.col("season_type") == "regular"))
    assert title.height > 0 and not any(flag[g] for g in title["game_id"])
    assert "SWAC Championship" in set(title["notes"])


def test_row_order_and_count_are_kept(schedule, releases):
    raw = pl.read_parquet(FIX / "pbp_2024.parquet")
    out = cfb_loaders.load_cfb_pbp(2024)
    assert out.height == raw.height
    assert out.select(raw.columns).equals(raw)
    assert out["season_type_id"].to_list() == out["seasonType"].to_list()
    # an asset that predates the player slots still returns them, null, with their documented dtypes
    assert {c: out.schema[c] for c in _SLOT_COLUMNS} == _SLOT_COLUMNS
    assert out.select(pl.col(list(_SLOT_COLUMNS)).null_count().sum()).row(0) == (out.height,) * len(_SLOT_COLUMNS)


def test_slot_columns_take_their_documented_dtypes(schedule, releases, monkeypatch):
    """An asset that ships a slot column in another dtype (an R / pyreadr write of the ids as text) is cast."""
    raw = pl.read_parquet(FIX / "pbp_2024.parquet")
    texty = raw.with_columns(pl.col("game_id").cast(pl.String).alias("td_player_id"))
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda url: texty)
    out = cfb_loaders.load_cfb_pbp(2024)
    assert out.schema["td_player_id"] == pl.Int64
    assert out["td_player_id"].to_list() == raw["game_id"].cast(pl.Int64).to_list()


def test_week_filter_alone_leaks_the_postseason(schedule, releases):
    out = cfb_loaders.load_cfb_pbp(2024)
    leaked = set(out.filter(pl.col("week") <= 1)["game_id"].to_list())
    assert {BOWL, FCS_SEMI, FCS_FINAL} <= leaked
    through_1 = out.filter((pl.col("season_type") == "regular") & (pl.col("week") <= 1))
    assert set(through_1["game_id"].to_list()) == {REGULAR}


def test_pandas_return(schedule, releases):
    out = cfb_loaders.load_cfb_player_box(2024, return_as_pandas=True)
    assert {"season_type", "season_type_id", "is_postseason"} <= set(out.columns)


def test_game_missing_from_schedule(monkeypatch, releases):
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: _sched().filter(pl.col("game_id") != FCS_SEMI))
    pbp = cfb_loaders.load_cfb_pbp(2024).filter(pl.col("game_id") == FCS_SEMI)
    # the play-by-play's own seasonType fills the gap, with the schedule's label for it
    assert set(pbp.select("season_type", "season_type_id", "is_postseason").iter_rows()) == {("postseason", 3, True)}
    for loader in (cfb_loaders.load_cfb_player_box, cfb_loaders.load_cfb_drives):
        box = loader(2024).filter(pl.col("game_id") == FCS_SEMI)
        assert box.height > 0
        nulls = box.select(pl.col("season_type", "season_type_id", "is_postseason").null_count()).row(0)
        assert nulls == (box.height,) * 3


def test_release_that_ships_the_columns_is_not_rejoined(monkeypatch):
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: pytest.fail("schedule should not be read"))
    df = pl.DataFrame(
        {"game_id": [1], "season": [2024], "season_type": ["regular"], "season_type_id": [2], "is_postseason": [False]}
    )
    out = st._attach_season_type(df.with_columns(pl.col("season_type_id").cast(pl.Int32)))
    assert out.schema["season_type_id"] == pl.Int64 and out["season_type"].to_list() == ["regular"]


def test_release_that_ships_only_the_pair_still_gets_is_postseason(schedule):
    # CFBPlayProcess output ships season_type / season_type_id but not the flag: the schedule fills it
    pair = _sched().select("game_id", "season_type", "season_type_id")
    out = st._attach_season_type(pl.read_parquet(FIX / "pbp_2024.parquet").join(pair, on="game_id"))
    assert schedule == [[2024]]
    assert out.filter(pl.col("game_id") == FCS_QF)["is_postseason"].to_list() == [True] * 3


def test_no_season_resolved_gives_the_documented_empty_frame(monkeypatch):
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda url: None)
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: pytest.fail("schedule should not be read"))
    with pytest.warns(Warning):
        out = cfb_loaders.load_cfb_pbp(2024)
    assert out.height == 0
    assert out.schema["season_type"] == pl.String and out.schema["season_type_id"] == pl.Int64
    assert out.schema["is_postseason"] == pl.Boolean


def test_pbp_values_come_from_the_schedule_not_seasontype(monkeypatch):
    # a schedule label that disagrees with seasonType wins, so the join (not the fallback) is what fills it
    sched = _sched().with_columns(
        season_type=pl.when(pl.col("game_id") == FCS_FINAL).then(pl.lit("offseason")).otherwise("season_type")
    )
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: sched)
    raw = pl.read_parquet(FIX / "pbp_2024.parquet")
    out = st._attach_season_type(raw)
    assert set(out.filter(pl.col("game_id") == FCS_FINAL)["season_type"]) == {"offseason"}
    no_type = st._attach_season_type(raw.drop("seasonType"))
    assert no_type.filter(pl.col("game_id") == BOWL)["season_type_id"].to_list() == [3, 3, 3]


def test_duplicate_schedule_rows_do_not_fan_out(monkeypatch):
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: pl.concat([_sched(), _sched()]))
    raw = pl.read_parquet(FIX / "player_box_2024.parquet")
    assert st._attach_season_type(raw).height == raw.height


def test_one_column_shipped_is_rederived_and_empty_input_gets_typed_nulls(schedule):
    raw = pl.read_parquet(FIX / "player_box_2024.parquet").with_columns(season_type=pl.lit("bogus"))
    out = st._attach_season_type(raw)
    assert "bogus" not in out["season_type"].to_list() and out["season_type_id"].null_count() == 0
    empty = st._attach_season_type(raw.drop("season_type").clear())
    assert empty.schema["season_type"] == pl.String and empty.schema["season_type_id"] == pl.Int64


def test_game_id_dtype_mismatch_raises(schedule):
    df = pl.DataFrame({"game_id": [str(REGULAR)], "season": [2024]})
    with pytest.raises(TypeError, match="game_id dtype"):
        st._attach_season_type(df)


def test_label_map_matches_the_schedule():
    pairs = set(_sched().select("season_type_id", "season_type").iter_rows())
    assert all(st.CFB_SEASON_TYPE_LABELS[i] == label for i, label in pairs)


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("game_id,label,type_id", [(401628455, "regular", 2), (401677179, "postseason", 3)])
def test_parser_emits_the_schedule_names(game_id, label, type_id):
    """CFBPlayProcess stamps season_type / season_type_id from the summary header on every play."""
    import json

    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    summary = json.loads((FIX.parent / f"summary_{game_id}.json").read_text(encoding="utf-8"))
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    plays = proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)["plays"]
    assert plays and {(p["season_type"], p["season_type_id"], p["seasonType"]) for p in plays} == {
        (label, type_id, type_id)
    }


def test_mixed_release_schemas_fill_the_null_rows(monkeypatch):
    # one season's asset ships the pair, another does not: diagonal concat leaves nulls to fill
    monkeypatch.setattr(st, "load_cfb_schedule", lambda s: _sched().filter(pl.col("game_id") != FCS_SEMI))
    raw = pl.read_parquet(FIX / "player_box_2024.parquet")
    shipped = raw.filter(pl.col("game_id") == FCS_SEMI).with_columns(
        season_type=pl.lit("postseason"), season_type_id=pl.lit(3, pl.Int64)
    )
    mixed = pl.concat([raw.filter(pl.col("game_id") != FCS_SEMI), shipped], how="diagonal_relaxed")
    out = st._attach_season_type(mixed)
    assert (
        out.height == mixed.height
        and out.select(pl.sum_horizontal(pl.col("season_type", "season_type_id").null_count())).item() == 0
    )
    assert dict(out.select("game_id", "season_type").unique().iter_rows())[BOWL] == "postseason"
    semi = out.filter(pl.col("game_id") == FCS_SEMI).select("season_type", "season_type_id", "is_postseason")
    assert set(semi.iter_rows()) == {("postseason", 3, True)}

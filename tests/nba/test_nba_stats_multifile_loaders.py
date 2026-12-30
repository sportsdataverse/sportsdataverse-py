"""Offline + live tests for the multi-asset ``nba_stats_*`` release loaders.

Offline tests monkeypatch ``_read_release_parquet`` so the file-name fan-out, the
START -> END year translation, the discriminator stamping and the filter guards
run without the network. Live tests (``SDV_PY_LIVE_TESTS=1``) read the release.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse._returns_schemas import SCHEMAS
from sportsdataverse._codegen_runtime import SeasonNotFoundError
from sportsdataverse.nba import nba_loaders_extra as x
from sportsdataverse.wnba import load_wnba_stats_matchups
from tests.conftest import skip_if_no_live

BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"


@pytest.fixture
def urls(monkeypatch):
    """Record every requested URL; serve a 1-row frame with no discriminator columns."""
    seen: list[str] = []

    def fake(url, *args, **kwargs):
        seen.append(url)
        return pl.DataFrame({"player_id": [1]})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    return seen


def test_synergy_reads_all_72_files_of_a_season_by_end_year(urls):
    out = x.load_nba_stats_synergy(2024)
    assert len(urls) == 72 == len(set(urls))
    assert all(u.startswith(BASE + "nba_stats_synergy/") and u.endswith("_2025.parquet") for u in urls)
    assert BASE + "nba_stats_synergy/playoffs_isolation_defensive_totals_2025.parquet" in urls
    assert not any("cut_defensive" in u for u in urls), "cut has no defensive split on the tag"
    # discriminators the rows lacked are stamped from the file name, season as END year
    assert sorted(out["season_type"].unique()) == ["playoffs", "regular-season"]
    assert sorted(out["per_mode"].unique()) == ["pergame", "totals"]
    assert out["season"].unique().to_list() == [2025]
    assert out.schema["season"] == pl.Int64


def test_synergy_filters_narrow_the_fan_out(urls):
    x.load_nba_stats_synergy([2023, 2024], season_type="playoffs", per_mode="totals", play_type="cut")
    assert urls == [BASE + f"nba_stats_synergy/playoffs_cut_offensive_totals_{y}.parquet" for y in (2024, 2025)]


@pytest.mark.parametrize(
    "kwargs",
    [{"season_type": "Playoffs"}, {"per_mode": "per_game"}, {"play_type": "pnr"}, {"type_grouping": []}],
)
def test_synergy_unknown_filter_raises_before_the_network(urls, kwargs):
    with pytest.raises(ValueError, match="expected one of"):
        x.load_nba_stats_synergy(2024, **kwargs)
    assert urls == []


def test_synergy_explicit_unpublished_pair_warns_and_reads_the_rest(urls):
    with pytest.warns(UserWarning, match="cut/defensive"):
        x.load_nba_stats_synergy(
            2024, season_type="playoffs", per_mode="totals", type_grouping="defensive", play_type=["cut", "isolation"]
        )
    assert urls == [BASE + "nba_stats_synergy/playoffs_isolation_defensive_totals_2025.parquet"]


def test_synergy_unpublished_combination_raises(urls):
    with pytest.raises(ValueError, match="no .* split is published"):
        x.load_nba_stats_synergy(2024, type_grouping="defensive", play_type="transition")


def test_existing_columns_are_never_overwritten(monkeypatch):
    def fake(url, *args, **kwargs):
        return pl.DataFrame({"season": [1999], "season_type": ["kept"], "per_mode": ["kept"]})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    out = x.load_nba_stats_hustle_player(2024, season_type="playoffs", per_mode="pergame")
    assert out.row(0) == (1999, "kept", "kept")


def test_hustle_entities_read_their_own_files(urls):
    x.load_nba_stats_hustle_player(2015, season_type="regular-season")
    x.load_nba_stats_hustle_team(2015, per_mode="totals")
    assert urls == [
        BASE + "nba_stats_hustle/leaguehustlestatsplayer_regular-season_pergame_2016.parquet",
        BASE + "nba_stats_hustle/leaguehustlestatsplayer_regular-season_totals_2016.parquet",
        BASE + "nba_stats_hustle/leaguehustlestatsteam_regular-season_totals_2016.parquet",
        BASE + "nba_stats_hustle/leaguehustlestatsteam_playoffs_totals_2016.parquet",
    ]


def test_matchups_default_to_the_regular_season_and_rollup_takes_both(urls):
    pairs = x.load_nba_stats_matchups(2024, per_mode="totals")
    x.load_nba_stats_matchups_rollup(2024, season_type="playoffs", per_mode="pergame")
    assert urls == [
        BASE + "nba_stats_matchups/leagueseasonmatchups_regular-season_totals_2025.parquet",
        BASE + "nba_stats_matchups/matchupsrollup_playoffs_pergame_2025.parquet",
    ]
    assert pairs.select("season_type", "per_mode", "season").row(0) == ("regular-season", "totals", 2025)


def test_wnba_matchups_read_the_calendar_season_they_name(urls):
    """A WNBA season is one year: the asset of 2025 is ``_2025``, never the NBA's one-later END year."""
    pairs = load_wnba_stats_matchups(2025, per_mode="totals")
    load_wnba_stats_matchups([2024, 2025], season_type="playoffs", per_mode="pergame")
    assert urls == [
        BASE + "wnba_stats_matchups/leagueseasonmatchups_regular-season_totals_2025.parquet",
        BASE + "wnba_stats_matchups/leagueseasonmatchups_playoffs_pergame_2024.parquet",
        BASE + "wnba_stats_matchups/leagueseasonmatchups_playoffs_pergame_2025.parquet",
    ]
    assert pairs.select("season_type", "per_mode", "season").row(0) == ("regular-season", "totals", 2025)


def test_wnba_matchups_come_back_in_the_documented_order(monkeypatch):
    """Both per modes: ``matchup_time_sec`` is in the totals files only and sits before ``season``."""
    documented = list(SCHEMAS["autodoc/wnba/load_wnba_stats_matchups"])

    def fake(url, *args, **kwargs):
        cols = [c for c in documented if "totals" in url or c != "matchup_time_sec"]
        return pl.DataFrame({c: [1] for c in cols})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    out = load_wnba_stats_matchups(2025)
    assert out.columns == documented
    assert out["matchup_time_sec"].to_list() == [None, 1]


@skip_if_no_live
def test_wnba_matchups_live_columns_match_the_docs():
    out = load_wnba_stats_matchups([2023, 2026], season_type=None)
    assert out.columns == list(SCHEMAS["autodoc/wnba/load_wnba_stats_matchups"])
    assert out["season"].unique().sort().to_list() == [2023, 2026]
    key = ["season", "season_type", "per_mode", "off_player_id", "def_player_id"]
    assert not out.select(key).is_duplicated().any()


@pytest.mark.parametrize(
    ("fn", "stem"),
    [
        (x.load_nba_stats_draft_combine_stats, "draftcombinestats"),
        (x.load_nba_stats_draft_combine_anthro, "draftcombineplayeranthro"),
        (x.load_nba_stats_draft_combine_drills, "draftcombinedrillresults"),
        (x.load_nba_stats_draft_combine_spot_shooting, "draftcombinespotshooting"),
        (x.load_nba_stats_draft_combine_nonstationary_shooting, "draftcombinenonstationaryshooting"),
    ],
)
def test_draft_combine_tables(fn, stem, urls):
    out = fn(2024)
    assert urls == [BASE + f"nba_stats_draft_combine/{stem}_2025.parquet"]
    assert sorted(out.columns) == ["player_id", "season"], "a combine file has no season_type / per_mode to stamp"


@pytest.mark.parametrize(
    ("fn", "floor"),
    [
        (x.load_nba_stats_synergy, 2015),
        (x.load_nba_stats_hustle_player, 2015),
        (x.load_nba_stats_matchups, 2017),
        (x.load_nba_stats_matchups_rollup, 2017),
        (load_wnba_stats_matchups, 2023),
        (x.load_nba_stats_draft_combine_stats, 2000),
    ],
)
def test_season_below_the_tag_floor_raises(fn, floor, urls):
    with pytest.raises(SeasonNotFoundError):
        fn([floor, floor - 1])
    assert urls == []


def test_season_with_no_asset_is_skipped_with_a_warning(monkeypatch):
    def fake(url, *args, **kwargs):
        return None if url.endswith("_2027.parquet") else pl.DataFrame({"team_id": [1]})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    with pytest.warns(UserWarning, match=r"load_nba_stats_hustle_team: no data for season\(s\) \[2026\]"):
        out = x.load_nba_stats_hustle_team([2025, 2026], season_type="regular-season", per_mode="totals")
    assert out.height == 1


def test_one_absent_file_inside_a_published_season_is_not_a_missing_season(monkeypatch, recwarn):
    def fake(url, *args, **kwargs):
        return None if "playoffs" in url else pl.DataFrame({"team_id": [1]})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    out = x.load_nba_stats_matchups_rollup(2025)
    assert out.height == 2 and sorted(out["season_type"].unique()) == ["regular-season"]
    assert not recwarn.list


def test_per_mode_dtype_drift_unions_to_the_supertype(monkeypatch):
    def fake(url, *args, **kwargs):
        if "totals" in url:
            return pl.DataFrame({"matchup_min": ["12:30"], "matchup_fgm": [3]})
        return pl.DataFrame({"matchup_min": [12.5], "matchup_fgm": [1.5]})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    out = x.load_nba_stats_matchups(2024)
    assert out.schema["matchup_min"] == pl.String
    assert out.schema["matchup_fgm"] == pl.Float64


# Column orders of the published nba_stats_hustle files leaguehustlestatsplayer_regular-season_{totals,pergame}_2025
# (parquet footers read 2026-12-15): the totals files put box_outs after box_out_player_rebs.
_HUSTLE_HEAD = [
    "player_id", "player_name", "team_id", "team_abbreviation", "age", "g", "min", "contested_shots",
    "contested_shots_2_pt", "contested_shots_3_pt", "deflections", "charges_drawn", "screen_assists", "screen_ast_pts",
    "off_loose_balls_recovered", "def_loose_balls_recovered", "loose_balls_recovered", "pct_loose_balls_recovered_off",
    "pct_loose_balls_recovered_def", "off_boxouts", "def_boxouts",
]  # fmt: skip
_HUSTLE_TAIL = ["pct_box_outs_off", "pct_box_outs_def", "pct_box_outs_team_reb", "pct_box_outs_reb", "season",
                "season_type", "per_mode"]  # fmt: skip
_HUSTLE_TOTALS = _HUSTLE_HEAD + ["box_out_player_team_rebs", "box_out_player_rebs", "box_outs"] + _HUSTLE_TAIL
_HUSTLE_PERGAME = _HUSTLE_HEAD + ["box_outs", "box_out_player_team_rebs", "box_out_player_rebs"] + _HUSTLE_TAIL


def _hustle_row(columns: list, per_mode: str) -> pl.DataFrame:
    text = {"player_name": "A", "team_abbreviation": "B", "season_type": "regular-season", "per_mode": per_mode}
    return pl.DataFrame({c: [text.get(c, 2025 if c == "season" else 1)] for c in columns})


@pytest.mark.parametrize("per_mode", ["totals", None])
def test_columns_come_back_in_the_documented_order(monkeypatch, per_mode):
    # Whichever file is read first, the documented order wins.
    def fake(url, *args, **kwargs):
        if "totals" in url:
            return _hustle_row(_HUSTLE_TOTALS, "totals")
        return _hustle_row(_HUSTLE_PERGAME, "pergame")

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    out = x.load_nba_stats_hustle_player(2024, season_type="regular-season", per_mode=per_mode)
    assert out.columns == _HUSTLE_PERGAME
    assert out.columns == list(SCHEMAS["autodoc/nba/load_nba_stats_hustle_player"])


def test_no_published_season_returns_an_empty_frame_and_pandas_round_trips(monkeypatch):
    monkeypatch.setattr(x, "_read_release_parquet", lambda url, *a, **k: None)
    with pytest.warns(UserWarning, match="no data"):
        out = x.load_nba_stats_draft_combine_drills(2024)
    assert isinstance(out, pl.DataFrame) and out.height == 0
    monkeypatch.setattr(x, "_read_release_parquet", lambda url, *a, **k: pl.DataFrame({"player_id": [1]}))
    pdf = x.load_nba_stats_draft_combine_drills(2024, return_as_pandas=True)
    assert not isinstance(pdf, pl.DataFrame) and list(pdf.columns) == ["player_id", "season"]


def test_loaders_are_exported_from_the_league_package():
    import sportsdataverse.nba as nba

    for name in x.__all__:
        assert getattr(nba, name) is getattr(x, name)
    assert callable(nba.load_nba_stats_draft)


def test_matchups_read_the_playoff_files_on_request(urls):
    x.load_nba_stats_matchups(2024, per_mode="totals", season_type="playoffs")
    x.load_nba_stats_matchups(2017, per_mode="pergame", season_type=None)
    assert urls == [
        BASE + "nba_stats_matchups/leagueseasonmatchups_playoffs_totals_2025.parquet",
        BASE + "nba_stats_matchups/leagueseasonmatchups_regular-season_pergame_2018.parquet",
        BASE + "nba_stats_matchups/leagueseasonmatchups_playoffs_pergame_2018.parquet",
    ]
    with pytest.raises(ValueError):
        x.load_nba_stats_matchups(2024, season_type="postseason")


@skip_if_no_live
def test_live_matchups_playoffs_read_the_release():
    """The real 2024-25 playoff file: playoff rows only (stats.nba.com season_id 4xxxx), and the default read
    leaves them out."""
    po = x.load_nba_stats_matchups(2024, per_mode="totals", season_type="playoffs")
    reg = x.load_nba_stats_matchups(2024, per_mode="totals")
    assert 0 < po.height < reg.height
    assert po["season_type"].unique().to_list() == ["playoffs"]
    assert po["season_id"].cast(pl.String).str.starts_with("4").all()
    assert reg["season_id"].cast(pl.String).str.starts_with("2").all()
    both = x.load_nba_stats_matchups(2024, per_mode="totals", season_type=None)
    assert both.height == po.height + reg.height


@skip_if_no_live
def test_live_synergy_and_hustle_read_the_release():
    syn = x.load_nba_stats_synergy(2024, season_type="regular-season", play_type="isolation")
    assert syn.height > 500
    assert set(syn["type_grouping"].unique()) == {"Offensive", "Defensive"}
    assert syn.schema["player_id"] == pl.Int64 and syn.schema["team_id"] == pl.Int64
    hustle = x.load_nba_stats_hustle_team(2024, per_mode="totals")
    assert hustle.height >= 30 and hustle["season"].unique().to_list() == [2025]


@skip_if_no_live
def test_live_matchups_combine_and_draft_read_the_release():
    rollup = x.load_nba_stats_matchups_rollup(2024, season_type="playoffs", per_mode="totals")
    assert set(rollup["position"].unique()) == {"G", "F", "C", "TOTAL"}
    combine = x.load_nba_stats_draft_combine_stats(2024)
    assert combine.height > 50 and combine["season"].unique().to_list() == [2025]
    from sportsdataverse.nba import load_nba_stats_draft

    draft = load_nba_stats_draft(2025)
    first = draft.filter(pl.col("overall_pick") == 1)
    assert first["player_name"].to_list() == ["Cooper Flagg"], "seasons is the draft year"


def test_pick_deduplicates_repeated_filter_values():
    from sportsdataverse.nba.nba_loaders_extra import _pick

    assert _pick("per_mode", ["totals", "totals", "pergame"], ("pergame", "totals")) == ("totals", "pergame")


_MULTIFILE = [
    "load_nba_stats_synergy",
    "load_nba_stats_hustle_player",
    "load_nba_stats_hustle_team",
    "load_nba_stats_matchups",
    "load_nba_stats_matchups_rollup",
    "load_nba_stats_draft_combine_stats",
    "load_nba_stats_draft_combine_anthro",
    "load_nba_stats_draft_combine_drills",
    "load_nba_stats_draft_combine_spot_shooting",
    "load_nba_stats_draft_combine_nonstationary_shooting",
]


@pytest.mark.parametrize("fn", _MULTIFILE)
def test_empty_schema_no_published_season_is_the_documented_table(fn, monkeypatch):
    """MD-3: no published season gives the documented columns with zero rows, never a (0, 0) frame."""
    from tests.conftest import documented_schema

    monkeypatch.setattr(x, "_read_release_parquet", lambda url, *a, **k: None)
    want = documented_schema(f"autodoc/nba/{fn}")
    with pytest.warns(UserWarning, match="no data"):
        out = getattr(x, fn)(2024)
    assert out.height == 0 and dict(out.schema) == want
    with pytest.warns(UserWarning, match="no data"):
        pdf = getattr(x, fn)(2024, return_as_pandas=True)
    import pandas as pd

    # R978-3: pandas, with the Arrow-backed dtypes a non-empty multi-file load has
    assert isinstance(pdf, pd.DataFrame) and len(pdf) == 0 and list(pdf.columns) == list(want)
    assert all(str(t).endswith("[pyarrow]") for t in pdf.dtypes)


def test_shooting_reads_the_named_table_by_end_year(monkeypatch):
    urls = []

    def fake(url, *a, **k):
        urls.append(url)
        return pl.DataFrame({"season": [int(url[-12:-8])], "corner_3_fga": [1.0], "team_id": [1]})

    monkeypatch.setattr(x, "_read_release_parquet", fake)
    out = x.load_nba_stats_shooting("team_shot_locations", [1996, 2024])
    assert sorted(urls) == [f"{BASE}nba_stats_shooting/team_shot_locations_{y}.parquet" for y in (1997, 2025)]
    assert out["season"].to_list() == [1997, 2025]


@pytest.mark.parametrize("table, first", x.NBA_STATS_SHOOTING_TABLES.items())
def test_shooting_starts_at_the_tables_own_first_season(table, first, monkeypatch):
    monkeypatch.setattr(x, "_read_release_parquet", lambda *a, **k: pytest.fail("read before the season check"))
    with pytest.raises(SeasonNotFoundError, match=str(first)):
        x.load_nba_stats_shooting(table, first - 1)


def test_shooting_rejects_an_unknown_table(monkeypatch):
    monkeypatch.setattr(x, "_read_release_parquet", lambda *a, **k: pytest.fail("read an unknown table"))
    with pytest.raises(ValueError, match="unknown table 'shots'"):
        x.load_nba_stats_shooting("shots", 2024)


@skip_if_no_live
def test_live_shooting_tables_hold_the_documented_columns():
    """Each table's first and newest full season: columns, dtypes, one row per key, corner threes that add up."""
    from tests.conftest import documented_schema

    want = documented_schema("autodoc/nba/load_nba_stats_shooting")
    seen = set()
    for table, first in x.NBA_STATS_SHOOTING_TABLES.items():
        for season in (first, 2024):
            df = x.load_nba_stats_shooting(table, season)
            assert df.height and dict(df.schema) == {c: t for c, t in want.items() if c in df.columns}, table
            assert set(df["season"]) == {season + 1}
            key = [
                c
                for c in ("player_id", "player_position", "team_id", "season_type", "per_mode", "defense_category")
                if c in df.columns
            ]
            assert not df.select(key).is_duplicated().any(), table
            seen |= set(df.columns)
            if "corner_3_fga" in df.columns:
                totals = df.filter(pl.col("per_mode") == "totals")
                assert (totals["left_corner_3_fga"] + totals["right_corner_3_fga"] == totals["corner_3_fga"]).all()
    assert seen == set(want), "a documented column no table has"


def test_repeated_seasons_reuse_one_read_and_keep_requested_order(monkeypatch):
    from pathlib import Path
    from threading import Event

    fixtures = Path(__file__).resolve().parents[1] / "fixtures"
    first = pl.read_parquet(fixtures / "bb_play_style/nba_hustle_player_2025.parquet")
    last = pl.read_parquet(fixtures / "bb_possessions_ended/nba_hustle_player_2026_team.parquet")
    finished = Event()
    calls = []

    def read(url):
        year = int(url[-12:-8])
        calls.append(year)
        if year == 2025:
            assert finished.wait(timeout=10)
            return first
        if year == 2026:
            finished.set()
            return last
        return None

    monkeypatch.setattr(x, "_read_release_parquet", read)
    with pytest.warns(UserWarning, match=r"season\(s\) \[2023\]"):
        actual = x.load_nba_stats_hustle_player(
            [2024, 2023, 2025, 2024, 2023], season_type="regular-season", per_mode="totals"
        )
    assert sorted(calls) == [2024, 2025, 2026]
    expected = pl.concat([first, last, first], how="diagonal_relaxed")
    assert actual.select(expected.columns).equals(expected)


def test_multifile_load_keeps_the_retry_flag_and_identifies_failed_season(monkeypatch, caplog):
    from sportsdataverse.errors import AssetFetchError

    failure = AssetFetchError("unavailable")
    failure.transient = True

    def read(url):
        raise failure

    monkeypatch.setattr(x, "_read_release_parquet", read)
    with pytest.raises(AssetFetchError) as caught:
        x.load_nba_stats_hustle_player(2024, season_type="regular-season", per_mode="totals")
    assert caught.value is failure and caught.value.transient
    assert "leaguehustlestatsplayer_regular-season_totals_2025.parquet for season 2024" in caplog.text


def test_synergy_checks_unhashable_choices_before_download(monkeypatch):
    raw = pl.read_parquet("tests/fixtures/bb_play_style/nba_synergy_2025.parquet")
    cuts = raw.filter(pl.col("play_type") == "Cut")
    calls = []

    def fetch(url):
        calls.append(url)
        return cuts

    monkeypatch.setattr(x, "_read_release_parquet", fetch)
    with pytest.raises(ValueError, match="play_type"):
        x.load_nba_stats_synergy(2024, play_type=[["cut"]])
    assert not calls
    result = x.load_nba_stats_synergy(
        2024, play_type=iter(["cut", "cut"]), season_type="regular-season", per_mode="totals"
    )
    assert len(calls) == 1
    assert result.select(cuts.columns).equals(cuts)

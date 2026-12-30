"""In-season NCAA -> ESPN game crosswalk: built from parsed contests, stamped back into them.

The 2026-27 schedule pages were captured before tip-off (no contest ids, no ESPN team
ids), so the schedules-only NCAA side built 0 contests and every published 2027 row
had a null ``espn_game_id``.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.scrape.ncaa import espn_game_xwalk as xwalk
from sportsdataverse.scrape.ncaa.parse import read_parsed_text, write_parsed


def _tree(tmp_path, contests):
    """A raw tree with a schedule_master, a pre-season schedules parquet and parsed contests."""
    lg = tmp_path / "mbb"
    (lg / "json").mkdir(parents=True)
    (lg / "schedules" / "parquet").mkdir(parents=True)
    pl.DataFrame(
        {"contest_id": [c for c, *_ in contests] + ["999"], "season": ["2027"] * len(contests) + ["2026"]}
    ).write_parquet(lg / "schedule_master.parquet")
    # Pre-season capture: contest ids and ESPN team ids not posted yet.
    pl.DataFrame(
        {
            "contest_id": [None],
            "game_date": ["11/03/2026"],
            "team": ["NJIT"],
            "home": ["NJIT"],
            "away": ["Saint Peter's"],
            "espn_team_id": [None],
            "opponent_espn_team_id": [None],
        },
        schema={
            "contest_id": pl.Utf8,
            "game_date": pl.Utf8,
            "team": pl.Utf8,
            "home": pl.Utf8,
            "away": pl.Utf8,
            "espn_team_id": pl.Utf8,
            "opponent_espn_team_id": pl.Utf8,
        },
    ).write_parquet(lg / "schedules" / "parquet" / "2027.parquet")
    for cid, date, home, away in contests:
        parsed = {
            "contest_id": cid,
            "linescore": [{"contest_id": cid, "game_date": f"{date} 04:00 PM", "espn_game_id": None}],
            "pbp": [{"game_date": date, "espn_game_id": None}],
            "teams": [
                {"team": "H", "espn_team_id": home, "side": "home", "espn_game_id": None},
                {"team": "A", "espn_team_id": away, "side": "away", "espn_game_id": None},
            ],
        }
        (lg / "json" / f"{cid}.json").write_text(json.dumps(parsed), encoding="utf-8")
    return tmp_path


def test_parsed_side_keys_the_season_from_parsed_contests(tmp_path):
    root = _tree(tmp_path, [("6615603", "11/08/2026", "2885", "2612")])
    side = xwalk.parsed_schedule_side(root, "mbb", 2027)
    # The synthetic line score carries no final, so both scores are null.
    assert side.rows() == [("6615603", pl.Series(["2026-11-08"]).str.to_date()[0], "2885", "2612", None, None)]
    assert xwalk.parsed_schedule_side(root, "mbb", 2025).height == 0


def test_build_matches_and_stamp_backfills_parsed_ids(tmp_path, monkeypatch):
    root = _tree(tmp_path, [("6615603", "11/08/2026", "2885", "2612"), ("6615604", "11/08/2026", "1", "2")])
    espn = pl.DataFrame(
        {
            "espn_game_id": ["401920865"],
            "game_date": pl.Series(["2026-11-08"]).str.to_date(),
            "home_espn_team_id": ["2885"],
            "away_espn_team_id": ["2612"],
        }
    )
    monkeypatch.setattr(xwalk, "espn_schedule_side", lambda league, season: espn)
    frame = xwalk.build_season_xwalk(root, "mbb", 2027)
    assert dict(zip(frame["contest_id"], frame["espn_game_id"])) == {"6615603": "401920865", "6615604": None}

    xwalk.write_season_xwalk(root, "mbb", 2027, frame)
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 1
    parsed = json.loads((root / "mbb" / "json" / "6615603.json").read_text(encoding="utf-8"))
    assert {r["espn_game_id"] for r in parsed["linescore"] + parsed["pbp"] + parsed["teams"]} == {"401920865"}
    untouched = json.loads((root / "mbb" / "json" / "6615604.json").read_text(encoding="utf-8"))
    assert untouched["teams"][0]["espn_game_id"] is None
    # Idempotent: nothing left to stamp.
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 0


# --- Real 2026-27 data -------------------------------------------------------
# ``mbb_2027_parsed.json``: three contests from ncaa-mbb-hoops-raw ``mbb/json/``
# (linescore row 1 and ``teams`` kept verbatim; every id null, as published).
# ``mbb_2027_espn_schedule.json``: ESPN's 2027 MBB schedule release, the dates
# around those games. 6615603 is NJIT vs Saint Peter's (exact match), 6626395
# is Harvard at UChicago, a home side with no NCAA-side ESPN id (single-team match),
# and 6640165 has no ESPN game.
_FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "ncaa_espn_game_xwalk"
_REAL_EXPECTED = {
    "6615603": ("401920865", "exact"),
    "6626395": ("401920355", "single_team"),
    "6640165": (None, None),
}


def _real_tree(tmp_path, monkeypatch):
    lg = tmp_path / "mbb"
    (lg / "json").mkdir(parents=True)
    contests = json.loads((_FIXTURES / "mbb_2027_parsed.json").read_text(encoding="utf-8"))
    pl.DataFrame({"contest_id": list(contests), "season": ["2027"] * len(contests)}).write_parquet(
        lg / "schedule_master.parquet"
    )
    for cid, parsed in contests.items():
        (lg / "json" / f"{cid}.json").write_text(json.dumps(parsed), encoding="utf-8")
    espn = pl.DataFrame(
        json.loads((_FIXTURES / "mbb_2027_espn_schedule.json").read_text(encoding="utf-8")),
        schema={
            "espn_game_id": pl.Utf8,
            "game_date": pl.Utf8,
            "home_espn_team_id": pl.Utf8,
            "away_espn_team_id": pl.Utf8,
        },
    ).with_columns(pl.col("game_date").str.to_date())
    monkeypatch.setattr(xwalk, "espn_schedule_side", lambda league, season: espn)
    return tmp_path


def _ids(root, cid):
    parsed = json.loads((root / "mbb" / "json" / f"{cid}.json").read_text(encoding="utf-8"))
    return {r.get("espn_game_id") for f in ("linescore", "teams") for r in parsed[f]}


def test_real_2027_contests_match_without_schedule_pages(tmp_path, monkeypatch):
    # No schedules parquet at all (WBB 2027 had none): the parsed side alone builds it.
    root = _real_tree(tmp_path, monkeypatch)
    frame = xwalk.build_season_xwalk(root, "mbb", 2027)
    got = {r["contest_id"]: (r["espn_game_id"], r["match_method"]) for r in frame.iter_rows(named=True)}
    assert got == _REAL_EXPECTED
    counts = xwalk.summarize(frame)
    assert counts["exact"] == counts["single_team"] == counts["unmatched"] == 1
    assert counts["contests"] == 3
    assert xwalk.parsed_schedule_side(root, "mbb", 2026).is_empty()


def test_real_2027_stamp_backfills_and_clears_stale_ids(tmp_path, monkeypatch):
    root = _real_tree(tmp_path, monkeypatch)
    # An earlier build had stamped a (now rejected) id onto the unmatched contest.
    stale = json.loads((root / "mbb" / "json" / "6640165.json").read_text(encoding="utf-8"))
    for row in stale["linescore"] + stale["teams"]:
        row["espn_game_id"] = "401999999"
    (root / "mbb" / "json" / "6640165.json").write_text(json.dumps(stale), encoding="utf-8")

    xwalk.write_season_xwalk(root, "mbb", 2027, xwalk.build_season_xwalk(root, "mbb", 2027))
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 3
    for cid, (espn_game_id, _) in _REAL_EXPECTED.items():
        assert _ids(root, cid) == {espn_game_id}, cid
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 0


def test_parsed_game_date_normalizes_box_date_forms():
    def date(value):
        return xwalk._parsed_game_date({"linescore": [{"game_date": value}]})

    assert date("11/08/2026 04:00 PM") == "11/08/2026"
    assert date("1/5/2026 7:00 PM") == "01/05/2026"
    assert date("1/5/26 7:00 PM") == "01/05/2026"
    assert date("TBA") is None


def test_real_2027_contests_stored_compressed_build_and_stamp_the_same(tmp_path, monkeypatch):
    root = _real_tree(tmp_path, monkeypatch)
    json_dir = root / "mbb" / "json"
    for path in list(json_dir.glob("*.json")):
        write_parsed(root, "mbb", path.stem, json.loads(path.read_text(encoding="utf-8")), compress=True)
    assert sorted(p.name for p in json_dir.iterdir()) == [f"{cid}.json.gz" for cid in sorted(_REAL_EXPECTED)]

    frame = xwalk.build_season_xwalk(root, "mbb", 2027)
    assert {r["contest_id"]: (r["espn_game_id"], r["match_method"]) for r in frame.iter_rows(named=True)} == (
        _REAL_EXPECTED
    )
    xwalk.write_season_xwalk(root, "mbb", 2027, frame)
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 2  # 6640165 has no ESPN game and is null already
    for cid, (espn_game_id, _) in _REAL_EXPECTED.items():
        parsed = json.loads(read_parsed_text(json_dir / f"{cid}.json.gz"))
        assert {r.get("espn_game_id") for f in ("linescore", "teams") for r in parsed[f]} == {espn_game_id}
    assert not list(json_dir.glob("*.json"))


def test_stamp_reapplies_after_conversion_and_reports_write_failure(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import parse

    root = _real_tree(tmp_path, monkeypatch)
    xwalk.write_season_xwalk(root, "mbb", 2027, xwalk.build_season_xwalk(root, "mbb", 2027))
    save = parse._save_record
    converted = []

    def convert_before_stamp(plain, before, text, **kwargs):
        monkeypatch.setattr(parse, "_save_record", save)
        current = json.loads(read_parsed_text(plain))
        converted.append(write_parsed(root, "mbb", plain.stem, current, compress=True))
        return save(plain, before, text, **kwargs)

    def fail(*args):
        raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(parse, "publish", fail)
        with pytest.raises(OSError, match="interrupted"):
            xwalk.stamp_parsed(root, "mbb", 2027)
    monkeypatch.setattr(parse, "_save_record", convert_before_stamp)
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 2
    (packed,) = converted
    expected = _REAL_EXPECTED[packed.name.split(".")[0]][0]
    game = json.loads(read_parsed_text(packed))
    assert {row["espn_game_id"] for row in game["teams"]} == {expected}
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 0


def test_old_stamp_cannot_restore_a_superseded_match(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import parse

    root = _real_tree(tmp_path, monkeypatch)
    frame = xwalk.build_season_xwalk(root, "mbb", 2027)
    xwalk.write_season_xwalk(root, "mbb", 2027, frame)
    save = parse._save_record
    converted = []

    def replace_mapping(plain, before, text, **kwargs):
        monkeypatch.setattr(parse, "_save_record", save)
        # The newer run rejects the match and converts the still-unstamped game.
        xwalk.write_season_xwalk(root, "mbb", 2027, frame.with_columns(espn_game_id=pl.lit(None, dtype=pl.Utf8)))
        current = json.loads(read_parsed_text(plain))
        converted.append(write_parsed(root, "mbb", plain.stem, current, compress=True))
        return save(plain, before, text, **kwargs)

    monkeypatch.setattr(parse, "_save_record", replace_mapping)
    with pytest.raises(FileExistsError, match="Crosswalk replaced"):
        xwalk.stamp_parsed(root, "mbb", 2027)
    (packed,) = converted
    assert all(row.get("espn_game_id") is None for row in json.loads(read_parsed_text(packed))["teams"])
    assert xwalk.stamp_parsed(root, "mbb", 2027) == 0


# --- Real games the teams and dates alone got wrong -------------------------
# ``wbb_contested_games.json``, per season: the schedule-page rows
# (``wbb/schedules/parquet/``), the parsed games (``teams`` and one line-score
# row per side of ``wbb/json/``), both from ncaa-wbb-hoops-raw 3c68cd5, and every
# game of the teams involved in ESPN's published schedule release that season.
# The 2018 and 2024 ids are the ones corrected by hand in the raw repository on
# 2026-12-25; all but the null one have the NCAA final, or a named ESPN typo.
_CONTESTED = {
    2025: {
        "6366743": ("401745958", "exact"),  # both pages cut a name short: Ohio (St.), Montana (St.)
        "5736343": ("401717074", "single_team"),  # 84-51 at the NCAA, 84-52 at ESPN: still the game
        "5785489": (None, None),  # an exhibition ESPN does not list
    },
    2018: {
        # Morehead St.'s page links each game to the next one's contest.
        "29698": ("400998613", "exact"),
        "30152": ("400993362", "exact"),
        "32414": ("400994177", "exact"),
        "38517": ("400996837", "exact"),  # 77-63 at the NCAA, 77-65 at ESPN
    },
    2024: {
        # ESPN also lists an unplayed copy, on the NCAA's date.
        "3970329": ("401612943", "score"),
        "3972571": ("401627781", "score"),
    },
    2017: {"320608": ("400913236", "single_team")},  # only the schedule page knows Bowling Green's id
    2013: {"628363": ("323642341", "score")},  # LIU Brooklyn is 112358 to the NCAA side, 2341 to ESPN
    2011: {"880037": ("303280001", "score")},  # one team without an ESPN id on the NCAA side
}


def _contested_tree(tmp_path, monkeypatch, season):
    """The raw tree and the ESPN release of one ``wbb_contested_games.json`` season."""
    from sportsdataverse import wbb

    case = json.loads((_FIXTURES / "wbb_contested_games.json").read_text(encoding="utf-8"))[str(season)]
    lg = tmp_path / "wbb"
    (lg / "json").mkdir(parents=True)
    (lg / "schedules" / "parquet").mkdir(parents=True)
    pl.DataFrame(case["schedule_pages"], infer_schema_length=None).write_parquet(
        lg / "schedules" / "parquet" / f"{season}.parquet"
    )
    pl.DataFrame({"contest_id": list(case["parsed"]), "season": [str(season)] * len(case["parsed"])}).write_parquet(
        lg / "schedule_master.parquet"
    )
    for cid, parsed in case["parsed"].items():
        (lg / "json" / f"{cid}.json").write_text(json.dumps(parsed), encoding="utf-8")
    espn = case["espn_schedule"]
    release = pl.DataFrame(espn["rows"], schema=espn["columns"], orient="row", infer_schema_length=None).with_columns(
        pl.col("game_date").str.to_date()
    )
    monkeypatch.setattr(wbb, "load_wbb_schedule", lambda seasons: release)
    return tmp_path


@pytest.mark.parametrize("season", sorted(_CONTESTED))
def test_real_contested_games_get_the_game_that_was_played(tmp_path, monkeypatch, season):
    root = _contested_tree(tmp_path, monkeypatch, season)
    frame = xwalk.build_season_xwalk(root, "wbb", season)
    got = {r["contest_id"]: (r["espn_game_id"], r["match_method"]) for r in frame.iter_rows(named=True)}
    assert got == _CONTESTED[season]


def test_schedule_pages_still_serve_a_contest_not_parsed(tmp_path, monkeypatch):
    root = _contested_tree(tmp_path, monkeypatch, 2018)
    (root / "wbb" / "json" / "38517.json").unlink()
    frame = xwalk.build_season_xwalk(root, "wbb", 2018)
    got = dict(zip(frame["contest_id"], frame["espn_game_id"]))
    assert got == {cid: espn_game_id for cid, (espn_game_id, _) in _CONTESTED[2018].items()}


def test_espn_final_of_an_unplayed_game_is_null(tmp_path, monkeypatch):
    # The release has 0-0 for a game not played; a 0 there is no final.
    _contested_tree(tmp_path, monkeypatch, 2024)
    side = xwalk.espn_schedule_side("wbb", 2024)
    unplayed = side.filter(pl.col("home_score").is_null() | pl.col("away_score").is_null())
    assert unplayed.height > 0
    assert unplayed["home_score"].null_count() == unplayed["away_score"].null_count() == unplayed.height


def test_same_final_against_another_team_far_away_is_not_a_match():
    # Real 2010-11 contest 880037 (Kent St. 53-47, no ESPN id for the opponent): the
    # game counts on the NCAA's date, a day off, and not two days off.
    from datetime import date

    ncaa = pl.DataFrame([("880037", date(2010, 11, 24), None, "2309", 47, 53)], schema=xwalk._SIDE_SCHEMA, orient="row")
    null = pl.DataFrame({"contest_id": ["880037"]}).with_columns(
        espn_game_id=pl.lit(None, dtype=pl.Utf8), match_method=pl.lit(None, dtype=pl.Utf8)
    )

    def matched(day):
        espn = pl.DataFrame(
            [("303280001", date(2010, 11, day), "1", "2309", 47, 53)],
            schema={"espn_game_id": pl.Utf8, **{k: v for k, v in xwalk._SIDE_SCHEMA.items() if k != "contest_id"}},
            orient="row",
        )
        return xwalk._match_finals(ncaa, espn, null)["espn_game_id"][0]

    assert [matched(day) for day in (22, 23, 24, 25, 26)] == [None, *["303280001"] * 3, None]


# Built cases: the saved seasons have none of these today. Contest and ESPN game: day, home, away, both scores.
_C1, _E1 = ("c1", 24, "10", "20", 70, 60), ("E1", 24, "10", "20", 70, 60)
_TYPO, _NEXT_DAY = ("E1", 24, "10", "20", 70, 61), ("E2", 25, "10", "30", 70, 60)


@pytest.mark.parametrize(
    "contests, games, tiers, want",
    [
        # ESPN's typo must not send a contest matched on both teams to the next day's opponent
        ([_C1], [_TYPO, _NEXT_DAY], {"c1": "E1"}, {"c1": "E1"}),
        # the teams met twice with one final, and the contest already has a game with it
        ([_C1], [_E1, ("E3", 28, "10", "20", 70, 60)], {"c1": "E1"}, {"c1": "E1"}),
        # the only game that fits belongs to another contest
        (
            [("c1", 24, "10", None, 70, 60), ("c2", 25, "10", "30", 70, 60)],
            [_NEXT_DAY],
            {"c1": None, "c2": "E2"},
            {"c1": None, "c2": "E2"},
        ),
        # two games fit
        ([("c1", 24, "10", None, 70, 60)], [_E1, _NEXT_DAY], {"c1": None}, {"c1": None}),
    ],
    ids=["typo", "rematch", "taken", "two-fit"],
)
def test_a_final_does_not_take_or_guess_another_game(contests, games, tiers, want):
    assert _after_finals(contests, games, tiers) == want


@pytest.mark.parametrize("method", [m for m in xwalk.MATCH_METHODS if m != "score"])
def test_only_a_match_on_one_team_moves_to_another_opponent(method):
    want = "E2" if method == "single_team" else "E1"
    assert _after_finals([_C1], [_TYPO, _NEXT_DAY], {"c1": "E1"}, method) == {"c1": want}


def _after_finals(contests, games, tiers, method="exact"):
    from datetime import date

    def side(rows, key):
        schema = {key: pl.Utf8, **{k: v for k, v in xwalk._SIDE_SCHEMA.items() if k != "contest_id"}}
        return pl.DataFrame([(i, date(2026, 11, day), *rest) for i, day, *rest in rows], schema=schema, orient="row")

    result = pl.DataFrame(
        [(c, e, method if e else None) for c, e in tiers.items()],
        schema={"contest_id": pl.Utf8, "espn_game_id": pl.Utf8, "match_method": pl.Utf8},
        orient="row",
    )
    out = xwalk._match_finals(side(contests, "contest_id"), side(games, "espn_game_id"), result)
    return dict(out.select("contest_id", "espn_game_id").iter_rows())


def test_same_day_games_need_the_opponent_to_resolve_the_team(monkeypatch):
    # The released slate puts team 339 on both sides of two games on December 16.
    season = Path(__file__).parents[2] / "fixtures/basketball_percentiles/wbb_2007_schedule.parquet"
    slate = pl.read_parquet(season).filter(pl.col("game_id").is_in([263500339, 263490062]))
    from sportsdataverse import wbb

    monkeypatch.setattr(wbb, "load_wbb_schedule", lambda seasons: slate)
    schedule = xwalk.espn_schedule_side("wbb", 2007)
    # Retain the ESPN id as a row label, then withhold the opponent.
    pairs = schedule.rename({"espn_game_id": "contest_id"})
    matched = xwalk._match_by_schedule(pairs, schedule).sort("contest_id")
    assert matched["espn_game_id"].to_list() == ["263490062", "263500339"]
    team_only = pairs.with_columns(
        pl.when(pl.col(k) == "339").then(pl.col(k)).alias(k) for k in ("home_espn_team_id", "away_espn_team_id")
    )
    unresolved = xwalk._match_by_schedule(team_only, schedule)
    assert unresolved["espn_game_id"].null_count() == 2
    assert unresolved["match_method"].null_count() == 2

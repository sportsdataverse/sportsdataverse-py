# tests/hockeytech/test_crosswalk.py
"""``hockey_player_crosswalk`` on two seasons of real AHL, ECHL and NHL records.

The players, ids, spellings and counts are the feeds'. The birth dates are not: each was replaced by a random one, the
same everywhere for one player, so two dates still differ in the part they really differed in (the fixture's README).
"""

import datetime as dt

import polars as pl
import pytest

from sportsdataverse.hockeytech import _crosswalk as cw
from sportsdataverse.hockeytech import hockey_league_overlap, hockey_player_crosswalk
from tests.conftest import load_fixture

RECORDS = load_fixture("hockeytech/crosswalk", "ahl_echl_nhl_2025_2026")
#: AHL and ECHL season ids of 2024-25 and 2025-26, from their season lists.
SEASONS = {"86": "ahl_2025", "90": "ahl_2026", "70": "echl_2025", "73": "echl_2026"}


@pytest.fixture
def feeds(monkeypatch):
    asked = []

    def hockeytech(league, feed, view, params=None):
        asked.append((league, view, (params or {}).get("season_id")))
        if view == "seasons":
            return load_fixture("hockeytech", f"{league}_seasons")
        assert (feed, params["type"]) == ("modulekit", "topscorers")
        return RECORDS[SEASONS[str(params["season_id"])]]

    def nhl(url, params=None, **_):
        kind = "goalie" if "/goalie/" in url else "skater"
        season = params["cayenneExp"].split("seasonId<=")[1][4:8]
        asked.append(("nhl", kind, season))
        return RECORDS[f"nhl_{kind}_{season}"]

    monkeypatch.setattr(cw._client, "hockeytech_api", hockeytech)
    monkeypatch.setattr("sportsdataverse.nhl.nhl_stats_rest._get", nhl)
    return asked


@pytest.fixture
def crosswalk(feeds):
    return hockey_player_crosswalk([2025, 2026], leagues=["nhl", "ahl", "echl"])


def ids_of(crosswalk: pl.DataFrame, league: str, player_id: int) -> set[str]:
    return set(crosswalk.filter(league=league, player_id=player_id)["hockey_id"])


def test_one_row_per_league_season_and_player_and_one_request_a_season(crosswalk, feeds):
    assert crosswalk.schema == pl.Schema(cw._SCHEMA)
    assert crosswalk.height == 63
    assert crosswalk.select("league", "season", "player_id").is_unique().all()
    assert feeds.count(("ahl", "statviewtype", 90)) == 1
    assert len(feeds) == 10  # two season lists, four league seasons, the skaters and the goalies of two NHL seasons


def test_one_row_for_a_season_the_feed_lists_as_two(feeds, monkeypatch):
    """The BCHL's 2023-24 is two seasons in its feed. Here the AHL's list names 2025-26 twice."""
    twice = pl.DataFrame(
        {"season_id": [90, 90], "season_name": ["2025-26 BC Regular Season", "2025-26 AB Regular Season"]}
    )
    listed = twice.with_columns(season_yr=pl.lit(2026, pl.Int64), game_type_label=pl.lit("regular"))
    once = cw.read_players([2026], ["ahl"])
    monkeypatch.setattr(cw, "parse_seasons", lambda _: listed)
    both = cw.read_players([2026], ["ahl"])
    assert both["player_id"].to_list() == once["player_id"].to_list()
    assert both["games"].to_list() == [2 * games for games in once["games"]]


def test_counts_a_feed_does_not_give_stay_empty(crosswalk):
    goalies = crosswalk.filter(league="nhl", position="G")
    assert goalies.height == 7 and goalies["goals"].null_count() == 7 and goalies["games"].null_count() == 0


def test_no_birth_date_comes_out(crosswalk):
    """Many of these players are minors: neither a column nor a value may hold one."""
    assert not [c for c in crosswalk.columns if "birth" in c or "age" in c or "born" in c]
    assert not [c for c, t in crosswalk.schema.items() if t in (pl.Date, pl.Datetime)]
    dates = {p.get("birthdate") or p.get("birthDate") for v in RECORDS.values() for p in _people(v)}
    assert dates and not dates & {str(v) for row in crosswalk.rows() for v in row}


def _people(answer: dict) -> list[dict]:
    return answer.get("data") or answer["SiteKit"]["Statviewtype"]


@pytest.mark.parametrize(
    ("step", "ahl", "echl"),
    [
        ("name and birth date", 10000, 10071),  # Thomas Milic
        ("first name differs", 10940, 10816),  # Michael and Mike Koster
        ("first name differs", 10146, 10442),  # Joe and Joseph Arntsen
        ("birth date differs", 10102, 10564),  # Ethan Haider: day and month swapped
        ("birth date differs", 10095, 10601),  # Luke Grainger: another month
        ("birth date differs", 10061, 10590),  # Ryan Siedem: another day
    ],
)
def test_each_step_joins_the_two_ids_of_one_player(crosswalk, step, ahl, echl):
    assert ids_of(crosswalk, "ahl", ahl) == ids_of(crosswalk, "echl", echl)
    steps = crosswalk.filter(pl.col("player_id").is_in([ahl, echl]) & pl.col("league").is_in(["ahl", "echl"]))
    assert step in set(steps["matched_on"])


def test_letters_without_an_accent_fold_too(crosswalk):
    assert ids_of(crosswalk, "ahl", 7760) == {"nhl:8480007"}  # Jonas Røndbjerg, "Rondbjerg" in the NHL
    assert ids_of(crosswalk, "ahl", 7785) == {"nhl:8481544"}  # Mads Søgaard


def test_the_nhl_id_names_a_player_who_has_one(crosswalk):
    rows = crosswalk.filter(hockey_id="nhl:8483114")
    assert set(rows["league"]) == {"nhl", "ahl", "echl"} and set(rows["leagues"]) == {3}
    assert (
        crosswalk.filter(league="nhl")
        .select((pl.col("hockey_id") == "nhl:" + pl.col("player_id").cast(pl.String)).all())
        .item()
    )


def test_people_who_only_look_alike_stay_apart(crosswalk):
    assert ids_of(crosswalk, "ahl", 9644) != ids_of(crosswalk, "ahl", 9640)  # the Krygier twins, Cole and Christian
    assert ids_of(crosswalk, "ahl", 10776) != ids_of(crosswalk, "echl", 11016)  # Ethan Leyh: shoots left, and right
    assert ids_of(crosswalk, "ahl", 10547) != ids_of(crosswalk, "echl", 11105)  # Carter Wilkie: another date altogether


def test_a_junior_of_26_has_no_birth_date(feeds):
    rows = cw.read_players([2026], ["ahl"]).filter(player_id=10000)
    assert cw._players(rows)[0].born is not None
    assert cw._players(rows.with_columns(league=pl.lit("ojhl")))[0].born is None


def test_two_ids_in_one_season_of_one_league_are_two_people_unless_name_and_date_agree(feeds):
    rows = cw.read_players([2026], ["ahl", "echl"]).filter(pl.col("player_id").is_in([10940, 10816]))
    assert cw.match_players(rows)["hockey_id"].n_unique() == 1
    assert cw.match_players(rows.with_columns(league=pl.lit("ahl")))["hockey_id"].n_unique() == 2


def test_overlap_counts_people(crosswalk):
    """Against the same counts made with sets."""
    seasons = {
        league: {(h, s) for h, s in crosswalk.filter(league=league).select("hockey_id", "season").iter_rows()}
        for league in ("ahl", "echl", "nhl")
    }
    overlap = hockey_league_overlap(crosswalk)
    assert overlap.height == 3
    for row in overlap.iter_rows(named=True):
        a, b = seasons[row["league_a"]], seasons[row["league_b"]]
        together, up, down = a & b, {h for h, s in a if (h, s + 1) in b}, {h for h, s in b if (h, s + 1) in a}
        assert row["players"] == len({h for h, _ in a} & {h for h, _ in b})
        assert row["same_season"] == len({h for h, _ in together})
        assert (row["a_then_b"], row["b_then_a"]) == (len(up), len(down))
        assert row["linked"] == len({h for h, _ in together} | up | down)


def test_overlap_leaves_out_short_seasons(crosswalk):
    ahl_nhl = hockey_league_overlap(crosswalk, min_games=10).filter(league_a="ahl", league_b="nhl")
    assert ahl_nhl["players"].item() == 2  # Røndbjerg's 13 NHL games and Fisker Mølgaard's 13


def test_pandas_out_keeps_whole_numbers(feeds):
    crosswalk = hockey_player_crosswalk(2026, leagues=["ahl"], return_as_pandas=True)
    assert str(crosswalk["player_id"].dtype) == "int64" and len(crosswalk) == 16


def test_what_it_refuses(feeds):
    with pytest.raises(ValueError, match="unknown league khl"):
        hockey_player_crosswalk(2026, leagues=["khl"])
    with pytest.raises(ValueError, match="at least one season"):
        hockey_player_crosswalk([])
    assert feeds == []


@pytest.mark.parametrize(
    ("text", "day"),
    [("2004-05-13", dt.date(2004, 5, 13)), ("May  3, 2004", dt.date(2004, 5, 3)), ("0000-00-00", None), (None, None)],
)
def test_birth_dates_as_the_feeds_write_them(text, day):
    assert cw._birth_date(text) == day


@pytest.mark.parametrize(
    ("a", "b", "same"),
    [("j f", "jean francois", True), ("mathew", "matt", True), ("cole", "christian", False), ("ty", "tyler", True)],
)
def test_first_names(a, b, same):
    assert cw._same_first(a, b) is same and cw._same_first(b, a) is same


def test_conflicting_seasons_cannot_supply_a_birth_date(feeds):
    players = cw.read_players([2025, 2026], ["ahl", "echl"])
    pair = players.filter(
        ((pl.col("league") == "ahl") & (pl.col("player_id") == 10000))
        | ((pl.col("league") == "echl") & (pl.col("player_id") == 10071))
    )
    assert cw.match_players(pair)["hockey_id"].n_unique() == 1
    # Conflict in an earlier season must not be hidden by the later match.
    conflict = pair.with_columns(
        pl.when((pl.col("league") == "ahl") & (pl.col("season") == 2025))
        .then(pl.col("birth_date").dt.offset_by("1d"))
        .otherwise(pl.col("birth_date"))
        .alias("birth_date")
    )
    for frame in (conflict, conflict.reverse()):
        assert cw.match_players(frame)["hockey_id"].n_unique() == 2
    assert cw._birth_date("03/04/2004") is None

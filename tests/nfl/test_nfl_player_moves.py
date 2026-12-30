"""Real rows of the espn_nfl_transactions and yahoo_nfl_transactions releases, 2026. See the fixture README."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_player_moves import (
    NFL_PLAYER_MOVES_SCHEMA,
    _espn_entry_moves,
    _trade_clubs,
    nfl_player_moves,
)

FIX = Path(__file__).parent / "fixtures" / "player_moves"


@pytest.fixture(scope="module")
def moves() -> pl.DataFrame:
    return nfl_player_moves(**{name: pl.read_parquet(FIX / f"{name}.parquet") for name in ("espn", "yahoo", "players")})


def _of(moves: pl.DataFrame, player: str) -> list[tuple[dt.date, str, int, bool, bool]]:
    return (
        moves.filter(pl.col("player_name").str.starts_with(player))
        .select("transaction_date", "move", "team_id", "in_espn", "in_yahoo")
        .rows()
    )


def test_schema_and_empty_input() -> None:
    empty = nfl_player_moves(espn=pl.DataFrame(), yahoo=pl.DataFrame())
    assert empty.height == 0
    assert dict(empty.schema) == {name: dtype() for name, dtype in NFL_PLAYER_MOVES_SCHEMA.items()}


def test_every_row_is_one_player_and_one_move(moves: pl.DataFrame) -> None:
    assert moves["player_name"].str.contains(",| and ").sum() == 0
    assert (moves["in_espn"] | moves["in_yahoo"]).all()
    assert not moves.select("transaction_date", "team_id", "player_name", "move").is_duplicated().any()
    assert moves["move"].is_in(["other", "staff"]).sum() == 0


def test_espn_reads_the_players_yahoo_names(moves: pl.DataFrame) -> None:
    """Yahoo names each player in a field of its own, so it checks the names read out of ESPN's sentences."""
    october = moves.filter(pl.col("transaction_date").is_between(dt.date(2026, 10, 2), dt.date(2026, 10, 13)))
    told = october.filter(pl.col("in_espn") & (pl.col("move") != "return_window"))
    assert told.height >= 50
    assert told["in_yahoo"].mean() > 0.9
    assert moves["gsis_id"].is_not_null().mean() > 0.97


def test_a_day_entry_with_two_moves_of_one_player(moves: pl.DataFrame) -> None:
    """ "Released WR Bo Melton and signed him to the practice squad.", then up for the game a day later."""
    day = dt.date(2026, 9, 11)
    assert _of(moves, "Bo Melton")[:2] == [
        (day, "released", 9, True, True),
        (day, "signed_practice_squad", 9, True, True),
    ]


@pytest.mark.parametrize(
    ("player", "new", "old", "date"),
    [
        ("DeForest Buckner", 25, 11, dt.date(2026, 10, 27)),  # ESPN has it again on the 28th
        ("Garrett Bradbury", 3, 17, dt.date(2026, 3, 11)),  # agreed on the 6th; ESPN has it backwards
    ],
)
def test_a_trade_is_one_row(moves: pl.DataFrame, player: str, new: int, old: int, date: dt.date) -> None:
    assert moves.filter(pl.col("player_name") == player).select(
        "transaction_date", "move", "team_id", "from_team_id", "in_espn", "in_yahoo"
    ).rows() == [(date, "traded", new, old, True, True)]


def test_a_player_taken_from_another_practice_squad_is_signed(moves: pl.DataFrame) -> None:
    row = moves.filter(pl.col("player_name") == "Joey Aguilar").row(-1, named=True)
    assert row["move"] == "signed_from_practice_squad"  # Yahoo calls it a claim
    assert (row["team_id"], row["from_team_id"]) == (22, 30)
    assert row["in_espn"] and row["in_yahoo"]


def test_the_order_of_the_files_does_not_matter(moves: pl.DataFrame) -> None:
    feeds = {n: pl.read_parquet(FIX / f"{n}.parquet") for n in ("espn", "yahoo", "players")}
    assert nfl_player_moves(**{n: f.sample(fraction=1, shuffle=True, seed=7) for n, f in feeds.items()}).equals(moves)


def test_a_row_with_no_date_is_left_out() -> None:
    feeds = {n: pl.read_parquet(FIX / f"{n}.parquet") for n in ("espn", "yahoo", "players")}
    undated = pl.lit(None).cast(pl.Date)
    blank = {n: feeds[n].with_columns(transaction_date=undated) for n in ("espn", "yahoo")}
    assert nfl_player_moves(espn=blank["espn"], yahoo=blank["yahoo"], players=feeds["players"]).height == 0


@pytest.mark.parametrize(
    ("sentence", "clubs"),
    [
        ("Traded CB Joey Porter Jr. to Dallas in exchange for a 2027 sixth-round pick", (6, 23)),
        ("Acquired DB Joey Porter Jr. from the Steelers in exchange for a 2027 sixth-round pick", (6, 23)),
        ("Traded DE Myles Garrett to Los Angeles for DE Jared Verse", (None, 5)),
        ("Traded DE Myles Garrett to the Los Angeles Chargers for a 2027 first-round pick", (24, 5)),
    ],
)
def test_reads_both_clubs_of_a_trade(sentence: str, clubs: tuple[int | None, int | None]) -> None:
    filed_by = {"Traded CB": 23, "Acquired DB": 6, "Traded DE": 5}[" ".join(sentence.split()[:2])]
    assert _trade_clubs(sentence, filed_by) == clubs


def test_an_elevation_ends_by_itself(moves: pl.DataFrame) -> None:
    assert [m[:3] for m in _of(moves, "Drew Moss")] == [
        (dt.date(2026, 10, 3), "elevated", 10),
        (dt.date(2026, 10, 5), "returned_to_practice_squad", 10),
    ]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Hired Todd Monken as head coach.", []),
        ("Acquired a 2027 sixth-round draft pick from San Francisco 49ers for WR Keenan Allen.", []),
        ("Elevated KhaDarel Hodge from the practice squad.", [("elevated", None, "KhaDarel Hodge")]),
        (
            "Placed QB Dillon Gabriel on injured reserve and TE Joe Royer on the reserve/non-football illness list",
            [("injured_reserve", "QB", "Dillon Gabriel"), ("non_football_injury", "TE", "Joe Royer")],
        ),
        (
            "Reinstated LB Chazz Surratt from injured reserve and placed OT Amari Kight on injured reserve.",
            [("activated", "LB", "Chazz Surratt"), ("injured_reserve", "OT", "Amari Kight")],
        ),
        (
            "Waived WRs Tyler Johnson, Jalen Reagor and Isaiah Neyor. Placed WR Trent Taylor Jr. on the PUP list.",
            [
                ("waived", "WR", "Tyler Johnson"),
                ("waived", "WR", "Jalen Reagor"),
                ("waived", "WR", "Isaiah Neyor"),
                ("physically_unable", "WR", "Trent Taylor Jr."),
            ],
        ),
        (
            "Acquired DE Jermaine Johnson II from the N.Y. Jets in exchange for NT T'Vondre Sweat",
            [("traded", "DE", "Jermaine Johnson II")],
        ),
        (
            "Reverted EDGE Mason Reiger to injured reserve after he cleared waivers.",
            [("reverted", "EDGE", "Mason Reiger")],
        ),
        ("Announced the retirement of WR Trent Taylor.", [("retired", "WR", "Trent Taylor")]),
        ("Waived/injured CB Marlon Jones.", [("waived_injured", "CB", "Marlon Jones")]),
        # sentences the first draft read wrong
        (
            "Activated DE James Pearce Jr. from the suspended list.",
            [("activated", "DE", "James Pearce Jr.")],
        ),
        (
            "Released OLB Za'Darius Smith from the reserve/retired list",
            [("released", "OLB", "Za'Darius Smith")],
        ),
        (
            "Placed G Brian Parker II and CB Ja'Sir Taylor on injured reserve, designated for return",
            [("injured_reserve_return", "G", "Brian Parker II"), ("injured_reserve_return", "CB", "Ja'Sir Taylor")],
        ),
        (
            "Agreed to term with TE Tucker Kraft on a four-year contract extension worth $75M. Elevated WR Bo Melton.",
            [("extended", "TE", "Tucker Kraft"), ("elevated", "WR", "Bo Melton")],
        ),
        ("Placed the franchise tag on WR George Pickens.", [("tendered", "WR", "George Pickens")]),
        ("Placed DE Josh Paschal on waivers.", [("waived", "DE", "Josh Paschal")]),
        (
            "Signed LB Andre Jones Jr. off Buffalo's practice squad.",
            [("signed_from_practice_squad", "LB", "Andre Jones Jr.")],
        ),
        ("Placed LB Henry To'oTo'o on injured reserve.", [("injured_reserve", "LB", "Henry To'oTo'o")]),
        (
            "Elevated Matthew Wright and DB Erick Hallett.",
            [("elevated", None, "Matthew Wright"), ("elevated", "DB", "Erick Hallett")],
        ),
        (
            "Signed Matthew Wright and Erick Hallett to the practice squad.",
            [("signed_practice_squad", None, "Matthew Wright"), ("signed_practice_squad", None, "Erick Hallett")],
        ),
        ("Signed RN Jadarian Price to a contract.", [("signed", None, "Jadarian Price")]),
        ("Hired Ryan Grigson as senior football advisor.", []),
        (
            "Designated RB Jordan Mason to return from injured reserve.",
            [("return_window", "RB", "Jordan Mason")],
        ),
    ],
)
def test_reads_an_espn_sentence(text: str, expected: list[tuple[str, str | None, str]]) -> None:
    assert [move[:3] for move in _espn_entry_moves(text)] == expected


def _espn_rows(*entries: tuple[dt.date, int, str]) -> pl.DataFrame:
    rows = [
        {"transaction_date": day, "team_id": club, "description": text, "transaction_key": str(i)}
        for i, (day, club, text) in enumerate(entries)
    ]
    return pl.DataFrame(
        rows, schema=dict.fromkeys(rows[0], pl.String) | {"transaction_date": pl.Date, "team_id": pl.Int64}
    )


def _yahoo_rows(*rows: dict[str, object]) -> pl.DataFrame:
    schema = pl.read_parquet_schema(FIX / "yahoo.parquet")
    return pl.DataFrame(rows, schema={c: schema[c] for c in schema})


def test_two_players_of_one_name_stay_apart() -> None:
    # Arizona signed a tackle and a defensive end named Jonah Williams on March 12, 2026
    day = dt.date(2026, 3, 12)
    espn = _espn_rows((day, 22, "Signed LS Casey Kreiter, OL Matt Pryor, DL Jonah Williams to one-year contracts."))
    yahoo = _yahoo_rows(
        {
            "transaction_date": day,
            "yahoo_team_id": "nfl.t.22",
            "type_name": "re-signed",
            "comment": "The Arizona Cardinals re-signed OL Jonah Williams.",
            "yahoo_player_id": "nfl.p.31843",
            "player_display_name": "Jonah Williams",
            "player_position": "OL",
        }
    )
    people = pl.DataFrame(
        {
            "gsis_id": ["00-0035629", "00-0035944"],
            "display_name": ["Jonah Williams"] * 2,
            "position": ["OT", "DE"],
            "rookie_season": [2019, 2020],
            "last_season": [2025, 2026],
        }
    )
    both = nfl_player_moves(espn=espn, yahoo=yahoo, players=people).filter(player_name="Jonah Williams")
    assert both.select("position", "gsis_id", "yahoo_player_id").rows() == [
        ("OL", "00-0035629", "nfl.p.31843"),
        ("DL", "00-0035944", None),
    ]
    # with one player of that name the units may differ: ESPN's label is wrong
    one = nfl_player_moves(espn=espn, yahoo=yahoo, players=people.head(1)).filter(player_name="Jonah Williams")
    assert one.select("in_espn", "in_yahoo", "gsis_id").rows() == [(True, True, "00-0035629")]


def test_yahoo_gives_the_position_espn_left_out() -> None:
    day = dt.date(2026, 11, 7)
    yahoo = _yahoo_rows(
        {
            "transaction_date": day,
            "yahoo_team_id": "nfl.t.25",
            "type_name": "elevated",
            "comment": "The San Francisco 49ers elevated WR KhaDarel Hodge from the practice squad.",
            "player_display_name": "KhaDarel Hodge",
            "player_position": "WR",
        }
    )
    told = nfl_player_moves(
        espn=_espn_rows((day, 25, "Elevated KhaDarel Hodge from the practice squad")),
        yahoo=yahoo,
        players=pl.read_parquet(FIX / "players.parquet").head(0),
    )
    assert told.select("position", "in_espn", "in_yahoo").rows() == [("WR", True, True)]


def test_a_player_signed_again_after_his_release_has_two_signings() -> None:
    signed, let_go = "Signed WR Bo Melton to the practice squad.", "Released WR Bo Melton."
    first = dt.date(2026, 10, 1)
    entries = [(first, 9, signed), (first + dt.timedelta(1), 9, let_go), (first + dt.timedelta(2), 9, signed)]
    nobody = pl.read_parquet(FIX / "players.parquet").head(0)
    yahoo = _yahoo_rows().head(0)
    told = nfl_player_moves(espn=_espn_rows(*entries), yahoo=yahoo, players=nobody)
    assert told["move"].to_list() == ["signed_practice_squad", "released", "signed_practice_squad"]
    # an entry that only comes again is still one move
    again = nfl_player_moves(
        espn=_espn_rows(entries[0], (first + dt.timedelta(1), 9, signed)), yahoo=yahoo, players=nobody
    )
    assert again.height == 1


def test_a_trade_only_the_old_club_filed_keeps_the_new_club_open() -> None:
    row = {
        "transaction_date": dt.date(2026, 10, 1),
        "yahoo_team_id": "nfl.t.5",
        "yahoo_team_from_id": "nfl.t.5",
        "type_name": "traded",
        "comment": "The Cleveland Browns traded DE Myles Garrett.",
        "player_display_name": "Myles Garrett",
        "player_position": "DE",
    }
    nobody = pl.read_parquet(FIX / "players.parquet").head(0)
    espn = pl.read_parquet(FIX / "espn.parquet").head(0)
    for to, clubs in ((None, (None, 5)), ("nfl.t.14", (14, 5))):
        yahoo = _yahoo_rows({**row, "yahoo_team_to_id": to})
        told = nfl_player_moves(espn=espn, yahoo=yahoo, players=nobody)
        assert told.select("team_id", "from_team_id").row(0) == clubs

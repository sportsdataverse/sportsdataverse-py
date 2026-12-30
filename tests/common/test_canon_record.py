"""The shared play-by-play record: its schema, vocabulary, checks, and parquet files."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.canon_adapt_retrosheet import retrosheet_map, retrosheet_record
from sportsdataverse._common.canon_record import (
    GameRecord,
    concat_records,
    make_record,
    read_record,
    record_problems,
    validate_record,
    write_record,
)
from sportsdataverse._common.canon_schema import SPORTS, tables
from sportsdataverse._common.canon_vocab import UNMAPPED, canonical_vocab, event_type, source_values, sources
from sportsdataverse.cfb.cfb_play_types import PLAY_TYPE_CANONICAL

MODULES = ("canon_schema", "canon_vocab", "canon_record", "canon_render_espn_summary", "canon_adapt_espn_football")


@pytest.mark.parametrize("module", MODULES)
def test_each_module_imports_on_its_own(module: str) -> None:
    code = f"import sportsdataverse._common.{module}"
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize("sport", SPORTS)
def test_every_table_has_a_unique_key_of_its_own_columns(sport: str) -> None:
    for name, table in tables(sport).items():
        assert set(table.key) <= set(table.columns), name
        assert "game_key" in table.columns, name


def test_an_empty_record_has_every_table_with_its_schema() -> None:
    record = make_record("football", {})
    assert record_problems(record) == []
    for name, table in tables("football").items():
        assert dict(record[name].schema) == dict(table.columns)


def test_a_table_or_column_the_sport_lacks_raises() -> None:
    with pytest.raises(ValueError, match="no table"):
        make_record("football", {"baseball_pitches": []})
    with pytest.raises(ValueError):
        make_record("football", {"games": [{"game_key": "1", "innings": 9}]})


def test_sources_have_distinct_bits() -> None:
    bits = [row["bit"] for row in sources().values()]
    assert len(bits) == len(set(bits))


def test_every_mapped_espn_type_is_in_the_vocabulary() -> None:
    families = canonical_vocab("football")["families"]
    columns = tables("football")["football_plays"].columns
    for field in ("type.text", "pointAfterAttempt.id", "touchdown.points"):
        for value in source_values("football", "espn", field):
            kind = event_type("football", "espn", field, value)
            known = families[kind.family][kind.type]
            assert kind.subtype is None or kind.subtype in known["subtypes"], value
            assert kind.outcome is None or kind.outcome in known["outcomes"], value
            assert set(kind.facts) <= set(columns), value


def test_the_map_covers_every_college_play_type_the_package_knows() -> None:
    assert set(PLAY_TYPE_CANONICAL) - set(source_values("football", "espn", "type.text")) == set()


def test_a_value_with_no_row_is_unmapped() -> None:
    assert event_type("football", "espn", "type.text", "Fumblerooski") is UNMAPPED
    assert event_type("football", "espn", "type.text", None) is UNMAPPED


def test_retrosheets_games_fit_the_baseball_record() -> None:
    """Five games, 1908 to 2021."""
    parsed = Path(__file__).parents[1] / "fixtures" / "mlb_retrosheet" / "parsed"
    given = retrosheet_record(pl.read_parquet(parsed / "plays.parquet"), pl.read_parquet(parsed / "games.parquet"))
    record = make_record("baseball", given)
    assert all(record[name].height == given[name].height for name in given)
    assert record_problems(record) == []


def test_every_retrosheet_rule_is_in_the_vocabulary() -> None:
    families = canonical_vocab("baseball")["families"]
    for rule in retrosheet_map()["event_rules"]:
        known = families[rule["family"]][rule["type"]]
        assert rule.get("outcome") is None or rule["outcome"] in known["outcomes"], rule


def _small(**changes: object) -> GameRecord:
    """Two linked events of ESPN game 401767509: a touchdown pass and its extra point."""
    event = {
        "game_key": "401767509",
        "event_key": "a",
        "event_seq": 1,
        "event_family": "scrimmage",
        "event_type": "pass",
        "outcome": "complete",
    }
    kick = {
        **event,
        "event_key": "a.7",
        "event_seq": 2,
        "event_family": "try",
        "event_type": "extra_point",
        "outcome": "good",
        "parent_event_key": "a",
        "link_type": "try_after",
    }
    game = {"game_key": "401767509", "league": "cfb", "season": 2025}
    return make_record("football", {"games": [game], "events": [event, {**kick, **changes}]})


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"event_key": "a"}, "share a key"),
        ({"event_key": None}, "have no event_key"),
        ({"team_key": "52.0"}, "built from a float"),
        ({"team_key": "52.00"}, "built from a float"),
        ({"game_key": "1"}, "are not in games"),
        ({"parent_event_key": "b"}, "are not in events"),
        ({"link_type": None}, "without a link type"),
        ({"event_seq": 3}, "does not run 1 to n"),
        ({"event_type": "onside"}, "no type try.onside"),
        ({"event_subtype": "dash"}, "no subtype dash"),
        ({"outcome": "sacked"}, "no outcome sacked"),
    ],
)
def test_each_broken_rule_is_named(changes: dict[str, object], message: str) -> None:
    assert record_problems(_small()) == []
    broken = _small(**changes)
    assert any(message in line for line in record_problems(broken)), record_problems(broken)
    with pytest.raises(ValueError, match="not a valid record"):
        validate_record(broken)


def test_a_role_outside_the_type_and_a_changed_schema_are_named() -> None:
    record = _small()
    role = {"game_key": "401767509", "event_key": "a", "slot": 1, "role": "umpire"}
    people = make_record("football", {"event_participants": [role]})["event_participants"]
    assert any(
        "no role umpire" in line
        for line in record_problems(GameRecord("football", {**record.tables, "event_participants": people}))
    )
    retyped = record["events"].with_columns(pl.col("event_seq").cast(pl.Float64))
    assert "columns differ" in record_problems(GameRecord("football", {**record.tables, "events": retyped}))[0]


def test_records_stack_and_come_back_from_parquet(tmp_path) -> None:
    one = _small()
    two = GameRecord(
        "football",
        {
            name: frame.with_columns(
                pl.col("game_key", "^(parent_)?event_key$").str.replace_many({"401767509": "401767510", "a": "b"})
            )
            for name, frame in one.tables.items()
        },
    )
    both = concat_records([one, two])
    assert record_problems(both) == []
    write_record(both, tmp_path)
    back = read_record("football", tmp_path, "cfb", 2025)
    assert all(back[name].equals(both[name]) for name in both.tables)
    with pytest.raises(ValueError, match="one sport"):
        concat_records([])


def test_a_game_without_a_season_is_not_dropped_on_the_way_to_a_file(tmp_path: Path) -> None:
    record = make_record("football", {"games": [{"game_key": "1", "league": "cfb"}]})
    with pytest.raises(ValueError, match="without a league or a season"):
        write_record(record, tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_editing_returned_vocabularies_does_not_change_the_packaged_rules():
    source = sources()
    expected_bit = source["espn"]["bit"]
    source["espn"].pop("bit")
    assert sources()["espn"]["bit"] == expected_bit

    vocab = canonical_vocab("baseball")
    vocab["families"].clear()
    assert canonical_vocab("baseball")["families"]

    mapped = source_values("football", "espn", "type.text")
    mapped["Sack"].clear()
    assert source_values("football", "espn", "type.text")["Sack"]["outcome"] == "sacked"
    name = next(value for value, row in mapped.items() if row.get("facts"))
    event_type("football", "espn", "type.text", name).facts.clear()
    assert event_type("football", "espn", "type.text", name).facts == mapped[name]["facts"]

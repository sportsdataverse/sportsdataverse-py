"""Tests for NBA enhanced PBP engine."""

import json
import pathlib
from typing import Any

import polars as pl
import pytest
from sportsdataverse.nba import nba_pbp_constants as C


def test_constants_shape():
    """Verify constants module shape and basic functionality."""
    assert C.ACTION_TYPE_EVENT["Substitution"] == "substitution"
    assert C.ACTION_TYPE_EVENT["Made Shot"] == "made_shot"
    assert "is_substitution" in C.EVENT_FLAG_COLUMNS
    assert C.ENHANCED_PBP_SCHEMA["game_id"] == pl.Utf8
    assert C.ENHANCED_PBP_SCHEMA["person_id"] == pl.Int64
    assert C.LINEUPS_SCHEMA["home_player_1"] == pl.Int64
    df = pl.DataFrame({"clock": ["PT08M24.00S", "PT12M00.00S"]})
    secs = df.select(C.iso_clock_to_seconds(pl.col("clock")).alias("s"))["s"].to_list()
    assert abs(secs[0] - 504.0) < 1e-6 and abs(secs[1] - 720.0) < 1e-6


def _payload() -> dict:
    """Load fixture payload."""
    fx = pathlib.Path("tests/fixtures/nba_engine/0022200001")
    return json.loads((fx / "playbyplayv3.json").read_text())


def test_provider_envelope_and_last_attempt_evidence(monkeypatch):
    from sportsdataverse.nba import nba_stats
    from sportsdataverse.nba.nba_enhanced_pbp import (
        _attempt_order_fits,
        _fetch_pbp,
        _ft_result,
        _last_attempt_fits,
        enhanced_pbp_from_payload,
    )

    payload = _payload()
    game_id = payload["game"]["gameId"]
    monkeypatch.setattr(nba_stats, "nba_stats_playbyplayv3", lambda **_: payload)
    df = enhanced_pbp_from_payload(_fetch_pbp(game_id)).sort("order_index").with_columns(_ft_result())
    positions = {action["actionId"]: i for i, action in enumerate(payload["game"]["actions"])}

    def sequence(first, last):
        rows = df.filter(pl.col("action_id").is_between(first, last)).to_dicts()
        for row in rows:
            row["payload_position"] = positions[row["action_id"]]
        return rows

    # House missed before Griffin's rebound.
    miss = sequence(141, 142)
    assert [row["event_type"] for row in miss] == ["free_throw", "rebound"]
    assert _last_attempt_fits(miss[:1], miss[:1]) is None
    assert _last_attempt_fits(miss, miss[:1]) is True

    # After Smart's make neither Horford's foul nor the sub establishes live play.
    make = sequence(304, 307)
    assert [row["event_type"] for row in make] == ["free_throw", "foul", "substitution", "made_shot"]
    assert _last_attempt_fits(make[:3], make[:1]) is None
    assert _last_attempt_fits(make, make[:1]) is True
    assert _attempt_order_fits(miss, miss[:1])
    assert not _attempt_order_fits(make[:3], make[:1])
    assert _attempt_order_fits(make, make[:1])

    actions = payload["game"].pop("actions")
    assert enhanced_pbp_from_payload(_fetch_pbp(game_id)).is_empty()
    payload["game"]["actions"] = actions[0]
    with pytest.raises(TypeError, match="actions"):
        _fetch_pbp(game_id)


def test_ingest_normalizes_v3():
    """Test enhanced_pbp_from_payload ingests and normalizes v3 actions."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_payload())
    assert df.schema["game_id"] == pl.Utf8 and df.schema["person_id"] == pl.Int64
    assert df["game_id"][0] == "0022200001"
    row = df.filter(pl.col("clock") == "PT08M24.00S").head(1)
    assert abs(row["seconds_remaining"][0] - 504.0) < 1e-6
    assert df.height == 468


FX = pathlib.Path("tests/fixtures/nba_engine/0022200001")


def test_event_flags_and_order_match_fixture():
    """Event type, is_substitution, and order_index must exactly match the committed fixture."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    exp = pl.read_parquet(FX / "enhanced_pbp_expected.parquet")
    df = enhanced_pbp_from_payload(_payload())
    got = df.select(["action_number", "event_type", "is_substitution", "order_index"]).sort("order_index")
    e = exp.select(["action_number", "event_type", "is_substitution", "order_index"]).sort("order_index")
    assert got.equals(e)
    assert df.filter(pl.col("event_type") == "substitution").height == 44
    assert df["order_index"].n_unique() == df.height


# ---------------------------------------------------------------------------
# Offline tests for the public nba_enhanced_pbp() fetcher (Task 6)
# ---------------------------------------------------------------------------


def test_nba_enhanced_pbp_offline(monkeypatch) -> None:
    """nba_enhanced_pbp() with monkeypatched _fetch_pbp returns the same frame as the pure function."""
    import sportsdataverse.nba.nba_enhanced_pbp as mod
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload, nba_enhanced_pbp

    fixture_payload = _payload()
    monkeypatch.setattr(mod, "_fetch_pbp", lambda game_id, league_id="00": fixture_payload)

    df = nba_enhanced_pbp("0022200001")
    expected = enhanced_pbp_from_payload(fixture_payload)

    assert isinstance(df, pl.DataFrame)
    assert df.height > 0
    assert df.equals(expected), "nba_enhanced_pbp() must return the same frame as enhanced_pbp_from_payload()"
    # home_player_* columns are not part of enhanced_pbp — verify the key schema fields
    assert "home_player_1" not in df.columns
    assert df.schema["game_id"] == pl.Utf8
    assert df.schema["person_id"] == pl.Int64


def test_nba_enhanced_pbp_return_as_pandas(monkeypatch) -> None:
    """nba_enhanced_pbp(return_as_pandas=True) returns a pandas DataFrame."""
    import pandas as pd

    import sportsdataverse.nba.nba_enhanced_pbp as mod
    from sportsdataverse.nba.nba_enhanced_pbp import nba_enhanced_pbp

    fixture_payload = _payload()
    monkeypatch.setattr(mod, "_fetch_pbp", lambda game_id, league_id="00": fixture_payload)

    df_pd = nba_enhanced_pbp("0022200001", return_as_pandas=True)
    assert isinstance(df_pd, pd.DataFrame)
    assert len(df_pd) > 0
    assert "game_id" in df_pd.columns


def _enhanced(game_id: str) -> pl.DataFrame:
    import json

    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    return enhanced_pbp_from_payload(
        json.loads((pathlib.Path("tests/fixtures/nba_engine") / game_id / "playbyplayv3.json").read_text())
    )


def test_order_follows_action_id_not_action_number() -> None:
    """0022500584: ``action_number`` puts Curry's and-one FT ahead of his layup and a replay row after a FT."""
    df = _enhanced("0022500584").sort("order_index")
    tick = df.filter((pl.col("period") == 1) & (pl.col("clock") == "PT05M42.00S"))
    assert tick["action_id"].to_list() == [56, 57, 58, 59, 60]  # layup, foul, sub, sub, FT 1 of 1
    home = df["score_home"].cast(pl.Int64, strict=False).forward_fill().fill_null(0)
    away = df["score_away"].cast(pl.Int64, strict=False).forward_fill().fill_null(0)
    assert (home.diff().drop_nulls() >= 0).all() and (away.diff().drop_nulls() >= 0).all()  # no dip


def test_sub_before_last_ft_moves_subs_typed_between_the_free_throws() -> None:
    """0022100001 1st 5:13: four subs typed between FT 1 of 2 and FT 2 of 2 stay before FT 2 of 2."""
    df = _enhanced("0022100001").sort("order_index")
    tick = df.filter((pl.col("period") == 1) & (pl.col("clock") == "PT05M13.00S"))
    assert tick.select("action_id", "order_repair").rows() == [
        (69, None),
        (70, None),
        (72, "sub_before_last_ft"),
        (73, "sub_before_last_ft"),
        (74, "sub_before_last_ft"),
        (75, "sub_before_last_ft"),
        (71, None),
    ]
    assert df["order_repair"].drop_nulls().unique().to_list() == ["sub_before_last_ft"]
    assert _enhanced("0022200001")["order_repair"].null_count() == 468  # no sub typed inside a trip


def _sub_with_unknown_ids() -> dict[str, Any]:
    """0022100001 1st 5:13 with ``personId`` null on both free throws (70, 71) and on ``SUB: Hill FOR Allen`` (72)."""
    payload = _game_payload("0022100001")
    for a in payload["game"]["actions"]:
        if a["actionId"] in (70, 71, 72):
            a["personId"] = None
    return payload


def test_sub_before_last_ft_does_not_take_an_unknown_id_for_the_shooter() -> None:
    """A sub and a shooter that both lack a ``person_id`` are not one player: the sub still moves before FT 2 of 2."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    row = {r["action_id"]: r for r in enhanced_pbp_from_payload(_sub_with_unknown_ids()).to_dicts()}
    assert row[72]["order_repair"] == "sub_before_last_ft"
    assert row[72]["order_index"] < row[71]["order_index"]


#: A sub its outgoing player still acted after at the same clock: game -> (period, clock, sub's action_id, the
#: player's own rows that must come first, by action_id, and the repair label the sub carries).
_OWN_SUB_TICKS = {
    "0029600750": (4, "PT11M25.00S", 321, [322], "own_sub_after_own_events"),  # Abdur-Rahim's FT 2 of 2
    "0021000075": (4, "PT08M51.00S", 347, [349], "own_sub_after_own_events"),  # James's bad-pass turnover
    "0030500001": (1, "PT03M38.00S", 92, [87, 89, 91], None),  # O'Neal's own FTs: sub_before_last_ft skips it
}


@pytest.mark.parametrize("game_id", sorted(_OWN_SUB_TICKS))
def test_a_players_own_sub_comes_after_his_own_rows_at_that_clock(game_id: str) -> None:
    """``SUB: X FOR Y`` sorts after Y's own shots, free throws, rebounds and turnovers at its clock.

    ``action_id`` lists the sub first in 0029600750 and 0021000075 (``own_sub_after_own_events`` moves it), and
    in 0030500001 ``sub_before_last_ft`` used to put O'Neal's own sub before his last free throw.
    """
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    period, clock, sub_id, own_ids, label = _OWN_SUB_TICKS[game_id]
    df = enhanced_pbp_from_payload(_gz_payload(game_id)).sort("order_index")
    tick = df.filter((pl.col("period") == period) & (pl.col("clock") == clock))
    at = {r["action_id"]: r for r in tick.to_dicts()}
    sub = at[sub_id]
    assert sub["is_substitution"]
    assert all(at[a]["person_id"] == sub["person_id"] for a in own_ids)
    assert all(at[a]["order_index"] < sub["order_index"] for a in own_ids), (
        tick.select("action_id").to_series().to_list()
    )
    assert sub["order_repair"] == label


def _mourning_back_on(back_in: str = "Mourning", out_name: str | None = None) -> dict[str, Any]:
    """0029900528 2nd 5:14 as played: ``SUB: Brown FOR Mourning`` (152), then ``SUB: Mourning FOR Thorpe`` (154)
    puts him back on before his own free throws (155, 156). *back_in* respells him on the re-entry and
    *out_name* on his own sub row."""
    payload = _gz_payload("0029900528")
    acts = {a["actionId"]: a for a in payload["game"]["actions"]}
    acts[154]["description"] = f"SUB: {back_in} FOR Thorpe"
    if out_name is not None:
        acts[152]["playerName"] = out_name
    return payload


_BACK_ON = {
    "mourning_back_on": {},
    "mourning_back_on_by_initial": {"back_in": "A. Mourning"},
    "mourning_back_on_in_ascii": {"out_name": "Mourníng"},
    "mourning_unnamed": {"out_name": ""},  # no name to match: the sub stays too
}


@pytest.mark.parametrize("case", sorted(_BACK_ON))
def test_own_sub_after_own_events_leaves_a_player_who_comes_back_on(case: str) -> None:
    """A tick where the outgoing player also re-enters (another ``SUB: Y FOR ...``) keeps his sub before his own
    free throws, whether the re-entry names him by family name, by initial, or in ASCII for an accented name."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_mourning_back_on(**_BACK_ON[case])).sort("order_index")
    row = {r["action_id"]: r for r in df.to_dicts()}
    assert row[152]["order_index"] < row[155]["order_index"]
    assert row[152]["order_repair"] is None


def _hart_ejection(drop: tuple[int, ...] = (), blank: tuple[int, ...] = ()) -> dict[str, Any]:
    """0012500008 2nd 10:29: Hart's technical (154) and ejection (155), ``SUB: Kolek FOR Hart`` (157), Kolek's jump
    ball (159), then a Hart turnover (160) and Chandler's steal (161), both ``actionNumber`` 220; *drop* removes
    rows and *blank* empties their ``description``, by ``actionId``."""
    payload = _gz_payload("0012500008")
    payload["game"]["actions"] = [a for a in payload["game"]["actions"] if a["actionId"] not in drop]
    for a in payload["game"]["actions"]:
        if a["actionId"] in blank:
            a["description"] = ""
    return payload


def _abdur_rahim_edited(edit: str) -> dict[str, Any]:
    """0029600750 4th 11:25 (``SUB: Reeves FOR Abdur-Rahim`` 321 before his FT 2 of 2, 322) with ``clock`` null on
    both rows (``"null_clock"``) or ``description`` dropped from every action (``"no_descriptions"``)."""
    payload = _gz_payload("0029600750")
    for a in payload["game"]["actions"]:
        if edit == "no_descriptions":
            a.pop("description", None)

        elif a["actionId"] in (321, 322):
            a["clock"] = None
    return payload


_ABDUR_RAHIM_EDITS = ("null_clock", "no_descriptions")


@pytest.mark.parametrize("edit", _ABDUR_RAHIM_EDITS)
def test_own_sub_after_own_events_needs_a_known_clock_and_descriptions(edit: str) -> None:
    """The own-sub move needs a known (period, clock) tick and the payload's descriptions; without them it leaves
    the sub where ``action_id`` lists it."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_abdur_rahim_edited(edit))
    assert "own_sub_after_own_events" not in df["order_repair"].drop_nulls().to_list()


_HART: dict[str, tuple[Any, ...]] = {
    "hart_ejected": ((), None),  # his turnover after the ejection is a scorer's error: the sub stays
    "hart_ejected_kolek_silent": ((159,), None),  # the ejection alone keeps it
    "hart_not_ejected": ((155,), None),  # Kolek's jump ball already puts Kolek on court: the sub stays
    "hart_not_ejected_kolek_silent": ((155, 159), 161),  # moves past the turnover and its steal
    "hart_not_ejected_sub_unread": ((155,), None, (157,)),  # no incoming name to check Kolek's jump ball against
}


@pytest.mark.parametrize("case", sorted(_HART))
def test_own_sub_after_own_events_skips_an_ejection_and_an_incoming_players_row(case: str) -> None:
    """The own-sub move skips a tick where the outgoing player is ejected or the incoming player already has a row
    before the anchor, and otherwise lands after every row sharing the anchor's ``action_number``."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    drop, after, *blank = _HART[case]
    df = enhanced_pbp_from_payload(_hart_ejection(drop, *blank)).sort("order_index")
    row = {r["action_id"]: r for r in df.to_dicts()}
    if after is None:
        assert row[157]["order_repair"] is None
        assert row[157]["order_index"] < row[160]["order_index"]
    else:
        assert row[157]["order_repair"] == "own_sub_after_own_events"
        assert row[after]["order_index"] < row[157]["order_index"]


def _game_payload(game_id: str) -> dict:
    import json

    return json.loads((pathlib.Path("tests/fixtures/nba_engine") / game_id / "playbyplayv3.json").read_text())


def _tick_0513(df: pl.DataFrame) -> pl.DataFrame:
    return df.sort("order_index").filter((pl.col("period") == 1) & (pl.col("clock") == "PT05M13.00S"))


def test_order_falls_back_to_action_number_without_action_id() -> None:
    """A payload with no ``actionId`` keeps the typing order and repairs nothing."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _game_payload("0022100001")
    for a in payload["game"]["actions"]:
        a.pop("actionId", None)
    df = enhanced_pbp_from_payload(payload)
    assert _tick_0513(df)["action_number"].to_list() == [87, 89, 90, 91, 92, 93, 99]
    assert df["order_repair"].null_count() == df.height


def test_order_falls_back_to_action_number_with_one_action_id_missing() -> None:
    """One missing ``actionId`` sends the whole game back to the typing order."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _game_payload("0022100001")
    payload["game"]["actions"][0].pop("actionId")
    df = enhanced_pbp_from_payload(payload)
    assert _tick_0513(df)["action_number"].to_list() == [87, 89, 90, 91, 92, 93, 99]
    assert df["order_repair"].null_count() == df.height


@pytest.mark.parametrize("label", ["Flagrant", "Clear Path", "Technical"])
def test_sub_before_last_ft_covers_labelled_trips(label: str) -> None:
    """A labeled trip ("Free Throw Flagrant 1 of 2", "Free Throw Technical 1 of 2") is a trip like any other."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _game_payload("0022100001")
    for a in payload["game"]["actions"]:
        if a["period"] == 1 and a["clock"] == "PT05M13.00S" and a["actionType"] == "Free Throw":
            a["subType"] = a["subType"].replace("Free Throw ", f"Free Throw {label} ")
    tick = _tick_0513(enhanced_pbp_from_payload(payload))
    assert tick["action_id"].to_list() == [69, 70, 72, 73, 74, 75, 71]
    assert tick["order_repair"].drop_nulls().len() == 4


def test_sub_before_last_ft_splits_two_trips_by_one_shooter() -> None:
    """Two trips by one shooter in one tick are two trips: a sub typed between them stays put.

    Built on the real 0022100001 1st 5:13 tick: an earlier copy of the trip (FT 1 of 2, FT 2 of 2)
    is added for the same shooter, with a sub typed between the copy and the real trip.
    """
    from sportsdataverse.nba.nba_enhanced_pbp import _sub_before_last_ft

    tick = _tick_0513(_enhanced("0022100001")).with_columns(
        pl.int_range(0, 7, dtype=pl.Int64).alias("payload_position"), pl.col("action_id").alias("_order_id")
    )
    fts = tick.filter(pl.col("event_type") == "free_throw")
    earlier = fts.with_columns(
        (pl.col("action_number") - 20).alias("action_number"),
        (pl.col("_order_id") - 20).alias("_order_id"),
        (pl.col("payload_position") + 100).alias("payload_position"),
    )
    between = tick.filter(pl.col("action_number") == 90).with_columns(
        pl.lit(85, pl.Int64).alias("action_number"),
        pl.lit(76, pl.Int64).alias("_order_id"),
        pl.lit(200, pl.Int64).alias("payload_position"),
    )
    frame = pl.concat([earlier, between, tick.select(earlier.columns)], how="vertical_relaxed")
    moves = _sub_before_last_ft(frame)
    assert 200 not in moves  # it sits between the two trips, not inside one
    moved = tick.filter(pl.col("event_type") == "substitution")["payload_position"].to_list()
    assert moves == dict.fromkeys(moved, 71)  # the real trip's subs still anchor on its FT 2 of 2


def test_sub_before_last_ft_claimed_by_two_trips_goes_before_the_earlier() -> None:
    """A sub inside two shooters' trips anchors on the trip whose last FT comes first.

    Built on the real 0022100001 1st 5:13 tick: a second shooter's trip is added, typed around the
    same subs (actionNumber 88 and 98) and placed earlier (actionId 67 and 68), so both trips claim
    the four subs. They go before actionId 68, not the real trip's 71, whichever trip is seen first.
    """
    from sportsdataverse.nba.nba_enhanced_pbp import _sub_before_last_ft

    tick = _tick_0513(_enhanced("0022100001")).with_columns(
        pl.int_range(0, 7, dtype=pl.Int64).alias("payload_position"), pl.col("action_id").alias("_order_id")
    )
    fts = tick.filter(pl.col("event_type") == "free_throw").sort("action_number")
    other = fts.with_columns(
        (pl.col("person_id") + 1).alias("person_id"),
        pl.Series("action_number", [88, 98], dtype=fts.schema["action_number"]),
        pl.Series("_order_id", [67, 68], dtype=pl.Int64),
        pl.Series("payload_position", [300, 301], dtype=pl.Int64),
    )
    moved = tick.filter(pl.col("event_type") == "substitution")["payload_position"].to_list()
    for frame in (
        pl.concat([other, tick.select(other.columns)], how="vertical_relaxed"),
        pl.concat([tick.select(other.columns), other], how="vertical_relaxed"),
    ):
        assert _sub_before_last_ft(frame) == dict.fromkeys(moved, 68)


def _wnba_putback() -> pl.DataFrame:
    import gzip
    import json

    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    path = pathlib.Path("tests/fixtures/nba_engine/1042000304/playbyplayv3.json.gz")
    return enhanced_pbp_from_payload(json.loads(gzip.decompress(path.read_bytes())), league_id="10")


def test_putback_reb_before_make_moves_the_rebound_before_its_putback() -> None:
    """WNBA 1042000304 2nd 3:45: ``action_id`` lists McCoughtry's rebound (148) after her own putback (147)."""
    df = _wnba_putback().sort("order_index")
    tick = df.filter((pl.col("period") == 2) & (pl.col("clock") == "PT03M45.00S"))
    assert tick.select("action_id", "action_number", "action_type", "person_id", "order_repair").rows() == [
        (148, 204, "Rebound", 201881, "putback_reb_before_make"),
        (147, 205, "Made Shot", 201881, None),
    ]
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].to_list() == [148]  # the only row moved
    assert df.height == 370 and df["action_id"].n_unique() == 370  # reordered, never added or dropped


def test_putback_reb_before_make_is_a_no_op_where_both_orders_agree() -> None:
    """0022300001 (1) and 0022500584 (3) carry putbacks whose rebound ``action_id`` already lists first: none moves.

    A regression guard only: the ``action_number`` condition alone keeps these still, so it passes
    without the repair too. The rule's other conditions are pinned by the edited-fixture tests below.
    """
    for game_id in ("0022100001", "0022200001", "0022300001", "0022500584"):
        assert "putback_reb_before_make" not in _enhanced(game_id)["order_repair"].to_list()


def test_putback_reb_before_make_needs_the_rebound_typed_first() -> None:
    """With the rebound's ``actionNumber`` above the shot's, v3's two orders agree and nothing moves."""
    import gzip
    import json

    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    path = pathlib.Path("tests/fixtures/nba_engine/1042000304/playbyplayv3.json.gz")
    payload = json.loads(gzip.decompress(path.read_bytes()))
    for a in payload["game"]["actions"]:
        if a["actionId"] == 148:
            a["actionNumber"] = 9999
    assert enhanced_pbp_from_payload(payload)["order_repair"].null_count() == 370


def _putback_payload() -> dict[str, Any]:
    import gzip
    import json

    path = pathlib.Path("tests/fixtures/nba_engine/1042000304/playbyplayv3.json.gz")
    return json.loads(gzip.decompress(path.read_bytes()))


def _action(payload: dict[str, Any], action_id: int) -> dict[str, Any]:
    return next(a for a in payload["game"]["actions"] if a["actionId"] == action_id)


def _insert_between(payload: dict[str, Any], source_id: int, **fields: Any) -> dict[str, Any]:
    """Copy real action ``source_id`` to the 3:45 tick between the putback (147) and its rebound (148 -> 149)."""
    row = dict(_action(payload, source_id))
    for a in payload["game"]["actions"]:
        if a["actionId"] >= 148:
            a["actionId"] += 1
    row.update(actionId=148, actionNumber=999, period=2, clock="PT03M45.00S", scoreHome="", scoreAway="", **fields)
    payload["game"]["actions"].append(row)
    return payload


def _insert_free_throw(payload: dict[str, Any], *, technical: bool) -> dict[str, Any]:
    """Put McBride's real technical free throw (41) between the putback and its rebound, as a technical or not."""
    kind = "Free Throw Technical" if technical else "Free Throw 1 of 1"
    return _insert_between(payload, 41, subType=kind, description=f"McBride {kind} (3 PTS)")


@pytest.mark.parametrize(
    ("action_id", "field", "value"),
    [
        (148, "personId", 203825),  # a teammate's rebound (McBride) is not the shooter's putback
        (147, "actionType", "Missed Shot"),  # a miss has no putback to sort before
        (148, "clock", "PT03M44.00S"),  # a rebound a tick later is a different play
        (148, "period", 3),  # the same clock in another period is a different play
    ],
)
def test_putback_reb_before_make_needs_shooter_made_shot_and_tick(action_id: int, field: str, value: Any) -> None:
    """Each of the rule's player, made-shot and same-tick conditions alone keeps the rebound still."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _putback_payload()
    _action(payload, action_id)[field] = value
    if value == "Missed Shot":
        _action(payload, action_id)["shotResult"] = "Missed"
    assert enhanced_pbp_from_payload(payload)["order_repair"].null_count() == 370


def test_putback_reb_before_make_a_free_throw_between_is_the_nearest_shot() -> None:
    """A non-technical free throw listed between the putback and the rebound becomes the nearest shot."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_insert_free_throw(_putback_payload(), technical=False))
    assert df.height == 371 and df["order_repair"].null_count() == 371


def test_putback_reb_before_make_a_missed_shot_between_is_the_nearest_shot() -> None:
    """Another player's miss listed between the putback and the rebound is the rebound's shot: nothing moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_insert_between(_putback_payload(), 146))  # McBride's real missed 3
    assert df.height == 371 and df["order_repair"].null_count() == 371


@pytest.mark.parametrize(
    "edits",
    [
        {148: {"actionNumber": None}},
        {147: {"actionNumber": None}},
        {147: {"personId": None}, 148: {"personId": None}},
        {147: {"clock": None}, 148: {"clock": None}},
    ],
)
def test_putback_reb_before_make_never_matches_on_nulls(edits: dict[int, dict[str, Any]]) -> None:
    """A null typing number, player or clock is no evidence of a putback: the frame builds and nothing moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _putback_payload()
    for action_id, fields in edits.items():
        _action(payload, action_id).update(fields)
    df = enhanced_pbp_from_payload(payload)
    assert df.height == 370 and "putback_reb_before_make" not in df["order_repair"].to_list()


def test_putback_reb_before_make_skips_a_technical_free_throw() -> None:
    """A technical free throw is not the putback's shot: the rebound still moves before the putback."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_insert_free_throw(_putback_payload(), technical=True)).sort("order_index")
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].to_list() == [149]
    tick = df.filter((pl.col("period") == 2) & (pl.col("clock") == "PT03M45.00S"))
    assert tick.select("action_id", "order_repair").rows()[:2] == [(149, "putback_reb_before_make"), (147, None)]


def test_sub_before_last_ft_without_sub_type() -> None:
    """A payload without ``subType`` has no trips to repair and still parses."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _game_payload("0022100001")
    for a in payload["game"]["actions"]:
        a.pop("subType", None)
    df = enhanced_pbp_from_payload(payload)
    assert df.height > 0 and df["order_repair"].null_count() == df.height


def _gz_payload(game_id: str) -> dict[str, Any]:
    import gzip

    path = pathlib.Path("tests/fixtures/nba_engine") / game_id / "playbyplayv3.json.gz"
    return json.loads(gzip.decompress(path.read_bytes()))


def _tick(df: pl.DataFrame, period: int, clock: str) -> pl.DataFrame:
    return df.sort("order_index").filter((pl.col("period") == period) & (pl.col("clock") == clock))


def test_replay_at_typed_position_moves_the_replay_before_the_trip_it_was_typed_before() -> None:
    """0021700520 4th 0:14: the replay is typed 642, before McCollum's free throws 643-644, and posts the
    pre-trip score 109-105, but ``action_id`` 481 lists it after them (479-480)."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_gz_payload("0021700520"))
    tick = _tick(df, 4, "PT00M14.00S")
    assert tick.select("action_id", "action_number", "action_type", "score_home", "order_repair").rows() == [
        (476, 638, "Turnover", "", None),
        (477, 638, "", "", None),  # the steal
        (478, 640, "Foul", "", None),
        (481, 642, "Instant Replay", "109", "replay_at_typed_position"),
        (479, 643, "Free Throw", "110", None),
        (480, 644, "Free Throw", "111", None),
    ]
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].to_list() == [481]  # the only row moved
    assert df.height == 492 and df["action_id"].n_unique() == 492


def test_replay_at_typed_position_moves_a_replay_after_the_shot_typed_before_it() -> None:
    """The other side: type the replay after the trip with the post-trip score, list it first, and it moves after."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0021700520")
    for a in payload["game"]["actions"]:
        if a["actionId"] == 481:
            a["actionNumber"] = 645  # entered after both free throws, so it posts the post-trip score
            a["scoreHome"] = "111"
    for a in payload["game"]["actions"]:
        if a["actionId"] in (478, 479, 480, 481):
            a["actionId"] = {478: 479, 479: 480, 480: 481, 481: 478}[a["actionId"]]
    tick = _tick(enhanced_pbp_from_payload(payload), 4, "PT00M14.00S")
    assert tick.select("action_number", "order_repair").rows() == [
        (638, None),
        (638, None),
        (640, None),
        (643, None),
        (644, None),
        (645, "replay_at_typed_position"),
    ]


def test_replay_at_typed_position_is_a_no_op_where_both_orders_agree() -> None:
    """The fixture games whose replays ``action_id`` already lists on their typed side of every shot: none moves."""
    for game_id in ("0022100001", "0022200001", "0022300001"):
        assert "replay_at_typed_position" not in _enhanced(game_id)["order_repair"].to_list()


def test_replay_at_typed_position_follows_the_posted_score_not_the_typing() -> None:
    """0022500584 4th 9:28 and 1:16: each replay is typed on the other side of a shot from where ``action_id``
    lists it, but its posted score matches the ``action_id`` slot (102-93 before Anunoby's free throw; 124-111
    with the re-entered miss scoring nothing), so neither moves."""
    df = _enhanced("0022500584")
    assert "replay_at_typed_position" not in df["order_repair"].to_list()
    tick = _tick(df, 4, "PT09M28.00S")
    assert tick.select("action_id", "action_number").rows() == [
        (368, 544),
        (369, 546),
        (370, 566),
        (371, 548),
        (372, 550),
    ]


@pytest.mark.parametrize(
    "edit",
    [
        {"scoreHome": "", "scoreAway": ""},  # a replay that posts no score is no evidence
        {"scoreHome": "111", "scoreAway": "105"},  # the post-trip score confirms where action_id lists it
        {"actionNumber": 646},  # entered after the trip too: already on its typed side
    ],
)
def test_replay_at_typed_position_needs_a_confirming_score(edit: dict[str, Any]) -> None:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0021700520")
    _action(payload, 481).update(edit)
    assert enhanced_pbp_from_payload(payload)["order_repair"].null_count() == 492


def test_replay_at_typed_position_needs_a_shot_in_the_tick() -> None:
    """With the trip moved to another clock, the replay's tick holds only the foul: nothing to place it against."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0021700520")
    for action_id in (479, 480):
        _action(payload, action_id)["clock"] = "PT00M13.50S"
    assert enhanced_pbp_from_payload(payload)["order_repair"].null_count() == 492


def test_ft_in_typed_order_sorts_a_reversed_trip_as_typed() -> None:
    """0011700010 3rd 0:01.1: ``action_id`` lists Murray's 3 of 3, 2 of 3, 1 of 3 (358-360) and the rebound of the
    missed first (361) backwards; ``action_number`` types them 487-490 in attempt order."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_gz_payload("0011700010"))
    tick = _tick(df, 3, "PT00M01.10S")
    assert tick.select("action_id", "action_number", "sub_type", "order_repair").rows()[:4] == [
        (360, 487, "Free Throw 1 of 3", "ft_in_typed_order"),
        (361, 488, "Normal Rebound", "ft_in_typed_order"),
        (359, 489, "Free Throw 2 of 3", "ft_in_typed_order"),
        (358, 490, "Free Throw 3 of 3", "ft_in_typed_order"),
    ]
    assert tick["action_id"].to_list()[4] == 362  # the sub typed after the trip stays after it


def test_ft_in_typed_order_sorts_two_shooters_technicals_as_typed() -> None:
    """0022400718 4th 0:56: the technical pair typed 712-713 (Mobley, 102-111 and 102-112) is listed 516-517, after
    the pair typed 714-715 (103-112 and 104-112) listed 514-515: the score runs backwards until they sort as typed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_gz_payload("0022400718"))
    fts = _tick(df, 4, "PT00M56.00S").filter(pl.col("action_type") == "Free Throw")
    assert fts.select("action_id", "action_number", "score_home", "score_away", "order_repair").rows() == [
        (516, 712, "102", "111", "ft_in_typed_order"),
        (517, 713, "102", "112", "ft_in_typed_order"),
        (514, 714, "103", "112", "ft_in_typed_order"),
        (515, 715, "104", "112", "ft_in_typed_order"),
    ]
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].sort().to_list() == [514, 515, 516, 517]
    assert df.height == 553 and df["action_id"].n_unique() == 553


def test_ft_in_typed_order_is_a_no_op_where_both_orders_agree() -> None:
    """Every tick's free throws in the fixture games are listed in typed order: no row takes the repair."""
    for game_id in ("0022100001", "0022200001", "0022300001", "0022500584"):
        assert "ft_in_typed_order" not in _enhanced(game_id)["order_repair"].to_list()


def test_ft_in_typed_order_needs_the_trip_listed_out_of_order() -> None:
    """Relist 0011700010's trip in attempt order (1 of 3 first) and nothing moves there."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700010")
    for a in payload["game"]["actions"]:
        if a["actionId"] in (358, 359, 360, 361):
            a["actionId"] = {360: 358, 361: 359, 359: 360, 358: 361}[a["actionId"]]
    df = enhanced_pbp_from_payload(payload)
    assert _tick(df, 3, "PT00M01.10S")["order_repair"].null_count() == 7


@pytest.mark.parametrize(
    "edit",
    [
        {516: {"scoreHome": "", "scoreAway": ""}, 517: {"scoreHome": "", "scoreAway": ""}},  # no score: no evidence
        {516: {"scoreHome": "104", "scoreAway": "113"}, 517: {"scoreHome": "104", "scoreAway": "114"}},  # id order fits
        {514: {"actionType": "Made Shot"}},  # a made shot in the run: an and-one is no evidence of when it was shot
        # 103-112 -> 101-112: the score now falls in typed order too (102-112 then 101-112), as in the corrupt
        # 1996-98 payloads, so neither order is confirmed
        {514: {"scoreHome": "101"}},
    ],
)
def test_ft_in_typed_order_needs_a_confirming_score_and_no_made_shot(edit: dict[int, dict[str, Any]]) -> None:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0022400718")
    for action_id, change in edit.items():
        _action(payload, action_id).update(change)
    assert "ft_in_typed_order" not in enhanced_pbp_from_payload(payload)["order_repair"].to_list()


def _ft_run_with_a_row_typed_inside_it() -> dict[str, Any]:
    """0022400718 4th 0:56 with the free throws retyped 720/722/724/726 (still listed 514-517 out of order) and the
    ejection (``action_id`` 510) typed 721, inside the trip: the run reaches down to id 510, so the technical fouls
    (511-512, typed 708-709) and the sub (513, typed 710) are listed inside it."""
    payload = _gz_payload("0022400718")
    for action_id, number in {514: 724, 515: 726, 516: 720, 517: 722, 510: 721}.items():
        _action(payload, action_id)["actionNumber"] = number
    return payload


def test_ft_in_typed_order_takes_every_row_listed_inside_the_run() -> None:
    """Every row ``action_id`` lists inside the grown run sorts with it, as typed, and is flagged; none is left to
    sort after the run unflagged."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_ft_run_with_a_row_typed_inside_it())
    assert _tick(df, 4, "PT00M56.00S").select("action_id", "action_number", "order_repair").rows() == [
        (507, 703, None),
        (508, 705, None),
        (509, 707, None),
        (511, 708, "ft_in_typed_order"),
        (512, 709, "ft_in_typed_order"),
        (513, 710, "ft_in_typed_order"),
        (516, 720, "ft_in_typed_order"),
        (510, 721, "ft_in_typed_order"),
        (517, 722, "ft_in_typed_order"),
        (514, 724, "ft_in_typed_order"),
        (515, 726, "ft_in_typed_order"),
    ]


@pytest.mark.parametrize(
    "edit",
    [
        {
            "actionType": "Made Shot",
            "subType": "Layup",
            "actionNumber": None,
        },  # a made shot the free throws could jump, typed nowhere
        {"actionNumber": None},  # the free throw itself, untyped
    ],
)
def test_ft_in_typed_order_leaves_a_run_holding_an_untyped_row(edit: dict[str, Any]) -> None:
    """0022400718 4th 0:56 with the free throw ``action_id`` 515 given no ``action_number``: it is listed inside the
    run (514-517), which cannot be placed as typed around it, so nothing moves, although the three typed free throws
    alone (102-111, 102-112, 103-112 as typed; 103-112 first as listed) would confirm a move."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0022400718")
    _action(payload, 515).update(edit)
    df = enhanced_pbp_from_payload(payload)
    assert "ft_in_typed_order" not in df["order_repair"].to_list()
    fts = _tick(df, 4, "PT00M56.00S").filter(pl.col("action_id").is_between(514, 517))
    assert fts["action_id"].to_list() == [514, 515, 516, 517]


def _replay_typed_inside_a_reversed_run() -> dict[str, Any]:
    """The grown run above plus its replay (``action_id`` 509, 102-110) retyped 719, just before the first free throw
    (720), and relisted last in the tick: it must land before that free throw in the run's typed order."""
    payload = _ft_run_with_a_row_typed_inside_it()
    _action(payload, 509).update(actionNumber=719, actionId=10_000)
    return payload


def _ft_trip_with_unknown_shooters() -> dict[str, Any]:
    """0011700007 with Exum's 2nd 9:47 attempts carrying ``personId`` 0: no trip forms there."""
    payload = _gz_payload("0011700007")
    for action_id in (146, 147):
        _action(payload, action_id)["personId"] = 0
    return payload


def _ft_trip_split_into_fragments() -> dict[str, Any]:
    """0011700007 2nd 9:47 as a three-shot trip typed 2, 1, 3 and listed 2, 3, 1: Exum's 146 (typed 186) is the 2 of 3,
    the sub's slot 148 becomes his missed 1 of 3 (typed 187) and his made 147 (typed 188, 40-23) the 3 of 3. The trip
    splits into [2] and [1, 3]; moving [1, 3] alone would give 2, 1, 3."""
    payload = _gz_payload("0011700007")
    _action(payload, 146).update(
        actionNumber=186, subType="Free Throw 2 of 3", description="MISS Exum Free Throw 2 of 3"
    )
    _action(payload, 147).update(
        actionNumber=188, subType="Free Throw 3 of 3", description="Exum Free Throw 3 of 3 (4 PTS)"
    )
    _action(payload, 148).update(
        actionNumber=187,
        actionType="Free Throw",
        subType="Free Throw 1 of 3",
        description="MISS Exum Free Throw 1 of 3",
        personId=203957,
        teamId=1610612762,
    )
    return payload


def _reb_after_a_free_throw_of_unknown_result() -> dict[str, Any]:
    """0029800075 with the last shot before the 4th 7:40 rebound a free throw that reads neither made nor missed."""
    payload = _gz_payload("0029800075")
    _action(payload, 420).update(actionType="Free Throw", subType="Free Throw 2 of 2", description="Free Throw 2 of 2")
    return payload


def _two_trips(*, a_listed_in_order: bool = False) -> dict[str, Any]:
    """0011700007 2nd 9:47 (Exum's real reversed trip, ``actionId`` 145-151) edited into two shooters' trips, each
    listed out of attempt order, whose runs share their rebounds: Exum's (1 of 2 typed 186, 2 of 2 typed 188)
    spans Jerebko's rebound typed 187 and, by ``actionId``, the rebound listed 148; Mitchell's (typed 190, 192)
    spans that rebound (typed 191) and, by ``actionId``, the 149 one. Mitchell misses his 1 of 2 and makes his 2 of 2
    (41-23), and Ellis's miss follows: as listed the missed 1 of 2 comes last with no rebound after it, which the live
    ball rules out, and attempt order fits it. With ``a_listed_in_order`` Exum's trip is listed in attempt order, so
    only Mitchell's is out of it."""
    exum = {"personId": 203957, "teamId": 1610612762}
    mitchell = {"personId": 1628378, "teamId": 1610612762}
    jerebko = {"personId": 201973, "teamId": 1610612762, "actionType": "Rebound", "subType": "Unknown"}
    ft = {"actionType": "Free Throw", "clock": "PT09M47.00S", "period": 2}
    blank = {"scoreHome": "", "scoreAway": ""}
    a1 = {**ft, **exum, **blank, "subType": "Free Throw 1 of 2", "description": "MISS Exum Free Throw 1 of 2"}
    a2 = {**ft, **exum, "subType": "Free Throw 2 of 2", "description": "Exum Free Throw 2 of 2 (4 PTS)"}
    a2 |= {"scoreHome": "40", "scoreAway": "23"}
    payload = _gz_payload("0011700007")
    for action_id, change in {
        145: {**(a1 if a_listed_in_order else a2), "actionNumber": 186 if a_listed_in_order else 188},
        146: {**(a2 if a_listed_in_order else a1), "actionNumber": 188 if a_listed_in_order else 186},
        147: {"actionType": "Foul", "subType": "Personal", "description": "Singh P.FOUL (P2.T2)", "actionNumber": 160}
        | {"personId": 1962937741, "teamId": 15015, **blank},
        148: {**jerebko, **blank, "clock": "PT09M47.00S", "actionNumber": 191},
        149: {**jerebko, **blank, "clock": "PT09M47.00S", "actionNumber": 187},
        150: {**ft, **mitchell, "subType": "Free Throw 2 of 2", "actionNumber": 192}
        | {"description": "Mitchell Free Throw 2 of 2 (1 PTS)", "scoreHome": "41", "scoreAway": "23"},
        151: {**ft, **mitchell, **blank, "subType": "Free Throw 1 of 2", "actionNumber": 190}
        | {"description": "MISS Mitchell Free Throw 1 of 2"},
        # Ellis's 9:18 miss (the row 151 held) moved to 9:16, in place of the Favors rebound of it
        152: {"actionType": "Missed Shot", "subType": "Turnaround Hook Shot", "personId": 1627768, "teamId": 15015}
        | {"description": "MISS Ellis 7' Turnaround Hook Shot"},
    }.items():
        _action(payload, action_id).update(change)
    return payload


def _two_trips_one_in_order() -> dict[str, Any]:
    return _two_trips(a_listed_in_order=True)


#: 0011700042 1st 1:22 with Clark's results swapped: a made 1 of 2 (112, typed 145, the only score, 17-18) and a
#: missed 2 of 2 (111, typed 147) listed before it, then the Pelicans team rebound of that miss (113)
_CLARK_MAKE_THEN_MISS = {
    112: {"description": "Clark Free Throw 1 of 2 (1 PTS)", "scoreHome": "17", "scoreAway": "18"},
    111: {"description": "MISS Clark Free Throw 2 of 2", "actionNumber": 147, "scoreHome": "", "scoreAway": ""},
}


def _clark_trip_with_its_rebound() -> dict[str, Any]:
    """``_CLARK_MAKE_THEN_MISS``: as listed the made 1 of 2 comes last and the team rebound follows it, which the live
    ball rules out; in attempt order (make, miss, the miss's rebound) it fits."""
    payload = _gz_payload("0011700042")
    for action_id, change in _CLARK_MAKE_THEN_MISS.items():
        _action(payload, action_id).update(change)
    return payload


def _clark_trip_with_a_rebound_typed_after_the_make() -> dict[str, Any]:
    """``_clark_trip_with_its_rebound`` with the foul (110) turned into a team rebound typed 146, between the made 1
    of 2 and the missed 2 of 2: the run spans it, and attempt order would put a rebound right after a make."""
    payload = _clark_trip_with_its_rebound()
    _action(payload, 110).update(
        {"actionType": "Rebound", "subType": "Normal Rebound", "description": "Pelicans Rebound"}
        | {"personId": 1610612740, "teamId": 0, "actionNumber": 146}
    )
    return payload


def _exum_trip_with_a_turnover_after_the_miss() -> dict[str, Any]:
    """0011700007 2nd 9:47 with Exum's missed 2 of 2 moved to ``actionId`` 145 (the foul's slot, typed 187) and 146 made
    his turnover typed 189, listed between the miss and his made 1 of 2 (147, typed 186). As listed the made 1 of 2
    comes last and Jerebko's rebound follows it, which the live ball rules out; but in attempt order the missed 2 of
    2 comes last and the turnover follows it, which it rules out too. Neither order fits, so nothing moves."""
    payload = _gz_payload("0011700007")
    miss = dict(_action(payload, 146))
    _action(payload, 145).update({k: v for k, v in miss.items() if k not in ("actionId",)} | {"actionNumber": 187})
    _action(payload, 146).update(
        {"actionType": "Turnover", "subType": "Bad Pass", "description": "Exum Bad Pass Turnover (P1.T3)"}
        | {"actionNumber": 189, "scoreHome": "", "scoreAway": ""}
    )
    return payload


def _exum_trip_with_an_unknown_result() -> dict[str, Any]:
    """0011700007 2nd 9:47 with Exum's 1 of 2 (147, listed last) reading "Exum Free Throw 1 of 2", no MISS and no
    ``(N PTS)`` tally, as 152 NBA release free throws read: the listed last attempt's result is unknown, so the live
    ball cannot say the listed order is wrong. Read as a make, it would: Jerebko's rebound follows it."""
    payload = _gz_payload("0011700007")
    _action(payload, 147)["description"] = "Exum Free Throw 1 of 2"
    return payload


def _exum_trip_with_its_results_swapped() -> dict[str, Any]:
    """0011700007 2nd 9:47 with Exum's results swapped: the 2 of 2 (146) made at 40-23, the 1 of 2 (147) missed."""
    payload = _gz_payload("0011700007")
    _action(payload, 146).update(
        {"description": "Exum Free Throw 2 of 2 (4 PTS)", "scoreHome": "40", "scoreAway": "23"}
    )
    _action(payload, 147).update({"description": "MISS Exum Free Throw 1 of 2", "scoreHome": "", "scoreAway": ""})
    return payload


def _exum_trip_with_a_period_row_after_it() -> dict[str, Any]:
    """``_exum_trip_with_its_results_swapped`` with the substitution after the trip (148) turned into a period row at
    the same tick, before Jerebko's rebound. A period row ends the live-ball read: as listed the missed 1 of 2 comes
    last and no rebound follows it before the period row, and in attempt order the made 2 of 2 comes last and nothing
    follows it, so the trip sorts as typed. Read past the period row, the rebound would follow the listed miss (the
    listed order fits); taken as a ball row, the period row would follow the make inside its tick (a live ball after
    a make)."""
    payload = _exum_trip_with_its_results_swapped()
    _action(payload, 148).update(
        {"actionType": "period", "subType": "end", "description": "End of 2nd Period"}
        | {"personId": 0, "teamId": 0, "scoreHome": "", "scoreAway": ""}
    )
    return payload


#: rows that say nothing of the ball, each in place of the substitution (148) between Exum's trip and the rebound
_NOT_BALL_ROWS = {
    "foul": {"actionType": "Foul", "subType": "Loose Ball", "description": "Jerebko L.B.FOUL (P1.T1)"},
    "timeout": {"actionType": "Timeout", "subType": "Regular", "description": "Jazz Timeout: Regular (Reg.1 Short 0)"},
    "replay": {"actionType": "Instant Replay", "subType": "Challenge", "description": "Instant Replay: Challenge"},
    "violation": {"actionType": "Violation", "subType": "Lane", "description": "Singh Violation:Lane (R.Richardson)"},
    "other": {"actionType": "Ejection", "subType": "Other", "description": "Singh Ejection:Other"},
}


def _exum_trip_with_a_foul_before_the_rebound() -> dict[str, Any]:
    """0011700007 with the substitution after Exum's 2nd 9:47 trip (148) turned into a loose-ball foul."""
    return _exum_trip_with_a_not_ball_row_before_the_rebound("foul")


def _exum_trip_with_a_not_ball_row_before_the_rebound(kind: str) -> dict[str, Any]:
    """0011700007 with the substitution after Exum's 2nd 9:47 trip (148) turned into ``_NOT_BALL_ROWS[kind]``."""
    payload = _gz_payload("0011700007")
    _action(payload, 148).update(_NOT_BALL_ROWS[kind])
    return payload


def _exum_trip_at_the_end_of_a_live_frame() -> dict[str, Any]:
    """``_exum_trip_with_its_results_swapped`` cut after the substitution (148), as a payload captured mid-game ends:
    as listed the missed 1 of 2 comes last and the frame ends before a ball row or the period's end, so the live ball
    cannot be read and the trip stays as listed. Read as no rebound, the listed order would not fit and attempt order
    (the made 2 of 2 last, nothing after it) would."""
    payload = _exum_trip_with_its_results_swapped()
    payload["game"]["actions"] = [a for a in payload["game"]["actions"] if a["actionId"] <= 148]
    return payload


def _exum_trip_of_three_with_an_unknown_2_of_3() -> dict[str, Any]:
    """0011700007 2nd 9:47 as a trip of three: the missed 3 of 3 (146, typed 189), a 2 of 3 (147, typed 187) reading
    "Exum Free Throw 2 of 3", no MISS and no tally, and the made 1 of 3 (148, typed 186, 40-23); the later actions
    move up one ``actionId``. As listed the make comes last and Jerebko's rebound follows it; in attempt order the
    miss comes last and the rebound follows it. Only the 2 of 3, which is not last either way, has no known result,
    and that alone keeps the trip as listed."""
    payload = _gz_payload("0011700007")
    actions = payload["game"]["actions"]
    for a in actions:
        if a["actionId"] >= 147:
            a["actionId"] += 1
    middle = dict(_action(payload, 148)) | {"actionId": 147, "actionNumber": 187, "subType": "Free Throw 2 of 3"}
    middle |= {"description": "Exum Free Throw 2 of 3", "scoreHome": "", "scoreAway": ""}
    _action(payload, 146).update(
        {"subType": "Free Throw 3 of 3", "description": "MISS Exum Free Throw 3 of 3", "actionNumber": 189}
    )
    _action(payload, 148).update({"subType": "Free Throw 1 of 3", "description": "Exum Free Throw 1 of 3 (4 PTS)"})
    actions.insert(actions.index(_action(payload, 146)) + 1, middle)
    return payload


def _exum_trip_of_three_missing_its_3_of_3() -> dict[str, Any]:
    """0011700007 2nd 9:47 relabelled a trip of three whose 3 of 3 is absent: the missed 2 of 3 (146, typed 187)
    listed before the made 1 of 3 (147, typed 186, 40-23). The last attempt present is read, so Jerebko's rebound
    backs attempt order as it does for the pair."""
    payload = _gz_payload("0011700007")
    _action(payload, 146).update({"subType": "Free Throw 2 of 3", "description": "MISS Exum Free Throw 2 of 3"})
    _action(payload, 147).update({"subType": "Free Throw 1 of 3", "description": "Exum Free Throw 1 of 3 (4 PTS)"})
    return payload


def _exum_game_without_score_keys() -> dict[str, Any]:
    """0011700007 with ``scoreHome`` and ``scoreAway`` dropped from every action: with no score column the trip repair
    cannot tell a posted score, so it moves nothing (keys present but blank still count)."""
    payload = _gz_payload("0011700007")
    for a in payload["game"]["actions"]:
        a.pop("scoreHome")
        a.pop("scoreAway")
    return payload


def _exum_game_without_descriptions() -> dict[str, Any]:
    """0011700007 with ``description`` dropped from every action: no free throw has a known result."""
    payload = _gz_payload("0011700007")
    for a in payload["game"]["actions"]:
        a.pop("description")
    return payload


def _exum_trip_at_0_before_a_null_clock_miss() -> dict[str, Any]:
    """``_exum_trip_with_its_results_swapped`` moved, with the foul and the substitution, to the 2nd's 0:00 tick, and
    Jerebko's rebound (149) made a missed shot with a JSON-null clock. The null clock is no tick, so in attempt order
    nothing of the made 2 of 2's tick follows it and the trip sorts as typed; read as 0:00 (the generator's sort), the
    miss would be a live ball after the make in its tick."""
    payload = _exum_trip_with_its_results_swapped()
    for action_id in (145, 146, 147, 148):
        _action(payload, action_id)["clock"] = "PT00M00.00S"
    _action(payload, 149).update(
        {"actionType": "Missed Shot", "subType": "Jump Shot", "description": "MISS Jerebko 3' Jump Shot"}
        | {"clock": None, "shotResult": "Missed"}
    )
    return payload


def _exum_trip_at_the_end_of_the_2nd_without_period_rows() -> dict[str, Any]:
    """``_exum_trip_with_its_results_swapped`` moved, with the foul and the substitution, to the 2nd's 0:00 tick, and
    the 2nd's end row (236), the 3rd's start row (237) and the 3rd's first shot (238) dropped, so the next ball row
    is Gobert's rebound (239) in the 3rd. The next period ends the read as a period row does, so as listed the missed
    1 of 2 comes last with no rebound after it, and the trip sorts as typed."""
    payload = _exum_trip_with_its_results_swapped()
    for action_id in (145, 146, 147, 148):
        _action(payload, action_id)["clock"] = "PT00M00.00S"
    payload["game"]["actions"] = [a for a in payload["game"]["actions"] if a["actionId"] not in (236, 237, 238)]
    return payload


def _exum_trip_before_a_period_row_its_score_places_first() -> dict[str, Any]:
    """``_exum_trip_with_a_period_row_after_it`` with the period row (148, typed 162) posting the pre-trip 39-23: the
    echo pass places it at its typed slot, before the trip, so in the final order the made 2 of 2 comes last and
    Jerebko's rebound follows it. Attempt order no longer fits the live ball there, so the trip stays as listed."""
    payload = _exum_trip_with_a_period_row_after_it()
    _action(payload, 148).update({"scoreHome": "39", "scoreAway": "23"})
    return payload


def _exum_trip_before_a_rebound_its_miss_follows() -> dict[str, Any]:
    """0011700007 2nd 9:47 with the substitution (148) made Jerebko's rebound typed 191 and his rebound (149) a missed
    shot typed 190, both at the trip's tick. ``reb_after_its_miss`` puts the rebound after the miss, so in the final
    order the missed 2 of 2 is followed by a missed shot, not a rebound: attempt order no longer fits the live ball,
    and the trip stays as listed."""
    payload = _gz_payload("0011700007")
    _action(payload, 148).update(
        {"actionType": "Rebound", "subType": "Unknown", "description": "Jerebko REBOUND (Off:1 Def:0)"}
        | {"actionNumber": 191, "personId": 201973, "teamId": 1610612762}
    )
    _action(payload, 149).update(
        {"actionType": "Missed Shot", "subType": "Jump Shot", "description": "MISS Jerebko 3' Jump Shot"}
        | {"actionNumber": 190, "clock": "PT09M47.00S", "shotResult": "Missed"}
    )
    return payload


def _clark_trip_with_its_make_first_in_the_payload() -> dict[str, Any]:
    """``_clark_trip_with_a_rebound_typed_after_the_make`` with the made 1 of 2 (112) placed before the missed 2 of 2
    (111) in ``actions``: the rows keep their ids, so the listed order is the same, but the make is no longer the
    run's last row, and the rebound typed after it still rules attempt order out."""
    payload = _clark_trip_with_a_rebound_typed_after_the_make()
    actions = payload["game"]["actions"]
    i, j = actions.index(_action(payload, 111)), actions.index(_action(payload, 112))
    actions[i], actions[j] = actions[j], actions[i]
    return payload


def _ft_trip_with_null_clocks() -> dict[str, Any]:
    """0011700007 with the clocks of Exum's reversed 2nd 9:47 trip (``actionId`` 146, 147), the sub (148) and Jerebko's
    rebound of the miss (149) blanked to JSON null, so the rebound still follows the trip as listed."""
    payload = _gz_payload("0011700007")
    for action_id in (146, 147, 148, 149):
        _action(payload, action_id)["clock"] = None
    return payload


def _reb_with_json_null_ids() -> dict[str, Any]:
    """0029800075 with the 4th 7:40 rebound's ``teamId`` and ``personId`` JSON null: both read as unknown."""
    payload = _gz_payload("0029800075")
    _action(payload, 422).update(teamId=None, personId=None)
    return payload


def test_replay_at_typed_position_places_against_the_repaired_free_throw_run() -> None:
    """The replay is placed against the order the free-throw repair gives, not against ``action_id``: anchored on the
    first free throw's listed id (514) it would sort after the whole run, which sits at the ejection's 510."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_replay_typed_inside_a_reversed_run())
    assert _tick(df, 4, "PT00M56.00S").select("action_id", "action_number", "order_repair").rows() == [
        (507, 703, None),
        (508, 705, None),
        (511, 708, "ft_in_typed_order"),
        (512, 709, "ft_in_typed_order"),
        (513, 710, "ft_in_typed_order"),
        (10_000, 719, "replay_at_typed_position"),
        (516, 720, "ft_in_typed_order"),
        (510, 721, "ft_in_typed_order"),
        (517, 722, "ft_in_typed_order"),
        (514, 724, "ft_in_typed_order"),
        (515, 726, "ft_in_typed_order"),
    ]


def _replay_with_a_miss_typed_before_it() -> dict[str, Any]:
    """0021700520 4th 0:14 with the turnover (476, typed 638 and listed before the replay) made a missed shot: a shot
    typed before the replay is now on its correct side, and only the trip typed after it (479-480) is listed first."""
    payload = _gz_payload("0021700520")
    _action(payload, 476)["actionType"] = "Missed Shot"
    return payload


def test_replay_at_typed_position_anchors_on_the_side_that_is_out_of_order() -> None:
    """The replay goes just before the trip it was typed before, not just after the earlier miss, which would put it
    ahead of the steal (638) and the foul (640) typed before it."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_replay_with_a_miss_typed_before_it()), 4, "PT00M14.00S")
    assert tick.select("action_id", "action_number", "order_repair").rows() == [
        (476, 638, None),
        (477, 638, None),
        (478, 640, None),
        (481, 642, "replay_at_typed_position"),
        (479, 643, None),
        (480, 644, None),
    ]


def test_posted_score_reads_integral_numeric_scores() -> None:
    """A Float64 score column (cast to "105.0") or a float value still posts its score; a fraction or 0-0 posts none."""
    from sportsdataverse.nba.nba_enhanced_pbp import _posted_score

    assert _posted_score({"score_home": "105.0", "score_away": "99.0"}) == (105, 99)
    assert _posted_score({"score_home": 105.0, "score_away": 99}) == (105, 99)
    assert _posted_score({"score_home": "105", "score_away": "99"}) == (105, 99)
    assert _posted_score({"score_home": "105.5", "score_away": "99"}) is None
    assert _posted_score({"score_home": "0.0", "score_away": "0"}) is None
    assert _posted_score({"score_home": "", "score_away": None}) is None


def test_typed_position_repairs_read_float_string_scores() -> None:
    """0021700520 with every score written "109.0": the replay still moves, so a float-typed score does not switch
    the repairs off."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0021700520")
    for a in payload["game"]["actions"]:
        for key in ("scoreHome", "scoreAway"):
            if a.get(key):
                a[key] = f"{a[key]}.0"
    df = enhanced_pbp_from_payload(payload)
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].to_list() == [481]


def _load_fixture_generator() -> Any:
    import importlib.util

    path = pathlib.Path(__file__).resolve().parents[2] / "tools" / "fixtures" / "gen_nba_engine_fixtures.py"
    spec = importlib.util.spec_from_file_location("gen_nba_engine_fixtures", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "game_id",
    [
        "0011700007",
        "0011700010",
        "0012200067",
        "0021700520",
        "0022400718",
        "0022500584",
        "0029800075",
        "ft_run_with_a_row_typed_inside_it",
        "replay_with_a_miss_typed_before_it",
        "replay_typed_inside_a_reversed_run",
        "ft_trip_with_unknown_shooters",
        "ft_trip_split_into_fragments",
        "reb_after_a_free_throw_of_unknown_result",
        "reb_with_json_null_ids",
        "two_trips",
        "two_trips_one_in_order",
        "0011700042",
        "clark_trip_with_its_rebound",
        "clark_trip_with_a_rebound_typed_after_the_make",
        "exum_trip_with_a_turnover_after_the_miss",
        "exum_trip_with_an_unknown_result",
        "exum_trip_with_a_period_row_after_it",
        "exum_trip_with_a_foul_before_the_rebound",
        "exum_trip_with_a_timeout_before_the_rebound",
        "exum_trip_with_a_replay_before_the_rebound",
        "exum_trip_with_a_violation_before_the_rebound",
        "exum_trip_with_an_other_before_the_rebound",
        "exum_trip_at_the_end_of_a_live_frame",
        "exum_trip_of_three_with_an_unknown_2_of_3",
        "exum_trip_of_three_missing_its_3_of_3",
        "exum_game_without_score_keys",
        "exum_game_without_descriptions",
        "exum_trip_at_the_end_of_the_2nd_without_period_rows",
        "exum_trip_before_a_period_row_its_score_places_first",
        "exum_trip_before_a_rebound_its_miss_follows",
        "clark_trip_with_its_make_first_in_the_payload",
        "0029600750",
        "0030500001",
        "0021000075",
        *sorted(_BACK_ON),
        *sorted(_HART),
        "no_descriptions",  # not null_clock: the two copies already place a mid-period null clock differently
        "sub_with_unknown_ids",
    ],
)
def test_fixture_generator_orders_the_typed_position_games_like_the_package(game_id: str) -> None:
    """``tools/fixtures/gen_nba_engine_fixtures.py`` re-implements the event order to build fixtures; on the games
    (and edits) that exercise the typed-position repairs it must give the package's order, so the two copies
    cannot drift apart unnoticed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    if game_id == "0022500584":
        payload = _game_payload(game_id)
    elif game_id in _BACK_ON:
        payload = _mourning_back_on(**_BACK_ON[game_id])
    elif game_id in _HART:
        payload = _hart_ejection(_HART[game_id][0], *_HART[game_id][2:])
    elif game_id in _ABDUR_RAHIM_EDITS:
        payload = _abdur_rahim_edited(game_id)
    elif game_id == "sub_with_unknown_ids":
        payload = _sub_with_unknown_ids()
    elif game_id[0].isdigit():
        payload = _gz_payload(game_id)
    else:
        payload = {
            "ft_run_with_a_row_typed_inside_it": _ft_run_with_a_row_typed_inside_it,
            "replay_with_a_miss_typed_before_it": _replay_with_a_miss_typed_before_it,
            "replay_typed_inside_a_reversed_run": _replay_typed_inside_a_reversed_run,
            "ft_trip_with_unknown_shooters": _ft_trip_with_unknown_shooters,
            "ft_trip_split_into_fragments": _ft_trip_split_into_fragments,
            "reb_after_a_free_throw_of_unknown_result": _reb_after_a_free_throw_of_unknown_result,
            "reb_with_json_null_ids": _reb_with_json_null_ids,
            "two_trips": _two_trips,
            "two_trips_one_in_order": _two_trips_one_in_order,
            "clark_trip_with_its_rebound": _clark_trip_with_its_rebound,
            "clark_trip_with_a_rebound_typed_after_the_make": _clark_trip_with_a_rebound_typed_after_the_make,
            "exum_trip_with_a_turnover_after_the_miss": _exum_trip_with_a_turnover_after_the_miss,
            "exum_trip_with_an_unknown_result": _exum_trip_with_an_unknown_result,
            "exum_trip_with_a_period_row_after_it": _exum_trip_with_a_period_row_after_it,
            "exum_trip_with_a_foul_before_the_rebound": _exum_trip_with_a_foul_before_the_rebound,
            "exum_trip_at_the_end_of_a_live_frame": _exum_trip_at_the_end_of_a_live_frame,
            "exum_trip_of_three_with_an_unknown_2_of_3": _exum_trip_of_three_with_an_unknown_2_of_3,
            "exum_trip_of_three_missing_its_3_of_3": _exum_trip_of_three_missing_its_3_of_3,
            "exum_game_without_score_keys": _exum_game_without_score_keys,
            "exum_game_without_descriptions": _exum_game_without_descriptions,
            "exum_trip_at_the_end_of_the_2nd_without_period_rows": _exum_trip_at_the_end_of_the_2nd_without_period_rows,
            "exum_trip_before_a_period_row_its_score_places_first": _exum_trip_before_a_period_row_its_score_places_first,
            "exum_trip_before_a_rebound_its_miss_follows": _exum_trip_before_a_rebound_its_miss_follows,
            "clark_trip_with_its_make_first_in_the_payload": _clark_trip_with_its_make_first_in_the_payload,
        }.get(game_id, lambda: _exum_trip_with_a_not_ball_row_before_the_rebound(game_id.split("_")[4]))()
    package = enhanced_pbp_from_payload(payload).sort("order_index")
    expected = (
        _load_fixture_generator().build_enhanced_pbp_expected(game_id, payload, with_repairs=True).sort("order_index")
    )
    # the order and each row's repair label: descriptions repeat, so a swap of two equal rows or a wrong label
    # would pass a comparison of (action_number, description) alone (a payload without descriptions has no column)
    cols = [c for c in ["order_index", "action_number", "description", "order_repair"] if c in package.columns]
    assert package.select(cols).rows() == expected.select(cols).rows()


#: 0029800075's last 4th-period rows made a rebound and its miss at 0:00 around a null-clock timeout: Walters' rebound
#: (494, typed 506) listed before Edwards' miss (496, typed 505), the Nets timeout (495) between them by ``actionId``,
#: after Strickland's made 2 of 2 (493). A null clock sorts last in the period, so the rebound follows its miss.
_REB_AND_MISS_AT_0_AROUND_A_NULL_CLOCK = {
    494: {"actionType": "Rebound", "subType": "Unknown", "clock": "PT00M00.00S", "actionNumber": 506}
    | {"personId": 777, "teamId": 1610612748, "description": "Walters REBOUND (Off:0 Def:4)"},
    495: {"actionType": "Timeout", "subType": "Regular", "clock": None, "personId": 1610612751, "teamId": 0}
    | {"description": "Nets Timeout: Regular", "scoreHome": "0", "scoreAway": "0"},
    496: {"actionType": "Missed Shot", "clock": "PT00M00.00S", "actionNumber": 505}
    | {"description": "MISS Edwards 42' 3PT Jump Shot", "scoreHome": "0", "scoreAway": "0"},
}


def test_reb_after_its_miss_reads_past_a_null_clock_row_listed_between() -> None:
    """``_REB_AND_MISS_AT_0_AROUND_A_NULL_CLOCK``: the null-clock timeout sorts after the 0:00 tick, so the rebound's
    next row is its miss and it moves (the generator parity case below needs this to be a real move)."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0029800075")
    for action_id, change in _REB_AND_MISS_AT_0_AROUND_A_NULL_CLOCK.items():
        _action(payload, action_id).update(change)
    df = enhanced_pbp_from_payload(payload)
    assert df.filter(pl.col("action_id") == 494)["order_repair"].to_list() == ["reb_after_its_miss"]


@pytest.mark.parametrize(
    ("build", "edit"),
    [
        (_ft_trip_with_null_clocks, {}),
        (lambda: _gz_payload("0029800075"), {422: {"clock": None}, 423: {"clock": None}}),
        (lambda: _gz_payload("0029800075"), _REB_AND_MISS_AT_0_AROUND_A_NULL_CLOCK),
        (_exum_trip_at_0_before_a_null_clock_miss, {}),
    ],
    ids=["trip", "rebound", "rebound_at_0_around_a_null_clock", "trip_at_0_before_a_null_clock_miss"],
)
def test_fixture_generator_reads_a_null_clock_as_no_tick_like_the_package(build: Any, edit: dict) -> None:
    """A null clock: the generator sorts it as 0:00 and the package last in its period, so the orders differ, but
    neither may read two null clocks as one tick, so the two give the same repair labels."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = build()
    for action_id, change in edit.items():
        _action(payload, action_id).update(change)
    gen = _load_fixture_generator().build_enhanced_pbp_expected("null_clock", payload, with_repairs=True)

    def labels(df: pl.DataFrame) -> dict[int, str]:
        return dict(df.filter(pl.col("order_repair").is_not_null()).select("action_number", "order_repair").rows())

    assert labels(gen) == labels(enhanced_pbp_from_payload(payload))


@pytest.mark.parametrize(
    ("edit", "moves"),
    [
        ({}, True),
        ({"personId": None}, False),
        ({"clock": None}, False),
    ],
    ids=["as_captured", "null_person", "null_clock"],
)
def test_fixture_generator_reads_a_null_putback_identity_like_the_package(edit: dict, moves: bool) -> None:
    """WNBA 1042000304 2nd 3:45 (McCoughtry's putback 147 and her rebound 148, typed first) with both rows' identity
    or clock blanked to JSON null: an unknown player or clock is never the same as another, so neither copy moves the
    rebound; as captured both do."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("1042000304")
    for action_id in (147, 148):
        _action(payload, action_id).update(edit)
    gen = _load_fixture_generator().build_enhanced_pbp_expected("putback", payload, with_repairs=True)

    def labels(df: pl.DataFrame) -> dict[int, str]:
        return dict(df.filter(pl.col("order_repair").is_not_null()).select("action_number", "order_repair").rows())

    package = labels(enhanced_pbp_from_payload(payload, league_id="10"))
    assert labels(gen) == package
    assert (package.get(204) == "putback_reb_before_make") is moves


@pytest.mark.parametrize("with_repairs", [False, True])
def test_fixture_generator_empty_payload_keeps_the_requested_columns(with_repairs: bool) -> None:
    out = _load_fixture_generator().build_enhanced_pbp_expected(
        "empty", {"game": {"actions": []}}, with_repairs=with_repairs
    )
    assert out.height == 0
    assert ("order_repair" in out.columns) is with_repairs


def test_ft_in_trip_order_leaves_two_trips_whose_runs_share_a_row() -> None:
    """``_two_trips``: Mitchell's trip alone would move (the control below), but its run shares both rebounds with
    Exum's, which could follow only one trip's anchor; both stay as listed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_two_trips()), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(a, None) for a in range(145, 152)]


def test_ft_in_trip_order_moves_a_trip_whose_run_shares_no_row() -> None:
    """The control: with Exum's trip listed in attempt order, Mitchell's alone is out of it and moves with the two
    rebounds it spans, as typed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_two_trips_one_in_order()), 2, "PT09M47.00S")
    assert tick.select("action_id", "action_number", "order_repair").rows() == [
        (145, 186, None),
        (146, 188, None),
        (147, 160, None),
        (149, 187, "ft_in_trip_order"),
        (151, 190, "ft_in_trip_order"),
        (148, 191, "ft_in_trip_order"),
        (150, 192, "ft_in_trip_order"),
    ]


def test_ft_in_trip_order_leaves_a_trip_with_null_clocks() -> None:
    """Exum's reversed trip (2nd 9:47, ``actionId`` 146, 147) moves with a known clock; with its clocks null (and those
    of the sub and the rebound after it) nothing places the two attempts in one tick, so they stay as listed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_ft_trip_with_null_clocks())
    rows = df.filter(pl.col("action_id").is_between(146, 149)).sort("order_index")
    assert rows.select("action_id", "order_repair").rows() == [(146, None), (147, None), (148, None), (149, None)]
    assert "ft_in_trip_order" not in df["order_repair"].to_list()


def test_period_row_at_typed_position_moves_the_period_end_before_the_free_throw_typed_after_it() -> None:
    """0012200067 end of the 2nd: the end-of-period row is typed 335 and posts 63-67, the score before the technical
    free throw typed 339 (64-67), but ``action_id`` 249 lists it after that free throw (248)."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_gz_payload("0012200067"))
    tick = _tick(df, 2, "PT00M00.00S")
    assert tick.select("action_id", "action_number", "action_type", "score_home", "order_repair").rows() == [
        (247, 338, "Foul", "", None),
        (249, 335, "period", "63", "period_row_at_typed_position"),
        (248, 339, "Free Throw", "64", None),
    ]
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].to_list() == [249]
    assert df.height == 483 and df["action_id"].n_unique() == 483


@pytest.mark.parametrize(
    "edit",
    [
        {"scoreHome": "64", "scoreAway": "67"},  # the post-free-throw score confirms where action_id lists it
        {"scoreHome": "", "scoreAway": ""},  # no score: no evidence
        {"actionNumber": 340},  # entered after the free throw too: already on its typed side
    ],
)
def test_period_row_at_typed_position_needs_a_confirming_score(edit: dict[str, Any]) -> None:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0012200067")
    _action(payload, 249).update(edit)
    assert "period_row_at_typed_position" not in enhanced_pbp_from_payload(payload)["order_repair"].to_list()


def test_period_row_at_typed_position_is_a_no_op_where_both_orders_agree() -> None:
    for game_id in ("0022100001", "0022200001", "0022300001", "0022500584"):
        assert "period_row_at_typed_position" not in _enhanced(game_id)["order_repair"].to_list()


def test_reb_after_its_miss_moves_the_rebound_after_the_miss_typed_before_it() -> None:
    """0029800075 4th 7:40: ``action_id`` lists Gill's rebound (422, typed 434) before his missed jumper (423, typed
    433), so it would follow Brown's made layup at 8:07."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(_gz_payload("0029800075"))
    tick = _tick(df, 4, "PT07M40.00S")
    assert tick.select("action_id", "action_number", "action_type", "order_repair").rows() == [
        (423, 433, "Missed Shot", None),
        (422, 434, "Rebound", "reb_after_its_miss"),
    ]
    assert df.filter(pl.col("order_repair").is_not_null())["action_id"].to_list() == [422]  # the only row moved
    assert df.height == 497 and df["action_id"].n_unique() == 497


def test_reb_after_its_miss_leaves_a_rebound_then_its_putback_miss() -> None:
    """0029800075 4th 8:54, the real near-miss: Weatherspoon rebounds his miss (411, typed 422) and misses again
    (412, typed 423). The rebound comes first in both orders and stays."""
    tick = _tick(_enhanced_gz("0029800075"), 4, "PT08M54.00S")
    assert tick.select("action_id", "action_number", "order_repair").rows() == [
        (410, 421, None),
        (411, 422, None),
        (412, 423, None),
        (413, 424, None),
    ]


@pytest.mark.parametrize(
    "edit",
    [
        {422: {"actionNumber": 432}},  # entered before the miss too: action_id and the typing agree
        {422: {"personId": 1610612751, "teamId": 0}},  # a team rebound is left alone
        # the last shot before the rebound is a miss: a rebound after it is no evidence of a wrong slot
        {420: {"actionType": "Missed Shot", "description": "MISS Brown  Layup", "scoreHome": "", "scoreAway": ""}},
        # a free throw whose description says neither MISS nor "(N PTS)", as 152 NBA release free throws read:
        # its result is unknown, so it is no evidence of a make
        {420: {"actionType": "Free Throw", "subType": "Free Throw 2 of 2", "description": "Free Throw 2 of 2"}},
        {420: {"actionType": "Free Throw", "subType": "Free Throw 2 of 2", "description": ""}},
        # the miss is a make: a rebound listed before a made shot is not a rebound of it
        {
            423: {"actionType": "Made Shot", "description": "Gill 8' Jump Shot (10 PTS)", "scoreHome": "79"}
            | {"scoreAway": "61"}
        },
        # the last shot is Brown's miss; a made technical free throw after it is no shot a rebound could follow
        {
            420: {"actionType": "Missed Shot", "description": "MISS Brown  Layup", "scoreHome": "", "scoreAway": ""},
            421: {"actionType": "Free Throw", "subType": "Free Throw Technical", "personId": 136}
            | {"teamId": 1610612748, "description": "Brown Technical Free Throw (13 PTS)", "scoreHome": "80"},
        },
    ],
)
def test_reb_after_its_miss_needs_the_typing_and_a_make_before_it(edit: dict[int, dict[str, Any]]) -> None:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0029800075")
    for action_id, change in edit.items():
        _action(payload, action_id).update(change)
    df = enhanced_pbp_from_payload(payload)
    assert "reb_after_its_miss" not in df["order_repair"].to_list()
    assert _tick(df, 4, "PT07M40.00S")["action_id"].to_list() == [422, 423]


_GILL_MISS_TYPED_LATER = {  # Gill's miss moved one row down (typed 432, before his rebound's 434), a foul in its place
    423: {"actionType": "Foul", "subType": "Personal", "description": "Brown P.FOUL (P2.T1)", "actionNumber": 433},
    424: {
        "actionType": "Missed Shot",
        "subType": "Jump Shot",
        "description": "MISS Gill 8' Jump Shot",
        "personId": 383,
        "teamId": 1610612751,
        "clock": "PT07M40.00S",
        "period": 4,
        "actionNumber": 432,
        "scoreHome": "",
        "scoreAway": "",
    },
}


@pytest.mark.parametrize(
    ("edit", "miss"),
    [
        # the rebound and its miss opened a new period: the last shot before them (Brown's make) is in the one before
        ({422: {"period": 5}, 423: {"period": 5}}, 423),
        ({422: {"teamId": None}}, 423),  # unknown team: no evidence the rebound is a player's
        ({422: {"personId": None}}, 423),  # unknown rebounder
        ({422: {"actionNumber": None}}, 423),  # an unknown typing is no evidence of a wrong slot
        ({423: {"actionNumber": None}}, 423),
        ({422: {"clock": None}, 423: {"clock": None}}, 423),  # two unknown ticks are not one tick
        ({423: {"clock": "PT07M39.00S"}}, 423),  # the miss is a second later: another tick
        (_GILL_MISS_TYPED_LATER, 424),  # a row between the rebound and the miss: only the next row is read
    ],
    ids=[
        "period",
        "team-null",
        "person-null",
        "reb-number-null",
        "miss-number-null",
        "clock-null",
        "next-tick",
        "row-between",
    ],
)
def test_reb_after_its_miss_guards_leave_the_rebound_first(edit: dict[int, dict[str, Any]], miss: int) -> None:
    """Edits of the real 0029800075 4th 7:40 rebound (action 422, typed 434) and miss (423, typed 433), each removing
    one piece of the evidence ``reb_after_its_miss`` needs: the rebound keeps its payload slot before the miss."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0029800075")
    for action_id, change in edit.items():
        _action(payload, action_id).update(change)
    df = enhanced_pbp_from_payload(payload)
    assert "reb_after_its_miss" not in df["order_repair"].to_list()
    at = dict(df.select("action_id", "order_index").rows())
    assert at[422] < at[miss]


def test_reb_after_its_miss_reads_a_free_throw_with_its_points_tally_as_a_make() -> None:
    """With the last shot a made free throw (``(12 PTS)``, no MISS) instead of Brown's layup, the rebound still moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0029800075")
    _action(payload, 420).update(
        {"actionType": "Free Throw", "subType": "Free Throw 2 of 2", "description": "Brown Free Throw 2 of 2 (12 PTS)"}
    )
    tick = _tick(enhanced_pbp_from_payload(payload), 4, "PT07M40.00S")
    assert tick.select("action_id", "order_repair").rows() == [(423, None), (422, "reb_after_its_miss")]


def test_reb_after_its_miss_is_a_no_op_where_both_orders_agree() -> None:
    for game_id in ("0022100001", "0022200001", "0022300001", "0022500584"):
        assert "reb_after_its_miss" not in _enhanced(game_id)["order_repair"].to_list()


def _enhanced_gz(game_id: str) -> pl.DataFrame:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    return enhanced_pbp_from_payload(_gz_payload(game_id))


def test_ft_in_trip_order_sorts_a_trip_by_attempt_number() -> None:
    """0011700007 2nd 9:47: ``action_id`` lists Exum's missed 2 of 2 (146) before his made 1 of 2 (147, 40-23, the
    only posted score), so Jerebko's rebound of the miss would follow a make; ``action_number`` types them 186-187."""
    df = _enhanced_gz("0011700007")
    tick = _tick(df, 2, "PT09M47.00S")
    assert tick.select("action_id", "action_number", "sub_type", "order_repair").rows() == [
        (145, 159, "Shooting", None),
        (147, 186, "Free Throw 1 of 2", "ft_in_trip_order"),
        (146, 187, "Free Throw 2 of 2", "ft_in_trip_order"),
        (148, 162, "", None),  # the sub listed after the trip stays after it
    ]
    after = df.filter(pl.col("order_index") > tick["order_index"].max()).sort("order_index")
    assert after.select("action_id", "action_type").rows()[0] == (149, "Rebound")  # now after the miss
    assert df.height == 469 and df["action_id"].n_unique() == 469


def test_ft_in_trip_order_leaves_a_trip_whose_listed_order_fits_the_live_ball() -> None:
    """0011700007 1st 5:32: Rubio's made 2 of 2 is listed 70, his missed 1 of 2 71 and the team rebound of that miss
    72, typed 77, 75 and 76. As listed, the last attempt is the miss and its rebound follows it, which fits the live
    ball, so the live ball cannot say the listed order is wrong; the three stay as listed."""
    tick = _tick(_enhanced_gz("0011700007"), 1, "PT05M32.00S")
    assert tick.select("action_id", "action_number", "order_repair").rows() == [
        (67, 69, None),
        (68, 73, None),
        (69, 74, None),
        (70, 77, None),
        (71, 75, None),
        (72, 76, None),
    ]


def test_ft_in_trip_order_never_puts_a_rebound_right_after_a_made_free_throw() -> None:
    """0011700042 1st 1:22 as captured: Clark's made 2 of 2 (111, typed 146) is listed before his missed 1 of 2 (112,
    typed 145) and the Pelicans team rebound (113, typed 167). Attempt order would put that rebound right after the
    make, which the live ball rules out, so the trip stays as listed."""
    tick = _tick(_enhanced_gz("0011700042"), 1, "PT01M22.00S")
    assert tick.select("action_id", "action_number", "order_repair").rows() == [
        (110, 143, None),
        (111, 146, None),
        (112, 145, None),
        (113, 167, None),
    ]


def test_ft_in_trip_order_moves_a_trip_its_rebound_backs() -> None:
    """``_clark_trip_with_its_rebound``: the missed 2 of 2 is listed before the made 1 of 2 and the team rebound of the
    miss follows; attempt order puts that rebound after the miss, so the trip sorts as typed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_clark_trip_with_its_rebound()), 1, "PT01M22.00S")
    assert tick.select("action_id", "action_number", "order_repair").rows() == [
        (110, 143, None),
        (112, 145, "ft_in_trip_order"),
        (111, 147, "ft_in_trip_order"),
        (113, 167, None),
    ]


def test_ft_in_trip_order_leaves_a_trip_whose_run_puts_a_rebound_after_its_make() -> None:
    """``_clark_trip_with_a_rebound_typed_after_the_make``: the last attempt is a miss its rebound follows, but the run
    holds a rebound typed between the made 1 of 2 and the miss, which attempt order would put right after the make.
    Nothing moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_clark_trip_with_a_rebound_typed_after_the_make()), 1, "PT01M22.00S")
    assert tick.select("action_id", "order_repair").rows() == [(110, None), (111, None), (112, None), (113, None)]


def test_ft_in_trip_order_leaves_a_trip_neither_order_of_which_fits_the_live_ball() -> None:
    """``_exum_trip_with_a_turnover_after_the_miss``: the listed order does not fit (a rebound after the made last
    attempt) and neither does attempt order (a turnover after the missed last attempt), so nothing moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_exum_trip_with_a_turnover_after_the_miss()), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(145, None), (146, None), (147, None), (148, None)]


def test_ft_in_trip_order_leaves_a_trip_whose_listed_last_attempt_has_no_known_result() -> None:
    """``_exum_trip_with_an_unknown_result``: an unknown result is no evidence either way, so nothing moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_exum_trip_with_an_unknown_result()), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(145, None), (146, None), (147, None), (148, None)]


def test_ft_in_trip_order_stops_the_live_ball_read_at_a_period_row() -> None:
    """``_exum_trip_with_a_period_row_after_it``: the period row ends the read, so the trip sorts as typed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_exum_trip_with_a_period_row_after_it()), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [
        (145, None),
        (147, "ft_in_trip_order"),
        (146, "ft_in_trip_order"),
        (148, None),
    ]


@pytest.mark.parametrize("row_148", list(_NOT_BALL_ROWS.values()), ids=list(_NOT_BALL_ROWS))
def test_ft_in_trip_order_reads_past_rows_that_say_nothing_of_the_ball(row_148: dict[str, Any]) -> None:
    """Exum's reversed 2nd 9:47 trip with the substitution after it (148) turned into a foul, a timeout, a replay, a
    violation or an unmapped row: the read skips it to Jerebko's rebound, so the trip still sorts as typed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700007")
    _action(payload, 148).update(row_148)
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [
        (145, None),
        (147, "ft_in_trip_order"),
        (146, "ft_in_trip_order"),
        (148, None),
    ]


def _trip_labels(payload: dict[str, Any]) -> list[tuple[int, str]]:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    df = enhanced_pbp_from_payload(payload)
    return df.filter(pl.col("order_repair").is_not_null()).select("action_id", "order_repair").sort("action_id").rows()


def test_ft_in_trip_order_leaves_a_trip_at_the_end_of_a_live_frame() -> None:
    """``_exum_trip_at_the_end_of_a_live_frame``: a frame that ends before the live ball can be read is unknown, not a
    missing rebound, so nothing moves."""
    assert _trip_labels(_exum_trip_at_the_end_of_a_live_frame()) == []


def test_ft_in_trip_order_leaves_a_trip_with_any_attempt_of_unknown_result() -> None:
    """``_exum_trip_of_three_with_an_unknown_2_of_3``: one attempt of unknown result, even one that is never last,
    keeps the trip as listed."""
    assert _trip_labels(_exum_trip_of_three_with_an_unknown_2_of_3()) == []


def test_ft_in_trip_order_reads_the_last_attempt_present_of_an_incomplete_trip() -> None:
    """``_exum_trip_of_three_missing_its_3_of_3``: the 2 of 3 is the last attempt present and its rebound backs
    attempt order, so the trip sorts as typed."""
    assert _trip_labels(_exum_trip_of_three_missing_its_3_of_3()) == [
        (146, "ft_in_trip_order"),
        (147, "ft_in_trip_order"),
    ]


@pytest.mark.parametrize("build", [_exum_game_without_score_keys, _exum_game_without_descriptions])
def test_ft_in_trip_order_needs_the_score_and_description_columns(build: Any) -> None:
    """Exum's reversed 2nd 9:47 trip moves as captured, but not from a payload without score or description keys."""
    assert _trip_labels(build()) == []


def test_ft_in_trip_order_ends_the_live_ball_read_at_the_next_period() -> None:
    """``_exum_trip_at_the_end_of_the_2nd_without_period_rows``: with no period row between them, the 3rd's first
    rebound is not the rebound of the 2nd's last free throw, so the trip sorts as typed."""
    assert _trip_labels(_exum_trip_at_the_end_of_the_2nd_without_period_rows()) == [
        (146, "ft_in_trip_order"),
        (147, "ft_in_trip_order"),
    ]


def test_ft_in_trip_order_reads_a_null_clock_as_no_tick() -> None:
    """``_exum_trip_at_0_before_a_null_clock_miss``: a null-clock miss is not in the made 2 of 2's 0:00 tick, and the
    2nd's end row ends the read, so the trip sorts as typed."""
    assert _trip_labels(_exum_trip_at_0_before_a_null_clock_miss()) == [
        (146, "ft_in_trip_order"),
        (147, "ft_in_trip_order"),
    ]


def test_ft_in_trip_order_rechecks_a_trip_after_the_echo_pass() -> None:
    """``_exum_trip_before_a_period_row_its_score_places_first``: the period row the first read stopped at is placed
    before the trip, after which attempt order would put Jerebko's rebound right after the made 2 of 2. The trip stays
    as listed and only the period row moves."""
    assert _trip_labels(_exum_trip_before_a_period_row_its_score_places_first()) == [
        (148, "period_row_at_typed_position")
    ]


def test_ft_in_trip_order_rechecks_a_trip_after_reb_after_its_miss() -> None:
    """``_exum_trip_before_a_rebound_its_miss_follows``: once the rebound follows its miss, attempt order would put a
    missed shot right after the missed 2 of 2. The trip stays as listed and only the rebound moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _exum_trip_before_a_rebound_its_miss_follows()
    assert _trip_labels(payload) == [(148, "reb_after_its_miss")]
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick["action_id"].to_list() == [145, 146, 147, 149, 148]


def test_ft_in_trip_order_checks_every_made_attempt_in_its_tick() -> None:
    """``_clark_trip_with_its_make_first_in_the_payload``: the made 1 of 2 is not the run's last row, and the rebound
    typed after it still rules attempt order out."""
    assert _trip_labels(_clark_trip_with_its_make_first_in_the_payload()) == []


def test_ft_in_trip_order_leaves_a_trip_listed_in_attempt_order() -> None:
    """0011700007 4th 11:23 (Blanchfield's pair, listed and typed in attempt order) does not move, nor does the 2nd
    9:47 pair relisted in attempt order; the fixture games without such trips move nothing."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(_enhanced_gz("0011700007"), 4, "PT11M23.00S")
    assert tick.select("action_id", "order_repair").rows() == [(348, None), (349, None), (350, None)]
    payload = _gz_payload("0011700007")
    second, first = _action(payload, 146), _action(payload, 147)
    second["actionId"], first["actionId"] = 147, 146
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick["order_repair"].null_count() == 4
    for game_id in ("0022100001", "0022200001", "0022300001", "0022500584"):
        assert "ft_in_trip_order" not in _enhanced(game_id)["order_repair"].to_list()


@pytest.mark.parametrize(
    "edit",
    [
        # "technical" in the sub type, which still carries the attempt number
        {147: {"subType": "Free Throw Technical 1 of 2"}, 146: {"subType": "Free Throw Technical 2 of 2"}},
        # "technical" only in the description: the "N of M" sub type parses, so only the technical check stops it
        {
            147: {"description": "Exum Technical Free Throw 1 of 2 (4 PTS)"},
            146: {"description": "MISS Exum Technical Free Throw 2 of 2"},
        },
    ],
    ids=["sub_type", "description"],
)
def test_ft_in_trip_order_never_moves_technical_free_throws(edit: dict[int, dict[str, Any]]) -> None:
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700007")
    for action_id, change in edit.items():
        _action(payload, action_id).update(change)
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(145, None), (146, None), (147, None), (148, None)]


@pytest.mark.parametrize(
    "row_148",
    [
        # an and-one typed between the two attempts: a made shot inside the run
        {"actionType": "Made Shot", "subType": "Layup Shot", "description": "Mitchell 2' Layup (6 PTS)"}
        | {"personId": 1628378, "scoreHome": "42", "scoreAway": "23"},
        # another shooter's free throw typed between them (a 1 of 1 forms no trip of its own)
        {
            "actionType": "Free Throw",
            "subType": "Free Throw 1 of 1",
            "description": "Mitchell Free Throw 1 of 1 (1 PTS)",
        }
        | {"personId": 1628378, "scoreHome": "40", "scoreAway": "23"},
    ],
    ids=["made-shot", "other-free-throw"],
)
def test_ft_in_trip_order_leaves_a_run_holding_a_made_shot_or_another_free_throw(row_148: dict[str, Any]) -> None:
    """Exum's reversed 2nd 9:47 trip retyped 186 / 188 with both attempts missed, and action 148 (a substitution, typed
    162) turned into a row typed 187 at the same tick: the run spans it, so the trip stays as listed. Without that
    guard the trip would move: as listed the run's last free throw (the missed 1 of 2 before a made shot, or
    Mitchell's make before Jerebko's rebound) does not fit the live ball, and attempt order, ending on the missed 2
    of 2 and that rebound, does."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700007")
    _action(payload, 146)["actionNumber"] = 188
    _action(payload, 147).update({"description": "MISS Exum Free Throw 1 of 2", "scoreHome": "", "scoreAway": ""})
    _action(payload, 148).update({**row_148, "actionNumber": 187, "teamId": 1610612762})
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert "ft_in_trip_order" not in tick["order_repair"].to_list()
    assert tick["action_id"].to_list() == [145, 146, 147, 148]


def test_ft_in_trip_order_leaves_a_trip_with_two_posted_scores_to_the_score() -> None:
    """Make Exum's 2 of 2 a make posting 41-23: two posted scores can judge the pair, so the score-confirmed
    ``ft_in_typed_order`` sorts it, not the attempt number."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700007")
    _action(payload, 146).update(
        {"description": "Exum Free Throw 2 of 2 (5 PTS)", "scoreHome": "41", "scoreAway": "23"}
    )
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows()[1:3] == [
        (147, "ft_in_typed_order"),
        (146, "ft_in_typed_order"),
    ]


def test_ft_in_trip_order_never_groups_unknown_shooters() -> None:
    """With both of Exum's 9:47 attempts carrying ``personId`` 0 (an unknown shooter, which two different shooters
    can share), they form no trip and stay as listed."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700007")
    for action_id in (146, 147):
        _action(payload, action_id)["personId"] = 0
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(145, None), (146, None), (147, None), (148, None)]


def test_ft_in_trip_order_moves_none_of_a_shooter_split_into_fragments() -> None:
    """Typed 2, 1, 3 and listed 2, 3, 1 (``_ft_trip_split_into_fragments``): the typing disagrees with N, so none of
    the shooter's attempts moves, not even the [1, 3] fragment that alone looks like a trip listed out of order."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    tick = _tick(enhanced_pbp_from_payload(_ft_trip_split_into_fragments()), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(145, None), (146, None), (147, None), (148, None)]


def test_ft_in_trip_order_never_overrules_two_posted_scores() -> None:
    """Both attempts made, the scores posted in ``action_id`` order (the 2 of 2 listed first at 40-23, the 1 of 2 at
    41-23), as the 2018 preseason feed posts them: the attempt number does not overrule two scores, so the pair stays
    as listed (``ft_in_typed_order`` needs the scores to confirm the typing, and here they do not)."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = _gz_payload("0011700007")
    _action(payload, 146).update(
        {"description": "Exum Free Throw 2 of 2 (4 PTS)", "scoreHome": "40", "scoreAway": "23"}
    )
    _action(payload, 147).update(
        {"description": "Exum Free Throw 1 of 2 (5 PTS)", "scoreHome": "41", "scoreAway": "23"}
    )
    tick = _tick(enhanced_pbp_from_payload(payload), 2, "PT09M47.00S")
    assert tick.select("action_id", "order_repair").rows() == [(145, None), (146, None), (147, None), (148, None)]

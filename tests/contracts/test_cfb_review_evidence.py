"""Contested pass credits and pinned CFB season evidence from archived game projections."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_passer_trace import _pass_evidence, _tag_claims, candidates
from tools.validation.football_snapshot import _college_error_keys, _college_plays

TESTS = Path(__file__).parents[1]
RULE = "passer_populated_on_pass"


def _pass():
    case = json.loads((TESTS / "cfb/fixtures/passer_400869336.json").read_bytes())
    return case["play"], case["scorebook"]


def _snapshot():
    capture = json.loads((TESTS / "fixtures/ci/cfb-play-keys.json").read_bytes())
    return pl.DataFrame(capture["rows"], schema_overrides={"passer_player_name": pl.String})


def test_missing_or_scalar_lookalikes_cannot_establish_passer_identity():
    play, book = _pass()
    row = next(p for p in book["pbp"] if p["play_number"] == 6)
    for key, invalid in (("pass_complete", 1), ("drive_number", True), ("passer", " "), ("yards_gained", -2.0)):
        original = row[key]
        row[key] = invalid
        assert not candidates(play, "Ball St.", book)
        row[key] = original
    play["start"]["distance"] = row["distance"] = None
    with pytest.raises(ValueError, match="Incomplete ESPN pass state"):
        candidates(play, "Ball St.", book)


def test_conflicting_drive_or_play_is_not_a_unique_source():
    play, book = _pass()
    book["drives"].append({**book["drives"][0], "team": "Miami (OH)"})
    assert not candidates(play, "Ball St.", book)
    book["drives"].pop()
    book["pbp"].append({**book["pbp"][-1], "no_play": True})
    assert not candidates(play, "Ball St.", book)


def test_one_candidate_is_still_disputed_if_another_play_also_claims_it():
    play, book = _pass()
    matches = candidates(play, "Ball St.", book)
    assert len(matches) == 1 and matches[0]["passer"] == "NEAL, Riley"
    first = {"contest": 200562, "candidates": matches}
    _tag_claims([first])
    assert first["match"] == "unique_on_panel"
    another = {"contest": 200562, "candidates": matches * 2}
    empty = {"contest": 200562, "candidates": []}
    _tag_claims([first, another, empty])
    assert first["match"] == "shared_candidate"
    assert another["match"] == "multiple_candidates"
    assert empty["match"] == "unmatched"


def test_removed_violation_reports_lost_keys_and_lost_evidence_separately():
    rows = _snapshot().sort("game_id", "id")
    revised = rows.slice(1).with_columns(pl.lit(None, dtype=pl.Boolean).alias("pass"))
    report = _college_plays(rows, revised.reverse(), rows["season"][0])
    evidence = report["removed_evidence"][RULE]
    assert len(evidence) == rows.height
    assert evidence[0] == {"game_id": rows["game_id"][0], "id": rows["id"][0], "state": "play_missing"}
    assert all(r["state"] == "play_present" and "pass" in r["null_inputs"] for r in evidence[1:])
    assert "start.distance" in report["skipped_rules"]["distance_non_negative"]


def test_imprecise_play_ids_cannot_match_even_when_unique():
    rows = _snapshot().head(1).with_columns(pl.col("id").cast(pl.Float64))
    with pytest.raises(ValueError, match="invalid CFB play key"):
        _college_plays(rows, rows, rows["season"][0])


def test_pinned_bytes_cannot_substitute_a_different_season_or_row_count(tmp_path):
    rows = _snapshot()
    root = tmp_path / "espn_cfb_model_pbp"
    root.mkdir()
    season = rows["season"][0]
    path = root / f"model_pbp_{season}.parquet"
    rows.write_parquet(path)
    errors = {f"definitional/{RULE}": {"violations": rows.height}}
    record = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "errors": errors, "rows": rows.height}
    assets = {f"cfb_model_pbp/{path.name}": record}
    assert len(_college_error_keys(tmp_path, assets)) == rows.height
    record["rows"] -= 1
    with pytest.raises(ValueError, match="row count mismatch"):
        _college_error_keys(tmp_path, assets)
    record["rows"] = rows.height
    moved = path.rename(root / f"model_pbp_{season + 1}.parquet")
    with pytest.raises(ValueError, match="Wrong or missing CFB season"):
        _college_error_keys(tmp_path, {f"cfb_model_pbp/{moved.name}": record})


def test_partial_passer_state_preserves_other_evidence_without_claiming_uniqueness():
    play, book = _pass()
    good = {"contest": 200562, **_pass_evidence(play, "Ball St.", book)}
    play["start"]["distance"] = None
    bad = {"contest": 200562, **_pass_evidence(play, "Ball St.", book)}
    _tag_claims([bad, good])
    assert bad["match"] == "invalid_evidence" and "Incomplete ESPN pass state" in bad["issue"]
    assert good["match"] == "incomplete_panel"
    assert good["candidates"][0]["passer"] == "NEAL, Riley"


def test_game_coverage_exposes_whole_games_and_equal_count_swaps():
    panel = pl.read_parquet(TESTS / "fixtures/game_story/espn_cfb_pbp_games.parquet").select("season", "game_id", "id")
    first, second, third = panel.sort("game_id", "id").partition_by("game_id")
    before = pl.concat([first, second.head(3)])
    after = pl.concat([second.slice(1, 3), third])
    changes = _college_plays(before, after.reverse(), 2024)["game_coverage"]
    assert changes == [
        dict(game_id=401628319, status="game_missing", added=0, removed=168, shared=0),
        dict(game_id=401628333, status="equal_count_swap", added=1, removed=1, shared=2),
        dict(game_id=401628337, status="game_added", added=175, removed=0, shared=0),
    ]
    replaced = _college_plays(second.head(4), second.tail(4), 2024)
    assert replaced["game_coverage"][0]["status"] == "all_keys_replaced"
    assert _college_plays(first, first.reverse(), 2024)["game_coverage"] == []


def test_null_swaps_do_not_net_out_on_shared_plays():
    rows = _snapshot()
    before = rows.with_columns(text=pl.when(pl.col("id") != rows["id"][0]).then("text"))
    after = rows.with_columns(text=pl.when(pl.col("id") != rows["id"][1]).then("text"))
    report = _college_plays(before, after.reverse().slice(1), 2015)
    assert report["field_transitions"] == {"text": {"lost": 1, "filled": 1, "edited": 0}}
    assert report["game_coverage"][0]["status"] == "changed_count"


@pytest.mark.parametrize(
    ("key", "value", "reason"),
    [
        ("passer", " TEAM ", "missing_named_passer"),
        ("play_text", None, "missing_play_text"),
        ("play_text", "NEAL, Riley pass complete NO PLAY.", "annulled_in_text"),
        ("play_text", "NEAL, Riley pass incomplete.", "conflicting_pass_result"),
        ("no_play", None, "unconfirmed_live_play"),
    ],
)
def test_same_state_credit_gaps_are_located_and_do_not_create_unique_matches(key, value, reason):
    play, book = _pass()
    source = book["pbp"][-1]
    book["pbp"].append({**source, "play_number": 7, key: value})
    row = {"contest": 200562, **_pass_evidence(play, "Ball St.", book)}
    _tag_claims([row])
    assert row["match"] == "incomplete_panel"
    assert row["issue"] == f"1/7 {reason}"
    assert [item["play_number"] for item in row["candidates"]] == [6]
    source["no_play"] = True
    assert not candidates(play, "Ball St.", book)


def test_incomplete_reversal_and_unrelated_state_gap():
    play, book = _pass()
    book["pbp"][1]["passer"] = None
    play["start"]["down"] = 2
    play["type"]["text"] = "Pass Incompletion"
    play["statYardage"] = 0
    assert "issue" not in _pass_evidence(play, "Ball St.", book)
    book["pbp"][0]["play_text"] = book["pbp"][1]["play_text"]
    assert not candidates(play, "Ball St.", book)


@pytest.mark.parametrize(
    ("key", "bad", "why"),
    [
        ("down", None, "unverified_down"),
        ("distance", True, "unverified_distance"),
        ("yard_line_number", 50.0, "unverified_yard_line_number"),
        ("pass_complete", 1, "unverified_pass_complete"),
        ("yards_gained", None, "unverified_yards_gained"),
        ("play_number", None, "invalid_play_key"),
    ],
)
def test_unknown_competing_pass_does_not_make_good_match_unique(key, bad, why):
    play, book = _pass()
    rival = {**book["pbp"][-1], "play_number": 7, key: bad}
    book["pbp"].append(rival)
    row = {"contest": 200562, **_pass_evidence(play, "Ball St.", book)}
    _tag_claims([row])
    assert row["match"] == "incomplete_panel" and why in row["issue"]
    assert row["candidates"][0]["play_number"] == 6
    rival["distance"] = 5
    assert "issue" not in _pass_evidence(play, "Ball St.", book)


def test_repeated_competitor_or_unconfirmed_side_stays_unresolved():
    play, book = _pass()
    rival = {**book["pbp"][-1], "play_number": 7}
    book["pbp"].extend([rival, rival.copy()])
    assert "repeated_play_key" in _pass_evidence(play, "Ball St.", book)["issue"]
    book["pbp"].pop()
    play["start"]["possessionText"] = "BALLST 49"
    rival["yard_line_number"] = 49
    del rival["yard_line_side"]
    assert "unverified_yard_line_side" in _pass_evidence(play, "Ball St.", book)["issue"]


def test_contested_espn_play_keys_are_lossless_and_partial_results_survive():
    from tools.validation.cfb_passer_trace import _selected_passes, _source_id

    play, _ = _pass()
    key = int(play["id"])
    real_panel = [400869336101849907, 400950579103944921]
    assert _source_id(key) == _source_id(play["id"]) == key
    for value in [float(key), False, True, None, " " + play["id"], "0" + play["id"], str(2**63)]:
        assert _source_id(value) is None
        selected = _selected_passes([play, dict(play, id=value)], real_panel)
        assert selected[key] == {"play": play, "unkeyed_plays": 1}
        assert selected[real_panel[1]]["issue"] == "missing_espn_play"
    assert _selected_passes([play, dict(play, id=key)], real_panel)[key] == {"issue": "repeated_espn_play"}


def test_new_failure_evidence_preserves_missing_input_and_addition_provenance():
    frame = _snapshot().sort("id").head(4)
    first, second, third, fourth = frame["id"].to_list()
    before = frame.head(3).with_columns(
        passer_player_name=pl.when(pl.col("id") == first).then(pl.lit("Esayah Obad0")),
        text=pl.when(pl.col("id") != second).then("text"),
    )
    changes = _college_plays(before, frame.reverse(), 2015)
    records = changes["failure_evidence"][RULE]
    assert [(r["id"], r["state"]) for r in records] == [
        (first, "new_failure"),
        (second, "new_failure"),
        (third, "persistent"),
        (fourth, "play_added"),
    ]
    assert records[0]["lost_inputs"] == ["passer_player_name"]
    assert records[1]["filled_inputs"] == ["text"]
    assert not records[2]["changed_inputs"] and not records[3]["filled_inputs"]


def test_credit_changes_keep_name_edits_separate_from_reassigned_players():
    fields = ["season", "game_id", "id", "text", "pos_team_id", "receiver_player_name", "receiver_player_id"]
    plays = pl.read_parquet(TESTS / "fixtures/game_story/espn_cfb_pbp_games.parquet").select(fields).drop_nulls()
    same = plays.filter(pl.col("game_id") == plays["game_id"][0])
    first = same.head(1)
    other = same.filter(pl.col("receiver_player_id") != first["receiver_player_id"][0]).head(1)
    assert other.height == 1

    def classify(before, after):
        report = _college_plays(before, after, 2024)["credit_changes"]
        assert report["skipped_roles"] == ["passer", "rusher"]
        (case,) = report["changes"]
        assert case["role"] == "receiver" and case["same_text"] and case["same_team"]
        assert report["counts"] == {case["state"]: 1}
        return case

    key = "receiver_player_id"
    without = first.with_columns(pl.lit(None, dtype=pl.Int64).alias(key))
    assert classify(first, without)["state"] == "id_lost"
    assert classify(without, first)["state"] == "id_supplied"
    changed = first.with_columns(other[key])
    case = classify(first, changed)
    assert case["state"] == "id_reassigned" and case["same_name"]
    assert classify(first, first.with_columns(other["receiver_player_name"]))["state"] == "name_only"
    assert classify(first, first.with_columns(pl.lit(0, dtype=pl.Int64).alias(key)))["state"] == "unverified_id"
    assert not _college_plays(plays, plays.reverse(), 2024)["credit_changes"]["changes"]


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("absent", "missing_drive"),
        ("duplicate", "repeated_drive"),
        ("period", "unconfirmed_drive_period"),
        ("spans", "unconfirmed_drive_period"),
        ("offense", "unconfirmed_offense"),
        ("type", "unconfirmed_pass"),
    ],
)
def test_competing_pass_on_incomplete_drive_stays_visible(fault, reason):
    play, book = _pass()
    rival = dict(book["pbp"][-1], drive_number=2)
    drive = dict(book["drives"][0], drive_number=2)
    book["pbp"].append(rival)
    if fault != "absent":
        book["drives"].append(drive)
    if fault == "duplicate":
        book["drives"].append(drive.copy())
    if fault == "period":
        drive.pop("start_period")
    if fault == "spans":
        drive["end_period"] = 2
    if fault == "offense":
        rival.pop("offense")
    if fault == "type":
        rival.pop("play_type")
    evidence = _pass_evidence(play, "Ball St.", book)
    assert reason in evidence["issue"] and evidence["candidates"][0]["drive_number"] == 1
    assert len(evidence["candidates"]) == 1
    rival["distance"] += 1
    assert "issue" not in _pass_evidence(play, "Ball St.", book)


def test_cfb_credit_role_handoffs_never_cross_play_keys():
    keys = ["season", "game_id", "id", "passer_player_id", "receiver_player_id"]
    panel = pl.read_parquet(TESTS / "fixtures/game_story/espn_cfb_pbp_games.parquet", columns=keys).drop_nulls().head(2)
    first = panel.head(1)
    passed = "passer_player_id"
    caught = "receiver_player_id"
    swapped = first.with_columns(pl.col(passed).alias(caught), pl.col(caught).alias(passed))
    report = _college_plays(panel, pl.concat([panel.tail(1), swapped]), 2024)["credit_changes"]
    assert report["changes"][0]["previous_id"] == 4431948
    assert report["changes"][0]["current_id"] == 4693881
    (move,) = report["role_moves"]
    assert move["id"] == 401628319101849903
    assert move["players"] == [
        dict(player_id=4431948, before=["passer"], after=["receiver"]),
        dict(player_id=4693881, before=["receiver"], after=["passer"]),
    ]
    both = first.with_columns(pl.col(passed).alias(caught))
    assert _college_plays(first, both, 2024)["credit_changes"]["role_moves"][0]["players"][0]["after"] == [
        "passer",
        "receiver",
    ]
    assert not _college_plays(panel, panel.reverse(), 2024)["credit_changes"]["role_moves"]


def test_missing_cfb_source_keeps_every_contested_key_and_failure_stage(tmp_path):
    import gzip

    from tools.validation import cfb_passer_trace as trace

    raw, ncaa = tmp_path / "espn", tmp_path / "ncaa"
    raw.mkdir()
    ncaa.mkdir()
    game, contest, _, _, ids = trace._CROSSWALK[0]
    rows = trace.trace(raw, ncaa)
    assert len(rows) == sum(len(group[-1]) for group in trace._CROSSWALK)
    assert all(r["match"] == "invalid_evidence" and r["issue"] == "espn_FileNotFoundError" for r in rows)
    play, book = _pass()
    path = raw / f"{game}.json"
    capture = json.dumps(play)
    path.write_text(capture)
    assert trace.trace(raw, ncaa)[0]["issue"] == "ncaa_FileNotFoundError"
    score = ncaa / f"{contest}.json.gz"
    score.write_bytes(gzip.compress(json.dumps(book).encode())[:-5])
    assert trace.trace(raw, ncaa)[0]["issue"].startswith("ncaa_")
    score.write_bytes(gzip.compress(json.dumps(book).encode()))
    first, second = trace.trace(raw, ncaa)[:2]
    assert first["play"] == ids[0] and first["issue"] == "crosswalk_KeyError"
    assert second["issue"] == "espn_FileNotFoundError"
    path.write_text('{"id":null,' + capture[1:])
    assert trace.trace(raw, ncaa)[0]["issue"] == "espn_ValueError"


def test_side_switch_retains_both_credit_and_context():
    keys = [
        "season",
        "game_id",
        "id",
        "passer_player_id",
        "receiver_player_id",
        "pos_team_id",
        "homeTeamId",
        "awayTeamId",
        "start.yardsToEndzone",
    ]
    data = pl.read_parquet(TESTS / "fixtures/game_story/espn_cfb_pbp_games.parquet", columns=keys).drop_nulls()
    first = data.head(1)
    team = "homeTeamId" if first["pos_team_id"][0] != first["homeTeamId"][0] else "awayTeamId"
    swapped = first.with_columns(
        pl.col(team).alias("pos_team_id"), (100 - pl.col("start.yardsToEndzone")).alias("start.yardsToEndzone")
    )

    def status(after):
        return _college_plays(first, after, 2024)["possession_moves"]["changes"][0]

    case = status(swapped)
    assert case["state"] == "switched_sides" and case["changed_context"] == ["start.yardsToEndzone"]
    assert case["retained_actors"] == [dict(role="passer", player_id=4431948), dict(role="receiver", player_id=4693881)]
    for key, reason in (("homeTeamId", "changed_matchup"), ("pos_team_id", "unverified_side")):
        assert status(swapped.with_columns(pl.lit(None, dtype=swapped.schema[key]).alias(key)))["state"] == reason
    assert not _college_plays(data, data.reverse(), 2024)["possession_moves"]["changes"]

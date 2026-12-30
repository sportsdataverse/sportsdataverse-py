"""The weekly report-only box-score check."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_report


def _box(rows: list[tuple[int, int, int]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=["game_id", "team_id", "goals"], orient="row")


def test_grade_leaves_out_games_that_have_no_plays_yet() -> None:
    ours = _box([(1, 10, 3), (1, 11, 2)])
    official = _box([(1, 10, 3), (1, 11, 1), (2, 10, 5), (2, 11, 4)])
    got = box_report.grade({"team": (ours, official, ["goals"])})["team"]
    assert (got["games"], got["games_without_plays"], got["exact_pct"]) == (1, 1, 50.0)


def _table(levels: dict[str, object]) -> str:
    return box_report.markdown({"date": "2027-01-03", "sources": {"X": {"season": 2027, "levels": levels}}})


def test_the_table_shows_everything_that_was_not_graded() -> None:
    ours = _box([(1, 10, 3), (1, 11, 2), (1, 12, 4), (3, 10, 1)])
    official = _box([(1, 10, 9), (1, 10, 3), (1, 11, 2), (2, 10, 5)])
    levels = box_report.grade({"team": (ours, official, ["goals"])})
    assert (
        "| X | 2027 | team | 1 | 100.00% | goals 100.0% | games without plays: 1, games without a box: 1, "
        "repeated official rows: 1, numbers only in our box: 1 |" in _table(levels)
    )


def test_the_weakest_stat_is_not_hidden_by_rows_where_both_sides_are_zero() -> None:
    rows = [(1, t, 5, 0, 0) for t in range(99)]
    cols = ["game_id", "team_id", "hits", "steals", "never"]
    ours = pl.DataFrame([*rows, (1, 99, 5, 0, 0)], schema=cols, orient="row")
    official = pl.DataFrame([*rows, (1, 99, 5, 1, 0)], schema=cols, orient="row")
    got = box_report.grade({"team": (ours, official, cols[2:])})
    assert got["team"]["stats"]["steals"]["exact_pct"] == 99.0
    assert "| 99.00% | steals 0.0% |" in _table(got)


def test_a_box_of_zeros_or_without_numbers_does_not_break_the_table() -> None:
    zeros = _box([(1, 10, 0)])
    assert "| 1 | all 0 |  |  |" in _table(box_report.grade({"team": (zeros, zeros, ["goals"])}))
    empty = zeros.with_columns(goals=pl.lit(None, dtype=pl.Int64))
    got = box_report.grade({"team": (_box([(1, 10, 3), (3, 10, 1)]), empty, ["goals"])})
    assert (
        "| X | 2027 | team | 1 | | | the official box has no numbers, games without a box: 1, "
        "numbers only in our box: 1 |" in _table(got)
    )


def test_grade_says_so_when_no_game_is_on_both_sides() -> None:
    got = box_report.grade({"team": (_box([(1, 10, 3)]), _box([(2, 10, 3)]), ["goals"])})
    assert (
        "| X | 2027 | team | 0 | | | no game is on both sides, games without plays: 1, games without a box: 1 |"
        in _table(got)
    )


def test_newest_season_is_one_every_release_has() -> None:
    plays = ["play_by_play_2026.parquet", "play_by_play_2027.parquet", "play_by_play_2027.csv.gz"]
    assert box_report.newest_season([plays, ["team_box_2026.parquet", "manifest.json"]]) == (
        2026,
        ["play_by_play_2026.parquet", "team_box_2026.parquet"],
        2027,
    )
    with pytest.raises(FileNotFoundError):
        box_report.newest_season([plays, ["team_box_2025.parquet"]])


def test_a_source_that_fails_is_a_row_and_the_run_still_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    good = {"team": (_box([(1, 10, 3)]), _box([(1, 10, 3)]), ["goals"])}

    def load(tags: list[str], folder: Path) -> box_report.SourceBatch:
        if tags == ["gone"]:
            raise FileNotFoundError("no season is in every release")
        if tags == ["panic"]:
            raise pl.exceptions.PanicException("index out of bounds")
        return box_report.SourceBatch(season=2027, newest=2028, frames=[], inputs=[])

    monkeypatch.setattr(box_report, "_load", load)
    monkeypatch.setattr(
        box_report,
        "SOURCES",
        {"Gone": (["gone"], lambda: good), "Panic": (["panic"], lambda: good), "Good": (["good"], lambda: good)},
    )
    assert box_report.main(["--out", str(tmp_path / "r.json")]) == 0
    text = capsys.readouterr().out
    assert "| Gone | | | | | | FileNotFoundError: no season is in every release |" in text
    assert "| Good | 2027 | team | 1 | 100.00% | goals 100.0% | 2028 is not in every release |" in text
    assert "| Panic | | | | | | PanicException: index out of bounds |" in text
    saved = json.loads((tmp_path / "r.json").read_text("utf-8"))
    assert saved["complete"] and saved["sources"]["Good"]["season"] == 2027


def test_every_source_hands_its_files_to_its_function_in_the_order_of_its_tags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = Path(__file__).parent / "fixtures/bball_box_parity"
    files = [captured / f"nba_{kind}.parquet" for kind in ("pbp", "team_box", "player_box")]

    def gh(*args: str) -> str:
        tag = args[2]
        raw = files[tags.index(tag)].read_bytes()
        if args[1] == "view":
            return json.dumps(
                {
                    "assets": [
                        {
                            "name": f"{tag}_2026.parquet",
                            "size": len(raw),
                            "digest": "sha256:" + hashlib.sha256(raw).hexdigest(),
                        }
                    ]
                }
            )
        folder = Path(args[args.index("-D") + 1])
        folder.mkdir(parents=True)
        (folder / args[args.index("-p") + 1]).write_bytes(raw)
        return ""

    monkeypatch.setattr(box_report, "_gh", gh)
    for name, (tags, build) in box_report.SOURCES.items():
        batch = box_report._load(tags, tmp_path / name)
        frames, receipts = batch.frames, batch.inputs
        assert (batch.season, [x["tag"] for x in receipts], batch.newest) == (2026, tags, 2026)
        assert len(frames) == len(tags)
        for i, frame in enumerate(frames):
            assert frame.equals(pl.read_parquet(files[i]))
            assert receipts[i]["rows"] == frame.height
        # each parameter is named after what its release holds
        holds = {"plays": "pbp", "team": "team_box", "player": "er_box", "stats": "player_stats", "box": "player_box"}
        params = build.__code__.co_varnames[: build.__code__.co_argcount]
        assert len(params) == len(tags), name
        assert all(holds[p] in t for p, t in zip(params, tags)), name


def test_credits_the_official_box_leaves_empty_are_reported() -> None:
    ours = pl.DataFrame({"game_id": [1], "team_id": [10], "receptions": [3], "carries": [4], "targets": [5]})
    official = ours.with_columns(carries=pl.lit(None, dtype=pl.Int64), targets=pl.lit(None, dtype=pl.Int64))
    text = _table(box_report.grade({"team": (ours, official, ["receptions", "carries", "targets"])}))
    assert "numbers only in our box: 2, no official numbers: carries, targets |" in text


def test_a_stat_the_official_box_never_fills_counts_unmatched_rows_too() -> None:
    ours = pl.DataFrame({"game_id": [1, 1], "team_id": [10, 11], "goals": [3, 0], "carries": [4, 5]})
    official = pl.DataFrame({"game_id": [1], "team_id": [10], "goals": [3], "carries": [None]}, schema=ours.schema)
    assert box_report.grade({"team": (ours, official, ["goals", "carries"])})["team"]["ours_only"] == 2


def test_a_stopped_run_keeps_what_was_done_and_says_what_was_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    good = {"team": (_box([(1, 10, 3)]), _box([(1, 10, 3)]), ["goals"])}

    def load(tags: list[str], folder: Path) -> box_report.SourceBatch:
        if tags == ["slow"]:
            raise KeyboardInterrupt
        return box_report.SourceBatch(season=2027, newest=2027, frames=[], inputs=[])

    monkeypatch.setattr(box_report, "_load", load)
    monkeypatch.setattr(box_report, "SOURCES", {"Good": (["good"], lambda: good), "Slow": (["slow"], lambda: good)})
    with pytest.raises(KeyboardInterrupt):
        box_report.main(["--out", str(tmp_path / "r.json")])
    table = (tmp_path / "r.md").read_text("utf-8")
    assert "| Good | 2027 | team | 1 | 100.00% |" in table
    assert "| Slow | | | | | | not reached before the run stopped |" in table
    assert json.loads((tmp_path / "r.json").read_text("utf-8"))["complete"] is False


def test_one_miss_in_many_does_not_read_100_percent() -> None:
    n = 30_000
    ours = pl.DataFrame({"game_id": [1] * n, "team_id": range(n), "goals": [1] * n})
    official = ours.with_columns(goals=pl.when(pl.col("team_id") == 0).then(2).otherwise(pl.col("goals")))
    assert "| 99.99% | goals 99.9% |" in _table(box_report.grade({"team": (ours, official, ["goals"])}))


def test_the_nba_and_nfl_boxes_read_the_right_official_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every official column holds a different number, so a swapped one shows."""
    empty = pl.DataFrame()
    monkeypatch.setattr(box_report.src, "stats_v3_box", lambda plays: (empty, empty))
    monkeypatch.setattr(box_report.src, "espn_nfl_box", lambda plays: (empty, empty))
    columns = list(box_report._V3.values())
    team = pl.DataFrame({"game_id": ["1"], "team_id": [10], **{k: [i] for i, k in enumerate(columns)}})
    player = team.with_columns(person_id=pl.lit(7), minutes=pl.lit("12:00"))
    bench = player.with_columns(person_id=pl.lit(8), minutes=pl.lit("0:00"))
    pairs = box_report._v3(empty, team, pl.concat([player, bench]))
    row = pairs["player"][1].row(0, named=True)
    assert pairs["player"][1]["player_id"].to_list() == [7]
    assert (row["fgm"], row["fga"], row["fg3m"], row["oreb"], row["dreb"], row["pf"]) == (1, 2, 3, 7, 8, 13)

    numbers = ["passingYards", "passingTouchdowns", "interceptions", "rushingAttempts", "rushingYards"]
    numbers += ["rushingTouchdowns", "receptions", "receivingYards", "receivingTargets"]
    line = {"game_id": 1, "team_id": 2, "athlete_id": 3, "completions/passingAttempts": "20/30"}
    box = pl.DataFrame(
        [{**line, "category": k, **{x: i for i, x in enumerate(numbers)}} for k in ("passing", "rushing", "receiving")]
    )
    official = box_report._nfl(empty, box)["player"][1].row(0, named=True)
    assert (official["completions"], official["pass_attempts"], official["pass_yards"]) == (20, 30, 0)
    assert (official["carries"], official["rush_yards"], official["receptions"], official["targets"]) == (3, 4, 6, 8)


def test_real_weekly_difference_and_comparability_controls(tmp_path: Path) -> None:
    # ESPN NFL player box vs rebuilt 2026 release, 2026-12-23. Vary only
    # report metadata to exercise the weekly boundary, never infer a floor.
    key = {"game_id": [401872657], "team_id": [25], "player_id": [4696044]}
    official = pl.DataFrame({**key, "rush_yards": [65]})
    rebuilt = pl.DataFrame({**key, "rush_yards": [66]})
    levels = box_report.grade({"player": (rebuilt, official, ["rush_yards"])})
    assert levels["player"]["example"] == {
        "stat": "rush_yards",
        "game_id": 401872657,
        "team_id": 25,
        "player_id": 4696044,
        "official": 65,
        "rebuilt": 66,
    }
    as_text = official.with_columns(pl.col("rush_yards").cast(pl.String))
    assert box_report.grade({"player": (rebuilt, as_text, ["rush_yards"])}) == levels
    name = "ESPN NFL players"
    source = {"season": 2026, "newest": 2026, "levels": levels}
    paths = []
    for day in ("02", "09", "16", "23"):
        path = tmp_path / (day + ".json")
        report = {"date": "2026-12-" + day, "complete": True, "sources": {name: source}}
        path.write_text(json.dumps(report))
        paths.append(path)
    observed = box_report.trend(paths[::-1])
    assert observed[name]["review_eligible"]
    revised = dict(source, credit_rules="partial-credits-v1")
    paths[-1].write_text(json.dumps({**report, "sources": {name: revised}}))
    window = box_report.trend(paths)[name]
    assert window["comparable_weeks"] == 1
    assert window["reports"][-1]["credit_rules"] == "partial-credits-v1"
    paths[-1].write_text(json.dumps(report))
    assert observed[name]["frequent_misses"] == {"player.rush_yards": 4}
    assert observed["PWHL"]["comparable_weeks"] == 0
    assert box_report.trend([paths[0], *paths[2:]])[name]["comparable_weeks"] == 2
    with pytest.raises(ValueError, match="Multiple reports"):
        box_report.trend([*paths, paths[0]])
    paths[-1].write_text(json.dumps({**report, "complete": False}))
    assert box_report.trend(paths)[name]["comparable_weeks"] == 0
    paths[-1].write_text(json.dumps({**report, "sources": {name: {"error": "unreadable"}}}))
    assert box_report.trend(paths)[name]["reports"][-1]["error"] == "unreadable"
    paths[-1].write_text(json.dumps({**report, "sources": {name: {**source, "season": 2025}}}))
    assert box_report.trend(paths)[name]["comparable_weeks"] == 0


def test_runner_attribution_change_restarts_comparable_weeks(tmp_path: Path) -> None:
    # Use the subset of two steals from the same real play in contest 6486554.
    from tools.validation.checks.boxscore_parity_sources import ncaa_baseball_box

    rows = json.loads((Path(__file__).parent / "fixtures" / "ncaa_secondary_runners.json").read_bytes())
    plays = pl.DataFrame(rows, schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)})
    team, player = ncaa_baseball_box(plays.filter(pl.col("contest_id") == "6486554"))
    levels = box_report.grade({"team": (team, team, ["sb"]), "player": (player, player, ["sb"])})
    name = "NCAA baseball"
    source = {"season": 2026, "newest": 2026, "levels": levels}
    paths = []
    for day in ("02", "09", "16", "23"):
        path = tmp_path / (day + ".json")
        report = {"date": "2026-12-" + day, "complete": True, "sources": {name: source}}
        path.write_text(json.dumps(report))
        paths.append(path)
    assert box_report.trend(paths)[name]["review_eligible"]
    output = tmp_path / "aggregate.json"
    assert box_report.main(["--history", *map(str, paths), "--out", str(output)]) == 0
    aggregate = json.loads(output.read_bytes())[name]
    assert aggregate["aggregate_window_complete"] and not aggregate["review_eligible"]
    source["runner_attribution"] = "secondary-clauses-v1"
    paths[-1].write_text(json.dumps(report))
    trend = box_report.trend(paths)[name]
    assert trend["comparable_weeks"] == 1
    assert not trend["review_eligible"]
    assert trend["reports"][-1]["runner_attribution"] == "secondary-clauses-v1"


def test_ambiguous_seasons_and_unverified_downloads_fail_closed(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="ambiguous"):
        box_report.newest_season([["team_box_2026.parquet", "player_box_2026.parquet"]])
    with pytest.raises(FileNotFoundError):
        box_report.newest_season([])
    raw = (Path(__file__).parent / "fixtures/bball_box_parity/nba_team_box.parquet").read_bytes()
    name = "team_box_2026.parquet"
    asset = dict(name=name, size=len(raw), digest="sha256:" + hashlib.sha256(raw).hexdigest())
    folder = tmp_path / "nba"
    folder.mkdir()
    monkeypatch.setattr(box_report, "_gh", lambda *args: None)
    for invalid in [dict(asset, name="../" + name), dict(asset, digest=None), dict(asset, size=True)]:
        with pytest.raises(ValueError):
            box_report._checked_asset("nba", invalid, tmp_path)
    for payload in [raw[:-1], raw[:-1] + bytes([raw[-1] ^ 1])]:
        (folder / name).write_bytes(payload)
        with pytest.raises(ValueError, match="incomplete"):
            box_report._checked_asset("nba", asset, tmp_path)


def test_missing_asset_provenance_stops_before_download(tmp_path, monkeypatch):
    def listing(*args):
        assert args[1] == "view"
        return json.dumps({"assets": [{"name": "team_box_2026.parquet", "size": 10}]})

    monkeypatch.setattr(box_report, "_gh", listing)
    with pytest.raises(ValueError, match="missing size or SHA-256"):
        box_report._load(["team_box"], tmp_path)


@pytest.fixture
def rush_rows():
    capture = json.loads((Path(__file__).parent / "fixtures" / "nfl_box_audit.json").read_bytes())
    return pl.DataFrame(capture["rebuilt"]).select("game_id", "team_id", "player_id", "rush_yards", "rush_tds")


def test_sparse_zeros_are_counted_separately_from_observed_zeros(rush_rows):
    team = rush_rows.drop("player_id")
    player = rush_rows.with_columns(rush_tds=pl.lit(None, dtype=pl.Int64))
    grades = box_report.grade({"team": (team, team, ["rush_tds"]), "player": (player, rush_rows, ["rush_tds"])})
    assert grades["team"]["unobserved_zero_matches"] == 0
    assert grades["player"]["unobserved_zero_matches"] == 2
    assert grades["player"]["missing_rebuilt_values"] == 2
    assert "zero matches without a rebuilt value: 2" in _table(grades)


def test_absent_keys_are_visible_even_with_matching_zeros(rush_rows):
    shifted = rush_rows.with_columns(player_id=pl.col("player_id").reverse())
    result = box_report.grade({"player": (shifted, rush_rows, ["rush_tds"])})["player"]
    assert result["official_only_rows"] == result["rebuilt_only_rows"] == 2
    assert result["missing_rebuilt_values"] == 0
    assert result["exact_pct"] == 100.0 and result["unobserved_zero_matches"] == 2


def test_repeated_rows_with_different_credits_break_the_window(rush_rows, tmp_path):
    name = "ESPN NFL players"
    path = tmp_path / "weekly.json"
    corrected = rush_rows.head(1).with_columns(rush_yards=pl.lit(65, dtype=pl.Int64))
    for extra, conflicts in ((rush_rows.head(1), 0), (corrected, 1)):
        box = pl.concat([extra, rush_rows])
        levels = box_report.grade({"player": (rush_rows, box, ["rush_yards"])})
        assert levels["player"]["repeated_rows"] == 1
        assert levels["player"]["conflicting_keys"] == conflicts
        source = {"season": 2026, "newest": 2026, "levels": levels}
        path.write_text(json.dumps({"date": "2026-12-23", "complete": True, "sources": {name: source}}))
        assert box_report.trend([path])[name]["comparable_weeks"] == 1 - conflicts


@pytest.mark.parametrize("missing", [True, False])
def test_bad_player_keys_do_not_hide_team_results(rush_rows, missing):
    if missing:
        player = rush_rows.with_columns(player_id=pl.lit(" "))
    else:
        player = pl.concat([rush_rows, rush_rows.head(1)])
    team = rush_rows.drop("player_id")
    levels = box_report.grade({"team": (team, team, ["rush_yards"]), "player": (player, rush_rows, ["rush_yards"])})
    assert levels["team"]["games"] == 2
    assert "error" in levels["player"]
    assert levels["player"]["error"] in _table(levels)


def test_equal_game_counts_must_describe_the_same_games(rush_rows, tmp_path):
    team, player = rush_rows.head(1).drop("player_id"), rush_rows.tail(1)
    levels = box_report.grade({"team": (team, team, ["rush_yards"]), "player": (player, player, ["rush_yards"])})
    assert not box_report._comparable_counts(levels)
    assert levels["team"]["games_only_at_level"] == [401872657]
    assert levels["player"]["games_only_at_level"] == [401873053]
    assert "games only at this level: 1" in _table(levels)
    path = tmp_path / "weekly.json"
    name = next(name for name in box_report.SOURCES if name != "ESPN NFL players")
    source = {"season": 2026, "newest": 2026, "levels": levels}
    path.write_text(json.dumps({"date": "2026-12-23", "complete": True, "sources": {name: source}}))
    assert box_report.trend([path])[name]["comparable_weeks"] == 0


def test_unjoinable_player_keys_preserve_other_levels(rush_rows):
    team = rush_rows.drop("player_id")
    floats = rush_rows.with_columns(pl.col("player_id").cast(pl.Float64))
    text = rush_rows.with_columns(pl.col("player_id").cast(pl.String))
    for ours, box in ((team, rush_rows), (floats, floats), (text, rush_rows)):
        levels = box_report.grade({"team": (team, team, ["rush_yards"]), "player": (ours, box, ["rush_yards"])})
        assert levels["team"]["games"] == 2
        assert "error" in levels["player"]


def test_archived_coverage_checks_allow_legacy_but_reject_partial_counts(rush_rows):
    from tools.validation.box_history import _check_grade

    level = box_report.grade({"player": (rush_rows, rush_rows, ["rush_yards", "rush_tds"])})["player"]
    _check_grade("player", level)
    for changed in (
        dict(level, unobserved_zero_matches=3),
        dict(level, missing_rebuilt_values=False),
        dict(level, conflicting_keys=1),
        dict(level, games_only_at_level=[401872657, 401872657]),
    ):
        with pytest.raises(ValueError, match="coverage"):
            _check_grade("player", changed)
    del level["rebuilt_only_rows"]
    with pytest.raises(ValueError, match="coverage"):
        _check_grade("player", level)


def test_bad_statistics_are_isolated_per_level(rush_rows):
    team = rush_rows.drop("player_id")
    for bad, stats, why in [
        (rush_rows, [], "missing statistic"),
        (rush_rows, ["rush_yards"] * 2, "overlapping"),
        (rush_rows, ["game_id"], "overlapping"),
        (rush_rows.drop("rush_yards"), ["rush_yards"], "missing"),
        (rush_rows.with_columns(rush_yards=pl.lit(False)), ["rush_yards"], "type"),
        (rush_rows.with_columns(rush_yards=pl.col("rush_yards") + 0.5), ["rush_yards"], "whole number"),
        (rush_rows.with_columns(rush_yards=pl.lit(float("inf"))), ["rush_yards"], "whole number"),
    ]:
        for pair in [(bad, rush_rows), (rush_rows, bad)]:
            result = box_report.grade({"player": (*pair, stats), "team": (team, team, ["rush_yards"])})
            assert why in result["player"]["error"]
            assert result["team"]["games"] == 2

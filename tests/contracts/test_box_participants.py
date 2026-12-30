"""Independent participant and additive team checks using published ESPN boxes."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_audit as qa

FIX = Path(__file__).parent / "fixtures/bball_box_parity"
KEYS = ["game_id", "team_id", "player_id"]
STATS = ["points", "assists"]


def _panel(league="mbb"):
    players = (
        pl.read_parquet(FIX / f"{league}_player_box.parquet")
        .filter(~pl.col("did_not_play"))
        .rename({"athlete_id": "player_id"})
        .select(*KEYS, *STATS)
    )
    teams = pl.read_parquet(FIX / f"{league}_team_box.parquet").select(
        "game_id", "team_id", "assists", points=pl.col("team_score")
    )
    return players, teams


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_recorded_lines_reconcile_without_relying_on_order(league):
    players, teams = _panel(league)
    assert qa.audit(
        players.reverse(), players, STATS, player=True, expected_keys=players.select(KEYS), team_totals=teams.reverse()
    ).is_empty()


def test_two_files_can_omit_the_same_team():
    _, teams = _panel()
    single = teams.slice(1)
    gaps = qa.audit(single, single, STATS, expected_keys=teams.select(KEYS[:2]))
    assert set(gaps["kind"]) == {"missing_rebuilt_participant", "missing_official_participant"}
    assert gaps.select(KEYS[:2]).unique().rows() == teams.head(1).select(KEYS[:2]).rows()
    extra = qa.audit(teams, teams, STATS, expected_keys=single.select(KEYS[:2]))
    assert set(extra["kind"]) == {"unexpected_rebuilt_participant", "unexpected_official_participant"}
    empty = qa.audit(single.clear(), single.clear(), STATS, expected_keys=teams.select(KEYS[:2]))
    assert empty.height == 2 * teams.height


def test_missing_scoreless_player_invalidates_only_that_side(tmp_path, capsys):
    players, teams = _panel()
    zero = players.filter(points=0).head(1)
    assert zero.height == 1
    remaining = players.join(zero, on=KEYS, how="anti")
    output = tmp_path / "report.parquet"
    args = ["--out", str(output), "--player", "--stats", *STATS]
    for name, frame in [
        ("expected-keys", players.select(KEYS)),
        ("team-totals", teams),
        ("rebuilt", remaining),
        ("official", remaining),
        ("expected", teams.select("game_id").unique()),
    ]:
        path = tmp_path / f"{name}.parquet"
        frame.write_parquet(path)
        args.extend(["--" + name, str(path)])
    assert qa.main(args) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["team_totals_checked"] and report["participants_checked"] and report["schedule_checked"]
    assert report["findings"] == {
        "missing_official_participant": 1,
        "missing_rebuilt_participant": 1,
        "unverified_official_sum": 2,
        "unverified_rebuilt_sum": 2,
    }
    rows = pl.read_parquet(output)
    assert rows.select(KEYS[:2]).unique().rows() == zero.select(KEYS[:2]).rows()
    assert rows.filter(pl.col("kind").str.starts_with("unverified"))["rebuilt"].null_count() == 4


def test_identical_but_wrong_scores_can_be_seen_in_both_inputs():
    players, teams = _panel()
    wrong = players.with_columns(points=pl.col("points") + 1)
    findings = qa.audit(wrong, wrong, STATS, player=True, expected_keys=players, team_totals=teams)
    assert findings.height == 2 * teams.height
    assert set(findings["stat"]) == {"points"}
    assert set(findings["kind"]) == {"rebuilt_sum_difference", "official_sum_difference"}
    assert findings["player_id"].null_count() == findings.height
    assert findings["rebuilt"].null_count() == findings["official"].null_count() == 0


@pytest.mark.parametrize("damage", ["null", "fractional", "duplicate", "invalid_id"])
def test_withhold_only_unsupported_sums(damage):
    players, teams = _panel()
    line = players.head(1)
    if damage == "duplicate":
        damaged = pl.concat([players, line])
    else:
        if damage == "invalid_id":
            line = line.with_columns(player_id=pl.lit(None))
        else:
            line = line.with_columns(assists=pl.lit(None if damage == "null" else 1.5))
        damaged = pl.concat([line, players.slice(1)], how="vertical_relaxed")
    findings = qa.audit(damaged, players, STATS, player=True, expected_keys=players, team_totals=teams)
    assert not findings.filter(pl.col("kind").str.ends_with("sum_difference")).height
    sums = findings.filter(kind="unverified_rebuilt_sum")
    assert set(sums["stat"]) == (set(STATS) if damage in ("duplicate", "invalid_id") else {"assists"})
    assert not findings.filter(kind="unverified_official_sum").height


def test_references_must_be_unambiguous_and_scoped_to_the_same_finals():
    players, teams = _panel()
    for roster in [players.clear(), pl.concat([players, players.head(1)]), players.with_columns(team_id=pl.lit(None))]:
        with pytest.raises(ValueError, match="unique valid keys"):
            qa.audit(players, players, STATS, player=True, expected_keys=roster)
    with pytest.raises(TypeError, match="key types"):
        qa.audit(
            players,
            players,
            STATS,
            player=True,
            expected_keys=players.with_columns(team_id=pl.col("team_id").cast(pl.String)),
        )
    with pytest.raises(ValueError, match="different games"):
        qa.audit(players, players, STATS, player=True, expected_keys=players, expected=teams.select("game_id").head(1))
    with pytest.raises(ValueError, match="require dense"):
        qa.audit(players, players, STATS, player=True, team_totals=teams)
    with pytest.raises(ValueError, match="unique valid keys"):
        qa.audit(
            players, players, STATS, player=True, expected_keys=players, team_totals=pl.concat([teams, teams.head(1)])
        )
    rows = qa.audit(players, players, STATS, player=True, expected_keys=players, team_totals=teams.slice(1))
    assert rows["kind"].to_list() == ["missing_team_total"]


@pytest.mark.parametrize("key", ["team_id", "game_id"])
@pytest.mark.parametrize("blank", [None, "  "])
def test_unassigned_line_withholds_the_smallest_known_scope(key, blank):
    players, teams = _panel()
    if blank is not None:
        players = players.with_columns(pl.col(key).cast(pl.String))
        teams = teams.with_columns(pl.col(key).cast(pl.String))
    bad = players.head(1).with_columns(pl.lit(blank, dtype=players.schema[key]).alias(key))
    result = qa.audit(pl.concat([players, bad]), players, STATS, player=True, expected_keys=players, team_totals=teams)
    blocked = result.filter(kind="unverified_rebuilt_sum")
    assert blocked.height == (2 if key == "team_id" else teams.height) * len(STATS)
    assert "unverified_official_sum" not in result["kind"]


def test_bad_team_stat_does_not_hide_other_sums():
    players, teams = _panel()
    changed = teams.with_columns(assists=pl.lit(None), points=pl.col("points") + 1)
    result = qa.audit(players, players, STATS, player=True, expected_keys=players, team_totals=changed)
    for name in ("official", "rebuilt"):
        assert result.filter(kind=f"unverified_{name}_sum", stat="assists").height == teams.height
        assert result.filter(kind=f"{name}_sum_difference", stat="points").height == teams.height

"""Exercise NCAA name alignment on both original weekly captures and damaged copies."""

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.validation.box_batter_identity import align
from tools.validation.checks import boxscore_parity_sources as src

ROOT = Path(__file__).parent / "fixtures/weekly_box_examples"
SHORT, FULL = "pimentelgue", "pimentelguerrero"
NAME = "Luis Pimentel-Guerrero"
Frames = tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]


@pytest.fixture(scope="module")
def frames() -> Frames:
    plays = pl.read_parquet(ROOT / "ncaa_baseball_pbp.parquet")
    stats = pl.read_parquet(ROOT / "ncaa_baseball_player_stats.parquet")
    tokens = plays.select("contest_id", "batting", "batter", "scoring_runners")
    _, rebuilt = src.ncaa_baseball_box(plays)
    _, official = src.ncaa_baseball_official_box(stats)
    return tokens, stats, src.align_ncaa_suffixes(tokens, stats, rebuilt, official), official


def test_only_the_captured_batter_key_changes(frames: Frames) -> None:
    tokens, stats, rebuilt, official = frames
    assert tokens.filter(contest_id="6437824", batting="Sacramento St.", batter="Pimentel-Gue").height == 4
    fixed = align(*frames)
    side = fixed.filter(game_id="6437824", team_id="Sacramento St.", player_id=FULL)
    assert side.select("ab", "k", "bb").row(0) == (3, 3, 1)
    assert_frame_equal(fixed, rebuilt.with_columns(pl.col("player_id").replace(SHORT, FULL)))
    assert_frame_equal(align(tokens, stats, fixed, official), fixed)
    # No value from the official counts can drive the rename, even if the counts disagree.
    keys = official.select("game_id", "team_id", "player_id")
    assert_frame_equal(align(tokens, stats, rebuilt, keys), fixed)
    assert_frame_equal(align(tokens, stats, rebuilt, official.with_columns(ab=pl.lit(99))), fixed)
    assert fixed.filter(game_id="6483552", team_id="Troy")["ab"].sum() == 30
    assert official.filter(game_id="6483552", team_id="Troy")["ab"].sum() == 29


@pytest.mark.parametrize("raw", ["PimentelGue", "Pimentel-Gue,", "Pimentel-Gu", "Pimentel-Gue ", "Pimentel-Gue,L"])
def test_only_the_exact_clipped_surname_qualifies(frames: Frames, raw: str) -> None:
    tokens, stats, rebuilt, official = frames
    altered = tokens.with_columns(pl.col("batter").replace("Pimentel-Gue", raw))
    assert_frame_equal(align(altered, stats, rebuilt, official), rebuilt)


@pytest.mark.parametrize("peer", ["Pimentel-Gue", "Pimentel-Guerrero", "PimentelGuerra"])
def test_roster_collisions_count_even_when_omitted_from_official_box(frames: Frames, peer: str) -> None:
    tokens, stats, rebuilt, official = frames
    extra = stats.filter(name=NAME, category="batting").with_columns(name=pl.lit("Juan " + peer))
    assert extra.height == 1
    # Duplicate peers are dropped by the reducer. They must still veto the apparent match.
    crowded = pl.concat([stats, extra, extra])
    assert_frame_equal(align(tokens, crowded, rebuilt, official), rebuilt)


def test_roster_needs_the_same_school_game_and_a_complete_name(frames: Frames) -> None:
    tokens, stats, rebuilt, official = frames
    row = stats.filter(name=NAME)
    rest = stats.filter(pl.col("name").ne_missing(NAME))
    for changed in (
        row.with_columns(team_id=pl.lit("8268703")),
        row.with_columns(contest_id=pl.lit("6483552")),
        row.with_columns(name=pl.lit("Pimentel-Guerrero")),
        row.with_columns(name=pl.lit("L. Pimentel-Guerrero")),
        row.with_columns(name=pl.lit("Luis PimentelGuerrero")),
        row.with_columns(name=pl.lit(None, dtype=pl.String)),
    ):
        assert_frame_equal(align(tokens, pl.concat([rest, changed]), rebuilt, official), rebuilt)


@pytest.mark.parametrize("other", ["Pimentel-Gue,Al", "PimentelGue", "Pimentel-Guerrero", "Pimentel-Guerra"])
def test_conflicting_runner_or_batter_vetoes_rename(frames: Frames, other: str) -> None:
    tokens, stats, rebuilt, official = frames
    line = tokens.filter(batter="Pimentel-Gue").head(1)
    runner = line.with_columns(scoring_runners=pl.lit([other]))
    batter = line.with_columns(batter=pl.lit(other))
    for added in (runner, batter):
        assert_frame_equal(align(pl.concat([tokens, added]), stats, rebuilt, official), rebuilt)


def test_no_overwrites_or_missing_evidence(frames: Frames) -> None:
    tokens, stats, rebuilt, official = frames
    target = official.filter(player_id=FULL)
    source = rebuilt.filter(player_id=SHORT)
    for left, right in (
        (rebuilt.vstack(source.with_columns(player_id=pl.lit(FULL))), official),
        (rebuilt.vstack(source), official),
        (rebuilt, official.vstack(target)),
        (rebuilt, official.vstack(target.with_columns(player_id=pl.lit(SHORT)))),
        (rebuilt, official.filter(pl.col("player_id") != FULL)),
    ):
        assert_frame_equal(align(tokens, stats, left, right), left)
    assert_frame_equal(align(tokens.drop("scoring_runners"), stats, rebuilt, official), rebuilt)
    missing = tokens.with_columns(scoring_runners=pl.lit(None, dtype=pl.List(pl.String)))
    assert_frame_equal(align(missing, stats, rebuilt, official), rebuilt)
    assert_frame_equal(align(tokens, stats.drop("position"), rebuilt, official), rebuilt)


def test_unassigned_batting_peer_vetoes_expansion(frames: Frames) -> None:
    tokens, stats, rebuilt, official = frames
    peer = stats.filter(name=NAME, category="batting").with_columns(
        team_id=pl.lit(None, dtype=stats.schema["team_id"]), name=pl.lit("Juan Pimentel-Guerra")
    )
    assert_frame_equal(align(tokens, stats.vstack(peer), rebuilt, official), rebuilt)


def test_incompatible_identity_columns_leave_the_box_untouched(frames: Frames) -> None:
    tokens, stats, rebuilt, official = frames
    target_school = stats.filter(name=NAME, category="batting")["team_id"].item()
    blank_key = stats.with_columns(team_id=pl.col("team_id").cast(pl.String).replace(str(target_school), " "))
    for raw, roster, left, right in (
        (tokens, blank_key, rebuilt, official),
        (tokens.with_columns(batting=pl.lit(4)), stats, rebuilt, official),
        (tokens, stats.with_columns(category=pl.lit(1)), rebuilt, official),
        (tokens, stats.with_columns(team_id=pl.lit(True)), rebuilt, official),
        (tokens, stats, rebuilt.with_columns(game_id=pl.lit(6437824)), official),
        (tokens, stats, rebuilt, official.with_columns(team_id=pl.lit(26))),
    ):
        assert_frame_equal(align(raw, roster, left, right), left)


@pytest.mark.parametrize("bad", [None, "", "PIMENTELGUE", "pimentel-gue"])
def test_damaged_peer_in_either_box_cannot_be_ignored(frames: Frames, bad: str | None) -> None:
    tokens, stats, rebuilt, official = frames
    peer = pl.lit(bad, dtype=pl.String)
    left = rebuilt.vstack(rebuilt.filter(player_id=SHORT).with_columns(player_id=peer))
    right = official.vstack(official.filter(player_id=FULL).with_columns(player_id=peer))
    assert_frame_equal(align(tokens, stats, left, official), left)
    assert_frame_equal(align(tokens, stats, rebuilt, right), rebuilt)


@pytest.mark.parametrize("bad", [None, "  ", "-,-", "123"])
def test_unreadable_runner_is_not_an_empty_runner_list(frames: Frames, bad: str | None) -> None:
    tokens, stats, rebuilt, official = frames
    damaged = (
        tokens.filter(batter="Pimentel-Gue")
        .head(1)
        .with_columns(scoring_runners=pl.lit(["Pimentel-Gue", bad], dtype=pl.List(pl.String)))
    )
    assert_frame_equal(align(tokens.vstack(damaged), stats, rebuilt, official), rebuilt)


@pytest.mark.parametrize("side", [None, "   "])
def test_unassigned_peer_only_blocks_the_same_game_and_prefix(frames: Frames, side: str | None) -> None:
    tokens, stats, rebuilt, official = frames
    damaged = tokens.filter(batter="Pimentel-Gue").head(1).with_columns(batting=pl.lit(side, dtype=pl.String))
    runner = damaged.with_columns(batter=pl.lit(None, dtype=pl.String), scoring_runners=pl.lit(["Pimentel-Guerrero"]))
    batter = damaged.with_columns(
        batter=pl.lit("Pimentel-Guerra"), scoring_runners=pl.lit(None, dtype=pl.List(pl.String))
    )
    for peer in (batter, runner):
        assert_frame_equal(align(tokens.vstack(peer), stats, rebuilt, official), rebuilt)
        other = peer.with_columns(contest_id=pl.lit("6483552"))
        assert_frame_equal(align(tokens.vstack(other), stats, rebuilt, official), align(*frames))


def test_extra_source_columns_cannot_supply_or_overwrite_a_name(frames: Frames) -> None:
    tokens, stats, rebuilt, official = frames
    annotated = tokens.with_columns(game_id=pl.lit("other"), team_id=pl.lit("other"))
    left = rebuilt.with_columns(target=pl.lit("unrelated"), target_right=pl.lit(12)).reverse()
    fixed = align(annotated, stats, left, official)
    assert_frame_equal(fixed, left.with_columns(pl.col("player_id").replace(SHORT, FULL)))

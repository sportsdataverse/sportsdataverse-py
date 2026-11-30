"""``coalesce_participants`` accepts the dtypes a caller-supplied row list infers (audit #27 follow-up)."""

import polars as pl

from sportsdataverse.football.play_participants import coalesce_participants


def test_row_list_dtypes_keep_the_participant_ids():
    """All-null names infer as Null / List(Null) and play_id can be text; neither may drop the join."""
    plays = pl.DataFrame(
        {
            "id": [11, 12],
            "receiver_player_name": ["A.Catch", "B.Catch"],
            "receiver_player_id": [None, 456.0],  # a float id from a pandas round trip
            "sack_player_name2": [None, None],
        },
        schema_overrides={"receiver_player_id": pl.Float64, "sack_player_name2": pl.Utf8},
    )
    parts = pl.from_dicts(
        [
            {"play_id": "11", "receiver_player_name": None, "receiver_player_id": "55", "sacked_by_player_names": []},
            {
                "play_id": "12",
                "receiver_player_name": None,
                "receiver_player_id": None,
                "sacked_by_player_names": [None],
            },
        ],
        infer_schema_length=None,
    )
    assert parts.schema["receiver_player_name"] == pl.Null and parts.schema["play_id"] == pl.Utf8
    out = coalesce_participants(plays, parts, prefer_ids=True)
    assert out["receiver_player_id"].to_list() == ["55", "456"]
    assert out["receiver_player_name"].to_list() == ["A.Catch", "B.Catch"]


def test_a_nan_existing_id_does_not_drop_the_join():
    plays = pl.DataFrame({"id": [11], "receiver_player_name": ["A.Catch"], "receiver_player_id": [float("nan")]})
    parts = pl.DataFrame({"play_id": [11], "receiver_player_name": ["A. Catch"], "receiver_player_id": ["55"]})
    out = coalesce_participants(plays, parts, prefer_ids=True)
    assert out["receiver_player_id"].to_list() == ["55"]


def test_an_id_column_without_its_name_column_is_still_preferred():
    """CodeRabbit on #1398: id-only participant columns must not be skipped because the name column is absent."""
    plays = pl.DataFrame({"id": [11], "receiver_player_name": ["A.Catch"], "receiver_player_id": [None]})
    parts = pl.DataFrame({"play_id": [11], "receiver_player_id": ["55"]})
    assert coalesce_participants(plays, parts, prefer_ids=True)["receiver_player_id"].to_list() == ["55"]

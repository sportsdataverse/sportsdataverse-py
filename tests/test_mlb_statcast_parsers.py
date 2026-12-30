from __future__ import annotations
from pathlib import Path
import polars as pl
import pytest

FIX = Path(__file__).resolve().parent / "fixtures" / "mlb_statcast"


def test_csv_to_frame_snake_cases_and_rows():
    from sportsdataverse.mlb.mlb_statcast_parsers import _csv_to_frame

    df = _csv_to_frame((FIX / "search_small.csv").read_text())
    assert isinstance(df, pl.DataFrame)
    assert df.height == 2
    for c in ("pitch_type", "game_date", "release_speed", "player_name", "events"):
        assert c in df.columns


def test_csv_to_frame_empty_is_zero_rows():
    from sportsdataverse.mlb.mlb_statcast_parsers import _csv_to_frame

    df = _csv_to_frame("")
    assert isinstance(df, pl.DataFrame) and df.height == 0


def test_html_script_json_extracts_var():
    from sportsdataverse.mlb.mlb_statcast_parsers import _html_script_json

    html = (FIX / "player_page.html").read_text()
    blob = _html_script_json(html, "serverVals")
    # Savant serializes playerId as a string in serverVals.
    assert str(blob.get("playerId")) == "592450"
    # Real Savant player pages embed array-valued sections (statcast, …), not a `rows` key.
    assert isinstance(blob["statcast"], list) and "xwoba" in blob["statcast"][0]


def test_html_script_json_missing_returns_empty():
    from sportsdataverse.mlb.mlb_statcast_parsers import _html_script_json

    assert _html_script_json("<html></html>", "serverVals") == {}


def test_html_script_json_handles_nested_objects():
    """Balanced-brace decoder handles nested objects and no-semicolon terminator.

    The old non-greedy regex required a trailing ';' — Baseball Savant omits it
    in some payloads, causing a silent {} return.  raw_decode handles both cases.
    """
    from sportsdataverse.mlb.mlb_statcast_parsers import _html_script_json

    # Semicoloned form — was accidentally handled by old regex
    html_semi = '<script>var serverVals = {"playerId": 1, "stats": {"hr": 30, "avg": 0.31}, "ok": true};</script>'
    blob = _html_script_json(html_semi, "serverVals")
    assert blob["stats"]["hr"] == 30
    assert blob["ok"] is True

    # No-semicolon form — old regex returned {} (silent data loss); new code must succeed
    html_no_semi = 'var serverVals = {"playerId":592450,"stats":{"hr":30},"rows":[{"metric":"xwoba"}]}'
    blob2 = _html_script_json(html_no_semi, "serverVals")
    assert blob2["stats"]["hr"] == 30
    assert blob2["rows"][0]["metric"] == "xwoba"


def test_parse_leaderboard_csv():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    df = parse_mlb_statcast_leaderboard((FIX / "leaderboard_xstats.csv").read_text())
    assert df.height == 1 and "xwoba" in df.columns


def test_parse_leaderboard_real_capture():
    """Real Savant CSV (catcher-stance, captured) parses + snake-cases."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    df = parse_mlb_statcast_leaderboard((FIX / "leaderboard_catcher_stance.csv").read_text())
    assert df.height == 7  # one row per season in the capture
    for c in ("name", "year", "knee_down_pct", "one_knee_framing_rv"):
        assert c in df.columns


def test_parse_leaderboard_non_str_is_empty():
    """A dict (JSON) payload — wrong shape for a CSV parser — yields zero rows, not a raise."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    df = parse_mlb_statcast_leaderboard({"not": "csv"})
    assert isinstance(df, pl.DataFrame) and df.height == 0


def test_parse_gamefeed_pitches():
    """Real /gf payload: one row per pitch from team_home + team_away."""
    import json

    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_gamefeed

    payload = json.loads((FIX / "gamefeed.json").read_text())
    df = parse_mlb_statcast_gamefeed(payload)
    # fixture trims each side to 2 pitches -> 4 rows
    assert df.height == 4 and "pitch_type" in df.columns and "start_speed" in df.columns


def test_parse_gamefeed_falls_back_to_exit_velocity():
    """When team_home/away are absent, fall back to the exit_velocity array."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_gamefeed

    df = parse_mlb_statcast_gamefeed({"exit_velocity": [{"pitch_type": "FF", "launch_speed": "101.2"}]})
    assert df.height == 1 and "pitch_type" in df.columns


def test_parse_gamefeed_empty_is_zero_rows():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_gamefeed

    assert parse_mlb_statcast_gamefeed({}).height == 0
    assert parse_mlb_statcast_gamefeed("not a dict").height == 0


def test_parse_html_leaderboard_extracts_data_array():
    """The fielding-run-value / park-factors leaderboards embed `const data = [...]`."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_html_leaderboard

    html = '<html><body><script> const data = [{"name":"x","frv":3.2,"n":{"a":1}}]; </script></body></html>'
    df = parse_mlb_statcast_html_leaderboard(html)
    assert df.height == 1 and "frv" in df.columns and "n_a" in df.columns
    # word-boundary anchor: must not latch onto `methods_data = [...]`
    html2 = '<script>var methods_data = [{"bogus":1}]; const data = [{"name":"y","frv":1.0}];</script>'
    df2 = parse_mlb_statcast_html_leaderboard(html2)
    assert df2.height == 1 and df2["name"][0] == "y"


def test_parse_html_leaderboard_types_the_numbers():
    """Savant quotes the numbers of its park-factors page; they come back as numbers, names stay text."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_html_leaderboard

    df = parse_mlb_statcast_html_leaderboard((FIX / "leaderboard_park_factors.html").read_text(encoding="utf-8"))
    assert df.height == 3
    assert df.schema["index_runs"] == pl.Int64 and df.schema["venue_id"] == pl.Int64
    assert df.schema["venue_name"] == pl.String and df.schema["year_range"] == pl.String


def test_parse_html_leaderboard_missing_is_zero_rows():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_html_leaderboard

    assert parse_mlb_statcast_html_leaderboard("<html></html>").height == 0


def test_parse_schedule_one_row_per_game():
    """Real /schedule payload flattens schedule.dates[].games[] to one row per game."""
    import json

    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_schedule

    payload = json.loads((FIX / "schedule.json").read_text())
    df = parse_mlb_statcast_schedule(payload)
    assert df.height == 2 and "game_pk" in df.columns and "official_date" in df.columns


def test_parse_schedule_empty_is_zero_rows():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_schedule

    assert parse_mlb_statcast_schedule({}).height == 0
    assert parse_mlb_statcast_schedule({"schedule": {"dates": []}}).height == 0
    assert parse_mlb_statcast_schedule("not a dict").height == 0


def test_parse_player_from_html():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_player

    # Default section "statcast" -> seasonal aggregate; fixture trims to 2 rows.
    df = parse_mlb_statcast_player((FIX / "player_page.html").read_text())
    assert df.height == 2 and "xwoba" in df.columns and "exit_velocity_avg" in df.columns


def test_parse_player_missing_section_is_zero_rows():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_player

    html = (FIX / "player_page.html").read_text()
    assert parse_mlb_statcast_player(html, section="does_not_exist").height == 0
    assert parse_mlb_statcast_player("<html></html>").height == 0


# MLBAM integer id columns of a Savant search CSV (confirmed against the real header).
_SEARCH_ID_COLS = ("batter", "pitcher", "on_1b", "on_2b", "on_3b", *(f"fielder_{i}" for i in range(2, 10)), "game_pk")
_SEARCH_HEAD = FIX / "search_2024-06-15_head.csv"


def test_parse_search_real_capture_ids_are_int64_exact():
    """Real Savant search CSV: runner ids blank on empty bases must be Int64 (null), not Float64 660271.0."""
    from io import StringIO

    import pandas as pd

    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_search

    text = _SEARCH_HEAD.read_text(encoding="utf-8")
    df = parse_mlb_statcast_search(text)
    assert df.shape == (46, 119)
    for col in _SEARCH_ID_COLS:
        assert df.schema[col] == pl.Int64, f"{col} is {df.schema[col]}"
    # blank -> null, value -> exact integer (bases-loaded pitch, game 745329 AB 44 pitch 2)
    assert [df[c].null_count() for c in ("on_1b", "on_2b", "on_3b")] == [26, 35, 43]
    row = df.filter((pl.col("game_pk") == 745329) & (pl.col("at_bat_number") == 44) & (pl.col("pitch_number") == 2))
    assert row.select("on_1b", "on_2b", "on_3b").row(0) == (656305, 671218, 596103)
    # every non-id column keeps the dtype a plain CSV read gives it (e.g. all-null sv_id stays Float64)
    base = pl.from_pandas(pd.read_csv(StringIO(text)))
    assert {c: t for c, t in df.schema.items() if c not in _SEARCH_ID_COLS} == {
        c: t for c, t in base.schema.items() if c not in _SEARCH_ID_COLS
    }
    pdf = parse_mlb_statcast_search(text, return_as_pandas=True)
    assert {c: str(pdf[c].dtype) for c in _SEARCH_ID_COLS} == dict.fromkeys(_SEARCH_ID_COLS, "Int64")
    assert pdf["on_1b"].isna().sum() == 26


def test_parse_search_non_integral_id_is_not_truncated():
    """A non-integral value in an id column is surfaced (warning, column left as-is), never floored."""
    import csv
    import io
    import warnings

    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_search

    # Mutate ONE on_1b cell of the real capture to a non-integral value.
    rows = list(csv.reader(io.StringIO(_SEARCH_HEAD.read_text(encoding="utf-8"))))
    idx = rows[0].index("on_1b")
    target = next(r for r in rows[1:] if r[idx])
    target[idx] = target[idx] + ".5"
    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerows(rows)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df = parse_mlb_statcast_search(buf.getvalue())
    hits = [w for w in caught if issubclass(w.category, UserWarning) and "on_1b" in str(w.message)]
    assert len(hits) == 1 and hits[0].filename == __file__  # once, attributed to the caller's line
    assert df.schema["on_1b"] == pl.Float64
    assert float(target[idx]) in df["on_1b"].to_list()
    assert df.schema["on_2b"] == pl.Int64 and df.schema["batter"] == pl.Int64


def test_gamefeed_and_search_agree_game_pk_is_int64():
    """Real /gf JSON carries ``"game_pk": "745444"`` (a string); the search CSV carries an int.

    Both parsers pin the MLBAM id columns to Int64 so a gamefeed<->search join on
    game_pk never hits a String-vs-Int64 schema mismatch.
    """
    import json

    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_gamefeed, parse_mlb_statcast_search

    gf = parse_mlb_statcast_gamefeed(json.loads((FIX / "gamefeed.json").read_text()))
    search = parse_mlb_statcast_search(_SEARCH_HEAD.read_text(encoding="utf-8"))
    for col in ("game_pk", "batter", "pitcher"):
        assert gf.schema[col] == search.schema[col] == pl.Int64, (col, gf.schema[col], search.schema[col])
    assert gf["game_pk"].unique().to_list() == [745444]
    pdf = parse_mlb_statcast_gamefeed(json.loads((FIX / "gamefeed.json").read_text()), return_as_pandas=True)
    assert str(pdf["game_pk"].dtype) == "Int64" and pdf["game_pk"].tolist() == [745444] * 4


def test_gamefeed_non_numeric_game_pk_is_left_as_read_and_warned():
    """A non-numeric id string is surfaced (warning, column left as read), never coerced to null."""
    import json
    import warnings

    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_gamefeed

    payload = json.loads((FIX / "gamefeed.json").read_text())
    payload["team_home"][0]["game_pk"] = "not-a-pk"
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df = parse_mlb_statcast_gamefeed(payload)
    hits = [w for w in caught if issubclass(w.category, UserWarning) and "game_pk" in str(w.message)]
    assert len(hits) == 1 and hits[0].filename == __file__
    assert df.schema["game_pk"] == pl.String and "not-a-pk" in df["game_pk"].to_list()
    assert df.schema["batter"] == pl.Int64


def test_header_only_csv_keeps_the_documented_columns():
    """Savant answers a no-data query with the header row only: 0 rows WITH the 119 columns, ids Int64."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_search

    text = _SEARCH_HEAD.read_text(encoding="utf-8")
    header_only = text.splitlines()[0] + "\n"
    full = parse_mlb_statcast_search(text)
    df = parse_mlb_statcast_search(header_only)
    assert df.shape == (0, 119) and df.columns == full.columns
    assert {c: df.schema[c] for c in _SEARCH_ID_COLS} == dict.fromkeys(_SEARCH_ID_COLS, pl.Int64)
    pdf = parse_mlb_statcast_search(header_only, return_as_pandas=True)
    assert pdf.shape == (0, 119) and list(pdf.columns) == full.columns
    assert {c: str(pdf[c].dtype) for c in _SEARCH_ID_COLS} == dict.fromkeys(_SEARCH_ID_COLS, "Int64")


def test_header_only_csv_unknown_columns_are_null_not_string():
    """The 0-row frame keeps the documented columns; the columns with no values to infer a
    dtype from carry ``Null`` (polars' unknown), so the frame widens into a populated one
    instead of forcing its Float64 columns to String."""
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_search

    text = _SEARCH_HEAD.read_text(encoding="utf-8")
    full = parse_mlb_statcast_search(text)
    empty = parse_mlb_statcast_search(text.splitlines()[0] + "\n")
    assert empty.schema["release_speed"] == pl.Null and full.schema["release_speed"] == pl.Float64
    assert empty.schema["pitch_type"] == pl.Null and full.schema["pitch_type"] == pl.String
    assert {c: empty.schema[c] for c in _SEARCH_ID_COLS} == dict.fromkeys(_SEARCH_ID_COLS, pl.Int64)
    widened = pl.concat([empty, full], how="diagonal_relaxed")
    assert widened.schema == full.schema and widened.height == full.height


def test_player_page_served_as_html_200_reaches_the_parser(monkeypatch):
    """B-L81: the real page (``player_page.html``, Aaron Judge) served as an HTTP 200 ``text/html``
    body through the real ``dl_utils.download`` -- not a hand-built string -- comes back byte-for-
    byte with ``raw=True`` and parses to the same frame as the page itself."""
    from sportsdataverse.mlb import mlb_statcast_player
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_player
    from tests.codegen.test_runtime_errors import _serve

    page = (FIX / "player_page.html").read_text(encoding="utf-8")
    calls = _serve(monkeypatch, 200, page, "text/html; charset=utf-8")
    assert mlb_statcast_player(592450, raw=True) == page
    df = mlb_statcast_player(592450)
    assert calls == ["https://baseballsavant.mlb.com/savant-player/592450"] * 2
    assert df.shape == (2, 266)
    assert df.equals(parse_mlb_statcast_player(page))


def test_csv_reader_failure_is_not_an_empty_release(monkeypatch):
    from sportsdataverse.mlb import mlb_statcast_parsers as parsers

    def failed_reader(*args, **kwargs):
        raise RuntimeError("reader failed")

    monkeypatch.setattr(parsers.pd, "read_csv", failed_reader)
    with pytest.raises(RuntimeError, match="reader failed"):
        parsers._csv_to_frame((FIX / "search_small.csv").read_text())


def test_statcast_integer_beyond_uint64_survives_as_text():
    """A conversion boundary check for the Arrow overflow path."""
    import pandas as pd

    from sportsdataverse.mlb.mlb_statcast_parsers import _to_output

    frame = pd.json_normalize([{"metric": 2**64}])
    assert _to_output(frame, False)["metric"].to_list() == [str(2**64)]
    assert frame.iloc[0, 0] == 2**64


def test_numeric_text_leaves_a_number_too_large_for_int64_as_text():
    import pandas as pd

    from sportsdataverse.mlb.mlb_statcast_parsers import _numeric_text

    out = _numeric_text(pd.DataFrame({"big": ["18446744073709551616", "1"], "id": ["2889", "15"]}))
    assert out["big"].tolist() == ["18446744073709551616", "1"]
    assert str(out["id"].dtype) == "Int64"


def test_unsigned_out_of_range_id_remains_as_read():
    import pandas as pd
    from sportsdataverse.mlb.mlb_statcast_parsers import _pin_id_columns

    raw = pd.read_csv(FIX / "search_2024-06-15_head.csv", usecols=["game_pk"])
    raw["game_pk"] = raw["game_pk"].astype("uint64")
    raw.loc[0, "game_pk"] = 2**63
    original = raw["game_pk"].copy()
    assert "game_pk" in _pin_id_columns(raw)
    assert raw["game_pk"].equals(original)

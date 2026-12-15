import polars as pl

from tools.validation.checks import numeric_parity
from sportsdataverse.validation.findings import CheckContext, Severity


def test_prob_group_not_summing_to_one_is_error():
    frame = pl.DataFrame({"p_a": [0.5, 0.5], "p_b": [0.4, 0.5]})  # row 0 sums to 0.9
    ctx = CheckContext(domain="nfl", dataset="nfl_pbp", schema={}, prob_groups=(("p_a", "p_b"),))
    findings = numeric_parity.run("nfl_pbp", frame, ctx)
    assert any(f.severity is Severity.ERROR and "sum != 1" in f.message for f in findings)


def test_out_of_range_is_error():
    frame = pl.DataFrame({"wp": [0.5, 1.4]})  # wp must be in [0,1]
    ctx = CheckContext(domain="nfl", dataset="nfl_pbp", schema={}, range_constraints={"wp": (0.0, 1.0)})
    findings = numeric_parity.run("nfl_pbp", frame, ctx)
    assert any(f.severity is Severity.ERROR and "out of range" in f.message for f in findings)


def test_clean_frame_yields_no_findings():
    frame = pl.DataFrame({"p_a": [0.5, 0.5], "p_b": [0.5, 0.5], "wp": [0.2, 0.8]})
    ctx = CheckContext(
        domain="nfl", dataset="nfl_pbp", schema={}, prob_groups=(("p_a", "p_b"),), range_constraints={"wp": (0.0, 1.0)}
    )
    assert numeric_parity.run("nfl_pbp", frame, ctx) == []


def test_missing_join_key_emits_error_finding():
    frame = pl.DataFrame({"col_a": [1.0, 2.0]})  # "game_id" join key absent

    class _FakeOracle:
        domain = "nfl"
        column_map: dict = {}
        thresholds: dict = {}

        def reference_frame(self, dataset, keys):  # pragma: no cover
            return None

    ctx = CheckContext(domain="nfl", dataset="nfl_pbp", schema={}, join_keys=("game_id",), oracle=_FakeOracle())
    findings = numeric_parity.run("nfl_pbp", frame, ctx)
    assert any(f.severity is Severity.ERROR and "absent from frame" in f.message for f in findings)


def test_oracle_returns_none_emits_info_finding():
    frame = pl.DataFrame({"game_id": [1, 2, 3], "ep": [0.1, 0.2, 0.3]})

    class _NoneOracle:
        domain = "nfl"
        column_map = {"ep": "ep"}
        thresholds: dict = {}

        def reference_frame(self, dataset, keys):
            return None

    ctx = CheckContext(domain="nfl", dataset="nfl_pbp", schema={}, join_keys=("game_id",), oracle=_NoneOracle())
    findings = numeric_parity.run("nfl_pbp", frame, ctx)
    assert any(f.severity is Severity.INFO and "returned no reference frame" in f.message for f in findings)


def test_low_correlation_emits_warn_with_needs_judgment():
    frame = pl.DataFrame({"game_id": [1, 2, 3], "ep": [1.0, 2.0, 3.0]})

    class _LowCorrOracle:
        domain = "nfl"
        column_map = {"ep": "ep"}
        thresholds = {"ep": 0.99}

        def reference_frame(self, dataset, keys):
            # Anti-correlated reference — corr will be -1.0, below threshold
            return pl.DataFrame({"game_id": [1, 2, 3], "ep": [3.0, 2.0, 1.0]})

    ctx = CheckContext(domain="nfl", dataset="nfl_pbp", schema={}, join_keys=("game_id",), oracle=_LowCorrOracle())
    findings = numeric_parity.run("nfl_pbp", frame, ctx)
    warn_findings = [f for f in findings if f.severity is Severity.WARN and "corr" in f.message]
    assert warn_findings, "expected at least one WARN finding for low correlation"
    assert all(f.needs_judgment is True for f in warn_findings)


def test_oracle_corr_resolves_suffixed_column_under_asymmetric_map():
    class _FakeOracle:
        domain = "nfl"
        column_map = {"qb_epa": "epa"}
        thresholds = {"qb_epa": 0.99}

        def reference_frame(self, dataset, keys):
            return pl.DataFrame({"game_id": [1, 2, 3], "epa": [1.0, 2.0, 3.0]})

    frame = pl.DataFrame(
        {
            "game_id": [1, 2, 3],
            "qb_epa": [1.0, 2.0, 3.0],  # == oracle epa -> corr 1.0 -> NO warn (when resolved correctly)
            "epa": [3.0, 2.0, 1.0],  # left column; corr(qb_epa, left epa) = -1.0 -> WOULD warn if mis-resolved
        }
    )
    ctx = CheckContext(domain="nfl", dataset="nfl_pbp", schema={}, join_keys=("game_id",), oracle=_FakeOracle())
    findings = numeric_parity.run("nfl_pbp", frame, ctx)
    assert [f for f in findings if f.locator.get("column") == "qb_epa"] == []


def test_constant_column_undefined_corr_emits_warn():
    # Real rows: nfl-data model_pbp_2024 vs the nflverse pbp cache, 2024_21_WAS_PHI plays 3703 / 3727 / 3751
    # (three Encroachment no-plays at the WAS 1). Each side's wp is constant across the three, so the
    # correlation is NaN, and `nan < floor` is False: before the guard this column passed parity unchecked.
    keys = {"game_id": ["2024_21_WAS_PHI"] * 3, "play_id": [3703, 3727, 3751]}
    frame = pl.DataFrame({**keys, "wp": [0.9680954217910767] * 3})

    class _RealSliceOracle:
        domain = "nfl"
        column_map = {"wp": "wp"}
        thresholds = {"wp": 0.99}

        def reference_frame(self, dataset, keys_frame):
            return pl.DataFrame({**keys, "wp": [0.9661435484886169] * 3})

    ctx = CheckContext(
        domain="nfl", dataset="nfl_model_pbp", schema={}, join_keys=("game_id", "play_id"), oracle=_RealSliceOracle()
    )
    findings = numeric_parity.run("nfl_model_pbp", frame, ctx)
    undefined = [f for f in findings if "undefined" in f.message]
    assert len(undefined) == 1
    assert undefined[0].severity is Severity.WARN and undefined[0].needs_judgment is True
    assert undefined[0].locator == {"column": "wp", "oracle_column": "wp"}


def test_zero_rows_joined_to_oracle_emits_warn():
    # The same real rows with the oracle keyed by nflverse's old_game_id for that game (2025012600,
    # 2024_21_WAS_PHI): nothing joins, and before this finding every column skipped without a word.
    frame = pl.DataFrame(
        {"game_id": ["2024_21_WAS_PHI"] * 3, "play_id": [3703, 3727, 3751], "wp": [0.9680954217910767] * 3}
    )

    class _OldIdOracle:
        domain = "nfl"
        column_map = {"wp": "wp"}
        thresholds = {"wp": 0.99}

        def reference_frame(self, dataset, keys_frame):
            return pl.DataFrame(
                {"game_id": ["2025012600"] * 3, "play_id": [3703, 3727, 3751], "wp": [0.9661435484886169] * 3}
            )

    ctx = CheckContext(
        domain="nfl", dataset="nfl_model_pbp", schema={}, join_keys=("game_id", "play_id"), oracle=_OldIdOracle()
    )
    findings = numeric_parity.run("nfl_model_pbp", frame, ctx)
    zero = [f for f in findings if "0 of 3 row(s) joined" in f.message]
    assert len(zero) == 1
    assert zero[0].severity is Severity.WARN and zero[0].needs_judgment is True


def test_zero_rows_joined_through_the_real_nflfastr_oracle_emits_warn(tmp_path):
    # NflfastrOracle inner-joins its reference to the frame's keys itself, so a key drift reaches the
    # check as an empty reference: the WARN must not depend on the oracle returning rows.
    from tools.validation.oracles import NflfastrOracle

    pl.DataFrame(
        {"game_id": ["2025012600"] * 3, "play_id": [3703.0, 3727.0, 3751.0], "wp": [0.9661435484886169] * 3}
    ).write_parquet(tmp_path / "pbp_2024.parquet")
    frame = pl.DataFrame(
        {"game_id": ["2024_21_WAS_PHI"] * 3, "play_id": [3703, 3727, 3751], "wp": [0.9680954217910767] * 3}
    )
    oracle = NflfastrOracle(source_glob=str(tmp_path / "pbp_*.parquet"))
    ctx = CheckContext(
        domain="nfl", dataset="nfl_model_pbp", schema={}, join_keys=("game_id", "play_id"), oracle=oracle
    )
    findings = numeric_parity.run("nfl_model_pbp", frame, ctx)
    assert [f.severity for f in findings if "0 of 3 row(s) joined" in f.message] == [Severity.WARN]

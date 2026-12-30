from __future__ import annotations

import polars as pl

from sportsdataverse.validation.findings import CheckContext, Finding, Severity


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Validate a frame's columns and dtypes against the dataset's schema contract.

    Emits an ERROR finding for each missing column, unexpected column, dtype
    mismatch (flagging join keys via ``locator['is_join_key']``), and null value
    in a required column. A column some of the dataset's files lack
    (``ctx.partial_columns``) is a WARN when only the oldest files lack it (a newer
    season added it) and an ERROR when a newer file dropped a contract column.

    Args:
        dataset: Dataset identifier recorded on each finding.
        frame: The data frame under validation.
        ctx: Check context supplying the expected schema, required_columns,
            and join_keys.

    Returns:
        A list of Finding records; empty if the frame matches the contract.
    """
    findings: list[Finding] = []
    actual = {name: str(dtype) for name, dtype in frame.schema.items()}
    expected_cols, actual_cols = set(ctx.schema), set(actual)

    required = set(ctx.required_columns)
    if required and frame.is_empty():
        findings.append(
            Finding(
                "schema_contract",
                Severity.ERROR,
                ctx.domain,
                dataset,
                "no rows to validate required columns",
                locator={"rule": "empty_required_frame"},
                metric=0.0,
            )
        )
    for col in sorted((expected_cols | required) - actual_cols):
        findings.append(
            Finding(
                "schema_contract",
                Severity.ERROR,
                ctx.domain,
                dataset,
                f"missing column {col!r}",
                locator={"column": col},
                expected=ctx.schema.get(col),
                actual=None,
            )
        )
    for col in sorted(actual_cols - expected_cols):
        findings.append(
            Finding(
                "schema_contract",
                Severity.ERROR,
                ctx.domain,
                dataset,
                f"unexpected column {col!r}",
                locator={"column": col},
                expected=None,
                actual=actual[col],
            )
        )
    for col, (lacking, files, added_later) in ctx.partial_columns.items():
        if not 0 < lacking < files:
            findings.append(
                Finding(
                    "schema_contract",
                    Severity.ERROR,
                    ctx.domain,
                    dataset,
                    f"invalid partial coverage for {col!r}: {lacking}/{files}",
                    locator={"column": col, "rule": f"invalid_partial/{col}"},
                )
            )
            continue
        # a column only the oldest files lack was added later (a WARN); a newer file dropping it is an ERROR
        how = "a newer season added it" if added_later else "a newer file dropped it or a file in between lacks it"
        findings.append(
            Finding(
                "schema_contract",
                Severity.WARN
                if added_later or col not in ctx.schema
                else Severity.ERROR,  # 'unexpected' covers the rest
                ctx.domain,
                dataset,
                f"column {col!r} absent from {lacking}/{files} files ({how}; null-filled in the union)",
                locator={"column": col},
                metric=float(lacking),
                needs_judgment=added_later or col not in ctx.schema,
            )
        )
    for col in sorted(expected_cols & actual_cols):
        if actual[col] != ctx.schema[col]:
            is_key = col in ctx.join_keys
            findings.append(
                Finding(
                    "schema_contract",
                    Severity.ERROR,
                    ctx.domain,
                    dataset,
                    f"dtype mismatch for {col!r}" + (" (JOIN KEY)" if is_key else ""),
                    locator={"column": col, "is_join_key": is_key},
                    expected=ctx.schema[col],
                    actual=actual[col],
                )
            )
    for col in sorted(required & actual_cols):
        series = frame.get_column(col)
        if series.dtype == pl.String:
            invalid = series.str.strip_chars().eq("")
            reason = "blank"
        elif series.dtype.is_float():
            invalid = ~series.is_finite()
            reason = "nonfinite"
        else:
            continue
        count = int(invalid.sum())
        if count:
            findings.append(
                Finding(
                    "schema_contract",
                    Severity.ERROR,
                    ctx.domain,
                    dataset,
                    f"{count} {reason} value(s) in required column {col!r}",
                    locator={
                        "rule": f"{reason}/{col}",
                        "column": col,
                        "first_row": invalid.arg_true()[0],
                        "is_join_key": col in ctx.join_keys,
                    },
                    metric=float(count),
                )
            )
    for col in sorted(required):
        if col in actual_cols:
            n_null = frame.select(pl.col(col).is_null().sum()).item()
            if n_null > 0:
                findings.append(
                    Finding(
                        "schema_contract",
                        Severity.ERROR,
                        ctx.domain,
                        dataset,
                        f"{n_null} null(s) in required column {col!r}",
                        locator={"column": col},
                        metric=float(n_null),
                    )
                )
    return findings

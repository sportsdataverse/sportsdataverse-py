from __future__ import annotations

import glob as _glob
import json
import os
from dataclasses import dataclass, field
from pathlib import Path

import polars as pl

from sportsdataverse.validation import thresholds as _thresholds
from sportsdataverse.validation.findings import CheckContext
from tools.validation.oracles import ORACLES

#: Packaged alongside the rules (``tools/`` does not ship in the wheel).
_THRESHOLDS_PATH = _thresholds.PATH
_SCHEMAS_DIR = Path(__file__).parent / "schemas"


@dataclass(frozen=True)
class DatasetSpec:
    """Static contract for one validatable dataset."""

    name: str
    domain: str
    parquet_glob: str
    schema: dict[str, str]
    required_columns: tuple[str, ...] = ()
    join_keys: tuple[str, ...] = ()
    prob_groups: tuple[tuple[str, ...], ...] = ()
    range_constraints: dict[str, tuple[float, float]] = field(default_factory=dict)
    oracle_domain: str | None = None
    lag_columns: tuple[str, ...] = ()
    cumulative_columns: tuple[str, ...] = ()
    group_key: str = "game_id"
    expected_constant_columns: tuple[str, ...] = ()
    read_columns: tuple[str, ...] = ()


DATASETS: dict[str, DatasetSpec] = {}  # registered incrementally; see spec §11


@dataclass(frozen=True)
class LintTarget:
    """A source tree to lint: where it is and what language it is."""

    name: str
    path: str
    language: str  # "python" | "r"


LINT_TARGETS: dict[str, LintTarget] = {}  # registered incrementally (follow-up)

LINT_TARGETS["nfl_native_pbp"] = LintTarget(
    name="nfl_native_pbp",
    path="${SDV_VALIDATION_NFL_DATA_ROOT}/python/native_pbp",
    language="python",
)
LINT_TARGETS["sdv_nfl_ep_wp"] = LintTarget(
    name="sdv_nfl_ep_wp",
    path="sportsdataverse/nfl/ep_wp.py",
    language="python",
)
LINT_TARGETS["cfb_data_r"] = LintTarget(
    name="cfb_data_r",
    # cfb-data is the R producer of the public CFB datasets; SDV_VALIDATION_DATA_ROOT
    # is the cfb-data repo root, so its data-prep R lives under R/.
    path="${SDV_VALIDATION_DATA_ROOT}/R",
    language="r",
)


def load_thresholds(domain: str) -> dict[str, float]:
    """Load merged validation thresholds for a domain.

    Thin delegate to :func:`sportsdataverse.validation.thresholds.for_league`, so
    the harness and the wheel's consumers read ``thresholds.yaml`` through ONE
    parser (and the harness no longer needs PyYAML for it).

    Args:
        domain: Domain key (e.g. "nfl", "cfb").

    Returns:
        A dict of threshold name -> float, domain values overriding defaults.
    """
    return _thresholds.for_league(domain)


def _schema_columns(pairs: list[tuple[str, object]]) -> dict[str, str]:
    """Reject duplicate columns before JSON decoding can silently keep the last one."""
    columns: dict[str, str] = {}
    for name, dtype in pairs:
        if not name.strip() or not isinstance(dtype, str) or not dtype.strip():
            raise ValueError("column names and dtype labels must be non-empty strings")
        if name in columns:
            raise ValueError(f"duplicate column {name!r}")
        columns[name] = dtype
    return columns


def load_schema(name: str) -> dict[str, str]:
    """Load a column-dtype schema snapshot for a dataset.

    Reads ``tools/validation/schemas/<name>.json`` (relative to this module's
    directory) and returns its contents as a ``{column: dtype_str}`` dict.

    Args:
        name: Dataset name, e.g. ``"cfb_model_pbp"``.  The file
            ``schemas/<name>.json`` must exist alongside this module.

    Returns:
        A ``dict[str, str]`` mapping column name to its polars dtype string.

    Raises:
        FileNotFoundError: If the schema snapshot file does not exist.
        ValueError: If the file is not a non-empty object of unique column names
            and dtype labels. Labels remain strings so new Polars types can be recorded.
    """
    path = _SCHEMAS_DIR / f"{name}.json"
    if not path.exists():
        raise FileNotFoundError(f"Schema snapshot not found: {path}. Run the schema-capture tool to generate it.")
    try:
        schema: object = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_schema_columns)
    except ValueError as exc:
        raise ValueError(f"Invalid schema {path.name}: {exc}") from exc
    if not isinstance(schema, dict) or not schema:
        raise ValueError(f"Invalid schema {path.name}: expected a non-empty object")
    return schema


def _read_parquet_glob(glob_expanded: str) -> pl.DataFrame:
    """Read a (possibly multi-file) parquet glob into one frame.

    ``pl.read_parquet`` concatenates a multi-file glob with a *strict* vertical
    concat that rejects per-file dtype divergence: a sparse column that is
    all-null in one season's file (polars writes it as ``Null`` dtype) but
    ``String`` in another raises ``SchemaError``. Fall back to a relaxed concat
    that supertypes the diverging columns (``Null`` + ``String`` -> ``String``).

    A season file that adds or drops columns (``nfl_model_pbp`` 2026 carries 30
    the 2020-2025 files lack) fails the strict read too, so the fallback is a
    diagonal relaxed concat: the union of the columns, null where a file lacks
    one (#415). ``_partial_columns`` records which columns that filled, so
    ``schema_contract`` reports them and ``sweep`` does not read the fill as a
    null-rate spike.

    Args:
        glob_expanded: A parquet path or glob (env vars already expanded).

    Returns:
        The concatenated frame.

    Raises:
        FileNotFoundError: If the glob matches no files.
    """
    paths = sorted(_glob.glob(glob_expanded))
    if not paths:
        raise FileNotFoundError(f"no parquet files match {glob_expanded!r}")
    try:
        return pl.read_parquet(glob_expanded)
    except (pl.exceptions.SchemaError, pl.exceptions.ColumnNotFoundError):  # dtype or column-set drift
        return pl.concat((pl.read_parquet(p) for p in paths), how="diagonal_relaxed")


def _partial_columns(glob_expanded: str) -> dict[str, tuple[int, int, bool]]:
    """Columns some files of a parquet glob lack, as ``{column: (files lacking it, files, added_later)}``.

    Footers only. ``added_later`` is True when the files lacking the column are the oldest ones (the
    glob's sorted order is season order), so a newer season added it; False is a drop or a gap.
    """
    schemas = [set(pl.read_parquet_schema(p)) for p in sorted(_glob.glob(glob_expanded))]
    out = {}
    for c in sorted(set().union(*schemas)):
        has = [c in s for s in schemas]
        if not all(has):
            first = has.index(True)
            out[c] = (has.count(False), len(has), all(has[first:]))
    return out


def _read_parquet_glob_projected(glob_expanded: str, columns: tuple[str, ...]) -> pl.DataFrame:
    """Read only ``columns`` from a multi-file parquet glob, era-tolerant.

    For wide datasets whose column sets drift across season files (the full
    ``cfb_pbp`` has five distinct column sets over 2004-2025), a whole-frame
    read is impossible (``vertical_relaxed`` still rejects differing column
    sets) and unnecessary. Reads each file's intersection with ``columns``,
    fills the columns a file lacks with nulls, and relaxed-concats so a
    sparse all-null season (``Null`` dtype) supertypes against the others.

    Args:
        glob_expanded: A parquet path or glob (env vars already expanded).
        columns: The projected column set, in output order.

    Returns:
        The concatenated frame carrying exactly ``columns``.

    Raises:
        FileNotFoundError: If the glob matches no files.
    """
    paths = sorted(_glob.glob(glob_expanded))
    if not paths:
        raise FileNotFoundError(f"no parquet files match {glob_expanded!r}")
    frames = []
    for p in paths:
        have = pl.read_parquet_schema(p)
        present = [c for c in columns if c in have]
        frame = pl.read_parquet(p, columns=present)
        missing = [c for c in columns if c not in have]
        if missing:
            frame = frame.with_columns([pl.lit(None).alias(c) for c in missing])
        frames.append(frame.select(columns))
    return pl.concat(frames, how="vertical_relaxed")


def _resolve_spec(spec: DatasetSpec, release: str | None = None) -> tuple[pl.DataFrame, CheckContext]:
    """Resolve a DatasetSpec to its frame and check context.

    Reads the parquet glob (with ``$``-prefixed env-var expansion) and
    assembles the ``CheckContext`` the checks consume.

    Args:
        spec: The DatasetSpec to resolve.
        release: Optional release tag (reserved; not yet used — see spec §11).

    Returns:
        A ``(frame, CheckContext)`` tuple.

    Raises:
        FileNotFoundError: If the resolved parquet glob matches no files.
    """
    glob_expanded = os.path.expandvars(spec.parquet_glob)
    if spec.read_columns:
        frame = _read_parquet_glob_projected(glob_expanded, spec.read_columns)
    else:
        frame = _read_parquet_glob(glob_expanded)
    partial = {} if spec.read_columns else _partial_columns(glob_expanded)  # projected reads fill eras on purpose
    ctx = CheckContext(
        domain=spec.domain,
        dataset=spec.name,
        schema=spec.schema,
        required_columns=spec.required_columns,
        join_keys=spec.join_keys,
        prob_groups=spec.prob_groups,
        range_constraints=dict(spec.range_constraints),
        oracle=ORACLES[spec.oracle_domain] if spec.oracle_domain else None,
        prior_frame=None,
        thresholds=load_thresholds(spec.domain),
        lag_columns=spec.lag_columns,
        cumulative_columns=spec.cumulative_columns,
        group_key=spec.group_key,
        expected_constant_columns=spec.expected_constant_columns,
        partial_columns=partial,
    )
    return frame, ctx


def resolve(dataset: str, release: str | None = None) -> tuple[pl.DataFrame, CheckContext]:
    """Resolve a registered dataset to its frame and check context.

    Looks the dataset up in ``DATASETS``, reads its parquet, and assembles the
    CheckContext the checks consume.

    Args:
        dataset: Registered dataset name (key of ``DATASETS``).
        release: Optional release tag (reserved; not yet used — see spec §11).

    Returns:
        A ``(frame, CheckContext)`` tuple.

    Raises:
        KeyError: If ``dataset`` is not registered in ``DATASETS``.
    """
    return _resolve_spec(DATASETS[dataset], release)


DATASETS["cfb_model_pbp"] = DatasetSpec(
    name="cfb_model_pbp",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/model_pbp/parquet/model_pbp_*.parquet",
    schema=load_schema("cfb_model_pbp"),
    required_columns=("game_id", "id"),
    join_keys=("game_id", "id"),
    range_constraints={
        "wp_before": (0.0, 1.0),
        "wp_after": (0.0, 1.0),
        "completion_prob": (0.0, 1.0),
        "ep_before": (-8.0, 8.0),
        "ep_after": (-8.0, 8.0),
    },
    oracle_domain="cfb",
    cumulative_columns=("game_play_number",),
    # season (partition id) + the build-metadata version stamps are constant by
    # design, not dead data — allowlist so constant_column adds no noise. `week`
    # is deliberately NOT listed: it is real play data (constant only in a
    # single-week local sample; it varies across a full published season).
    expected_constant_columns=(
        "season",
        "model_pbp_version",
        "cp_model_version",
        "ep_model_version",
        "wp_model_version",
    ),
)

DATASETS["nfl_model_pbp"] = DatasetSpec(
    name="nfl_model_pbp",
    domain="nfl",
    parquet_glob="${SDV_VALIDATION_NFL_DATA_ROOT}/out/model_pbp_*.parquet",
    schema=load_schema("nfl_model_pbp"),
    required_columns=("game_id", "play_id"),
    join_keys=("game_id", "play_id"),
    range_constraints={
        "wp": (0.0, 1.0),
        "vegas_wp": (0.0, 1.0),
        "cp": (0.0, 1.0),
        "ep": (-10.0, 10.0),
        "epa": (-15.0, 15.0),
    },
    oracle_domain="nfl",
    # season is a partition id, constant only when the glob resolves to one
    # season. nfl_model_pbp has no *_version stamp columns and its data root is
    # not locally auditable; a fuller allowlist can follow if the cron surfaces
    # a genuine build-metadata constant.
    expected_constant_columns=("season",),
)

# Game on Paper's NFL team box (advBoxScore from the pbp), graded against ESPN's
# official team box and nflverse team stats by ``boxscore_parity_nfl``. The
# check reads adv_passing, adv_team_usage and team_box from the same root.
DATASETS["nfl_espn_adv_team"] = DatasetSpec(
    name="nfl_espn_adv_team",
    domain="nfl",
    parquet_glob="${SDV_VALIDATION_NFL_DATA_ROOT}/nfl/espn/adv_team/adv_team_*.parquet",
    schema=load_schema("nfl_espn_adv_team"),
    required_columns=("game_id", "pos_team_id"),
    join_keys=("game_id", "pos_team_id"),
    expected_constant_columns=("season",),
)


# Game on Paper's basketball splits (the situational box), counted from each league's ESPN pbp
# and graded against ESPN's team and player box by ``boxscore_parity_bball``. The check reads
# team_box and player_box from <root>/<league>/; the frame is only the columns the splits read.
def _bball_pbp(dataset: str, league: str) -> DatasetSpec:
    from tools.validation.checks.boxscore_parity_bball import pbp_columns

    return DatasetSpec(
        name=dataset,
        domain=league,
        parquet_glob=f"${{SDV_VALIDATION_BBALL_DATA_ROOT}}/{league}/pbp/play_by_play_*.parquet",
        schema=load_schema(dataset),
        required_columns=("game_id", "game_play_number"),
        read_columns=pbp_columns(league),
    )


for _dataset, _league in (
    ("nba_espn_pbp", "nba"),
    ("wnba_espn_pbp", "wnba"),
    ("mbb_espn_pbp", "mbb"),
    ("wbb_espn_pbp", "wbb"),
):
    DATASETS[_dataset] = _bball_pbp(_dataset, _league)

_CFB_SEASON_STAT_CONST = ("season", "division")

DATASETS["cfb_passing"] = DatasetSpec(
    name="cfb_passing",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/passing/parquet/cfb_passing_*.parquet",
    schema=load_schema("cfb_passing"),
    join_keys=("player_id", "season"),
    oracle_domain="cfb",
    expected_constant_columns=_CFB_SEASON_STAT_CONST,
)

DATASETS["cfb_rushing"] = DatasetSpec(
    name="cfb_rushing",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/rushing/parquet/cfb_rushing_*.parquet",
    schema=load_schema("cfb_rushing"),
    join_keys=("player_id", "season"),
    oracle_domain="cfb",
    expected_constant_columns=_CFB_SEASON_STAT_CONST,
)

DATASETS["cfb_receiving"] = DatasetSpec(
    name="cfb_receiving",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/receiving/parquet/cfb_receiving_*.parquet",
    schema=load_schema("cfb_receiving"),
    join_keys=("player_id", "season"),
    oracle_domain="cfb",
    expected_constant_columns=_CFB_SEASON_STAT_CONST,
)

# cfb_percentiles schema has no "season" column (only "pctile" as a row-level
# quantile key); the plan's ("season", "pctile") join_keys are adjusted to
# ("pctile",) and the expected_constant_columns allowlist is empty.
DATASETS["cfb_percentiles"] = DatasetSpec(
    name="cfb_percentiles",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/percentiles/parquet/cfb_percentiles_*.parquet",
    schema=load_schema("cfb_percentiles"),
    join_keys=("pctile",),
    oracle_domain="cfb",
    expected_constant_columns=(),
)

# nfl_percentiles (nfl-data stage 06) carries a season column, unlike the college ladder.
DATASETS["nfl_percentiles"] = DatasetSpec(
    name="nfl_percentiles",
    domain="nfl",
    parquet_glob="${SDV_VALIDATION_NFL_DATA_ROOT}/nfl/percentiles/percentiles_*.parquet",
    schema=load_schema("nfl_percentiles"),
    join_keys=("season", "pctile"),
    oracle_domain="nfl",
    expected_constant_columns=("season",),
)

# The passrate/rushrate/line_yards/opportunity_rate split cells are tautological
# (pass-rate among pass plays == 1.0, etc.) — legitimately constant, not dead.
_TEAM_SUMMARY_CONST = (
    "season",
    "division",
    "passrate_off_pass",
    "rushrate_off_pass",
    "line_yards_off_pass",
    "opportunity_rate_off_pass",
    "passrate_off_pass_rank",
    "rushrate_off_pass_rank",
    "opportunity_rate_off_pass_rank",
    "passrate_def_pass",
    "rushrate_def_pass",
    "line_yards_def_pass",
    "opportunity_rate_def_pass",
    "passrate_def_pass_rank",
    "rushrate_def_pass_rank",
    "opportunity_rate_def_pass_rank",
    "passrate_off_rush",
    "rushrate_off_rush",
    "passrate_off_rush_rank",
    "rushrate_off_rush_rank",
    "passrate_def_rush",
    "rushrate_def_rush",
    "passrate_def_rush_rank",
    "rushrate_def_rush_rank",
)

DATASETS["cfb_team_summaries"] = DatasetSpec(
    name="cfb_team_summaries",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/team_summaries/parquet/cfb_team_summaries_*.parquet",
    schema=load_schema("cfb_team_summaries"),
    join_keys=("team_id", "season"),
    oracle_domain="cfb",
    expected_constant_columns=_TEAM_SUMMARY_CONST,
)

# The crosswalk grain is person x team (no season column; a transferred player
# appears under several espn_team_ids), so (person_key, espn_team_id) is the key —
# person_key alone collides on 2088 multi-team players. 3 genuinely-duplicate
# person x team rows remain (a real crosswalk dedup gap for the cfb-data producer,
# surfaced by the sweep uniqueness check). yahoo_* are an unwired source
# (documented dead placeholders); fox_jersey is a real extraction gap (track a
# fixes it) and is DELIBERATELY left un-allowlisted so the harness keeps flagging it.
DATASETS["cfb_rosters_crosswalk"] = DatasetSpec(
    name="cfb_rosters_crosswalk",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/crosswalk/parquet/cfb_rosters_crosswalk.parquet",
    schema=load_schema("cfb_rosters_crosswalk"),
    join_keys=("person_key", "espn_team_id"),
    oracle_domain="cfb",
    expected_constant_columns=("yahoo_athlete_id", "yahoo_position"),
)

# Projected registration of the FULL play_by_play dataset (469-477 cols,
# 22 season files, 5 distinct column sets across eras — a whole-frame read
# is impossible AND ~1GB compressed). read_columns scopes the read to the
# keys + penalty/yardage/EPA-contract columns the definitional rules cover;
# the snapshot mirrors that projection.
_CFB_PBP_READ_COLUMNS = (
    "game_id",
    "id",
    "season",
    "game_play_number",
    "period",
    "type.text",
    "text",
    "penalty_flag",
    "penalty_in_text",
    "isPenalty",
    "penalty_declined",
    "penalty_no_play",
    "penalty_offset",
    "penalty_1st_conv",
    "penalty_safety",
    "penalty_assessed_on_kickoff",
    "penalty_text",
    "penalty_detail",
    "yds_penalty",
    "penalty_yards_signed",
    "statYardage",
    "yds_rushed",
    "yds_receiving",
    "yds_sacked",
    "yds_punted",
    "yds_fg",
    "yds_kickoff",
    "yds_kickoff_return",
    "yds_punt_return",
    "yds_int_return",
    "yds_fumble_return",
    "air_yards",
    "yards_after_catch",
    "EPA",
    "EP_start",
    "EP_end",
    "end_of_half",
    "kickoff_play",
    "scoring_play",
    # Mechanics flags -- the combo_drift check's signature alphabet. These
    # define the play-type grammar (which flag combinations can co-occur);
    # the committed snapshot enumerates every combination observed across
    # 2004-2025 so a genuinely new one surfaces instead of passing silently.
    "rush",
    "pass",
    "completion",
    "pass_attempt",
    "target",
    "sack",
    "int",
    "punt_play",
    "fg_attempt",
    "fg_made",
    "fumble_vec",
    "fumble_lost",
    "fumble_or_muff",
    "safety",
    "td_play",
    "kneel_down",
    "scrimmage_play",
    "punt_blocked",
    "kickoff_onside",
    "kickoff_tb",
    "punt_tb",
    "turnover_vec",
    "change_of_pos_team",
    # Team keys + yardage the boxscore_parity check aggregates on. `pos_team`
    # in this dataset is a DISPLAY NAME, so only the *_id columns are join keys.
    "pos_team_id",
    "def_pos_team_id",  # Accepted-foul team, offense/defense fumble split and first downs --
    # boxscore_parity's definitions.
    "pos_fumble_lost",
    "def_fumble_lost",
    "penalty_team_id",
    "first_down_yards",
    "first_down_penalty",
    # Player lines for boxscore_parity_player (ids are Int64 join keys
    # against espn_cfb_player_box.athlete_id).
    "passer_player_id",
    "rusher_player_id",
    "receiver_player_id",
    "sack_player_id",
    "interception_player_id",
    "punter_player_id",
    "fg_kicker_player_id",
    "kickoff_return_player_id",
    "punt_return_player_id",
    "pass_td",
    "rush_td",
    "punt",
    "kickoff_fair_catch",
    "punt_fair_catch",
    # pbp_integrity: clock / down / drive sequence and the regex-fallback
    # names it screens for clause run-ons.
    "clock.displayValue",
    "start.down",
    "drive.id",
    "passer_player_name",
    "rusher_player_name",
    "receiver_player_name",
    "sack_player_name",
    "interception_player_name",
    "kickoff_return_player_name",
    "punt_return_player_name",
    "fumble_player_name",
    "fg_block_player_name",
    "punt_block_player_name",
)

DATASETS["cfb_pbp"] = DatasetSpec(
    name="cfb_pbp",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/pbp/parquet/play_by_play_*.parquet",
    schema=load_schema("cfb_pbp"),
    required_columns=("game_id", "id"),
    join_keys=("game_id", "id"),
    oracle_domain="cfb",
    cumulative_columns=("game_play_number",),
    read_columns=_CFB_PBP_READ_COLUMNS,
)

DATASETS["cfb_rb_eval"] = DatasetSpec(
    name="cfb_rb_eval",
    domain="cfb",
    parquet_glob="${SDV_VALIDATION_DATA_ROOT}/cfb/rb_eval/calibration.parquet",
    schema=load_schema("cfb_rb_eval"),
    oracle_domain="cfb",
)

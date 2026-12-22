<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Measuring import and first load cost](#measuring-import-and-first-load-cost)
  - [Reproduce a measurement](#reproduce-a-measurement)
  - [Read the parity checks](#read-the-parity-checks)
  - [First observation](#first-observation)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Measuring import and first load cost

A shorter import can move work into a user's first call. Measure both phases
with the same interpreter, dependencies, fixtures and machine. The
[benchmark](../../tools/benchmark_import.py) starts a fresh Python process per
sample. It checks compatibility separately from elapsed time.

## Reproduce a measurement

Use an environment with the locked runtime dependencies already installed.
Build only trusted code. The following shell commands use a fresh destination
for each wheel, so a checkout or a previously installed file cannot supply the
package under test.

```sh
run=$(mktemp -d)
uv build --wheel --out-dir "$run/dist"
uv pip install --python "$(command -v python)" --no-deps --compile-bytecode \
    --target "$run/site" "$run"/dist/*.whl
python tools/benchmark_import.py "$run/site" --runs 5 --report "$run/base.json"
```

Keep the same benchmark and captures. Build the candidate into a different
directory and compare the two reports.

```sh
uv build --wheel --out-dir "$run/next-dist" /path/to/candidate
uv pip install --python "$(command -v python)" --no-deps --compile-bytecode \
    --target "$run/next-site" "$run"/next-dist/*.whl
python tools/benchmark_import.py "$run/next-site" --runs 5 \
    --baseline "$run/base.json" --report "$run/candidate.json"
```

Each child uses `python -I` and verifies the imported package path. The import
timer starts after interpreter and benchmark setup. The first-load timer includes
reading the local [MBB release capture](../../tests/fixtures/espn/basketball_pbp/release_mbb_2024_401574445.parquet)
and parsing it through `load_mbb_pbp([2024])`. Only the byte fetch is replaced.
The file contains one game. The result measures neither network latency nor full
season throughput. File system caches can stay warm between processes.

## Read the parity checks

A mismatch across samples or against `--baseline` fails the command. Timings
and imported module counts are observations without pass or fail thresholds.

- Compare the eager public names and owners in binding order before discovery
  runs. Verify that the root `cache`, `find` and `discover` refer to their package
  modules, then compare the full `list_functions()` result. Use the
  [API comparison](api-compatibility.md) to inspect individual binding changes.
- Check that the application logger keeps its handlers and level and that the
  package has a `NullHandler`. Compare Polars configuration and the captured
  [PWHL schedule](../../tests/contracts/fixtures/raw_captures/pwhl_schedule_master.parquet).
  Its R `arrow.r.vctrs` URL column must support string operations and preserve nulls.
- Compare all original MBB columns to the capture, including their types and row
  order. Verify the `play_id` copy and compare the output schema and selected
  play and athlete IDs across runs.

## First observation

A Windows run on `b8a3a1a05b8` used Python 3.13.2, Polars 2.2.0, PyArrow 24.0.0,
XGBoost 3.3.0 and scikit-learn 1.9.0. Two batches of five processes agreed on
11,008 eager public names, all discovery results, logging, 284 MBB events and
500 PWHL schedule rows including 155 null URLs. The second batch recorded
1,160 imported package submodules. Median import times were 4.58 s and 4.50 s.
Median first loads took 43.9 ms and 45.1 ms. Concurrent work on this machine
made individual times noisy.

Profile separately to avoid charging instrumentation to the timed samples.

```sh
python -I -X importtime -c \
    'import sys; sys.path.insert(0, sys.argv[1]); import sportsdataverse' \
    "$run/site" 2> "$run/import.log"
```

One profile attributed 1.23 s cumulatively to XGBoost, including 1.02 s in
scikit-learn, and 243 ms of self time to `cfb_pbp`. That module initializes
multiple model boosters at import. Check for repeated initialization and
redundant reads before changing public imports. Repeat on another platform
and compare a first prediction against real captured games before changing
model initialization or the eager export order.

The probe also times a team box calculation on the captured MBB game 401830342 after decoding its JSON.
Peak resident memory covers the fresh interpreter through the box calculation. Windows uses the peak working
set from psutil (install the locked development groups). Linux and macOS use the process high-water mark.
The JSON includes the sample values, median, minimum and maximum for each measurement.
Keep the capture, package dependencies and host fixed. Use an idle machine before drawing a speed conclusion.
The installed-wheel workflow can run the same comparison on Linux and Windows.

# PyBeamGuard

Catch Apache Beam, Flink, and Spark pipeline failures before deployment — offline static analysis for reliability risks, hot keys, expensive shuffles, and rough cost forecasts.

<!-- badges:start -->
[![PyPI Version](https://img.shields.io/pypi/v/pybeamguard?logo=pypi&logoColor=white)](https://pypi.org/project/pybeamguard/)
[![PyPI Downloads](https://img.shields.io/pypi/dm/pybeamguard?label=downloads%2Fmonth&logo=pypi&logoColor=white)](https://pypistats.org/packages/pybeamguard)
[![Python Versions](https://img.shields.io/pypi/pyversions/pybeamguard?logo=python&logoColor=white)](https://pypi.org/project/pybeamguard/)
[![License](https://img.shields.io/github/license/Mullassery/PyBeamGuard)](https://github.com/Mullassery/PyBeamGuard/blob/main/LICENSE)

[![CI](https://github.com/Mullassery/PyBeamGuard/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Mullassery/PyBeamGuard/actions/workflows/ci.yml)

[![GitHub Stars](https://img.shields.io/github/stars/Mullassery/PyBeamGuard?style=social)](https://github.com/Mullassery/PyBeamGuard/stargazers)
[![GitHub Forks](https://img.shields.io/github/forks/Mullassery/PyBeamGuard?style=social)](https://github.com/Mullassery/PyBeamGuard/forks)
[![Last Commit](https://img.shields.io/github/last-commit/Mullassery/PyBeamGuard)](https://github.com/Mullassery/PyBeamGuard/commits/main)
[![Open Issues](https://img.shields.io/github/issues/Mullassery/PyBeamGuard)](https://github.com/Mullassery/PyBeamGuard/issues)
<!-- badges:end -->

> **Not to be confused with [PyAirflowTester](../PyAirflowTester):** PyBeamGuard analyzes Apache Beam/Dataflow pipelines; PyAirflowTester targets Airflow and dbt.

## CI Exit Codes & Failure Modes

`PyDependencyCheck`, `PyTaskWireCheck`, `CodeAtlas` and `PyBeamGuard` use the same exit codes:

| Code | Meaning | In CI |
| --- | --- | --- |
| `0` | **Pass**: the check covered all its inputs and nothing reached the threshold | Continue |
| `1` | **Policy violation**: the check covered all its inputs and a finding reached the threshold | Fix the finding |
| `2` | **No verdict**: bad flag or config, missing or unreadable input, parse error, failed lookup, or crash | Fix the run |
| `130` | Interrupted (`Ctrl-C`) | Run again |

- `2` wins over `1`: if part of the input could not be checked, the result is `2` even when there are findings.
- Settings that relax the threshold, such as `--fail-on never`, turn off `1`, never `2`.
- An input you name but that is missing is an error. It is not treated as empty.

In PyBeamGuard:

- **`1`**: `analyze` has a finding at `--fail-on`.
- **`2`**: a missing path, a pipeline with a syntax error, an unknown key in a rules or data-profile file, or an analyzer crash. The report for the other files is still printed.
- **Can still be `0`**: in a folder, files that import no pipeline framework are skipped with a warning on stderr. `--rules` has no effect with `--framework flink`, which also only warns. The standalone Rust binary matches text and does not detect Python syntax errors; use the Python command as the gate.

## Which project do I need?

Part of the Mullassery open-source family. These tools have similar names — here is the short version of who does what:

| If you need to… | Use |
| --- | --- |
| Build a repository's dependency graph and match it against vulnerability advisories (Python, Rust, Node, containers) | [PyDeepMesh](../PyDeepMesh) |
| Understand *why* a Python dependency exists, who added it, and whether it is actually used | [PyDependencyCheck](../PyDependencyCheck) |
| Statically analyze a **dbt** project (risky tests, test blast radius, cost) | [PyDBTGuard](../PyDBTGuard) |
| Statically analyze **Apache Beam / Dataflow** pipelines (cost, hot keys, reliability) | [PyBeamGuard](../PyBeamGuard) |
| Validate **Airflow** DAGs and dbt runs | [PyAirflowTester](../PyAirflowTester) |
| Simulate cascading-failure **blast radius** across infrastructure, data pipelines, and AI systems | [PyBlastRadius](../PyBlastRadius) |
| Check the **quality of the data itself** at runtime (schema, drift, anomalies) | [StatGuardian](../StatGuardian) |
| Discover **devices, services, and vulnerabilities on a network** | [PyNetworkIntel](../PyNetworkIntel) |
| Discover and score **API security** risk (real traffic, agent/MCP, Cedar policy) | [PyAPICheck](../PyAPICheck) |
| Trace and root-cause **AI agent** failures | [PyAgentHound](../PyAgentHound) |
| Diagnose **RAG retrieval** failures | [PyVectorHound](../PyVectorHound) |
| Orchestrate **local, dependency-aware tasks** (DAG scheduler + content-addressed cache) | [PyTaskWireCheck](../PyTaskWireCheck) |

[Browse all projects →](../Mullassery-profile)

## What it is

PyBeamGuard is a static analysis platform for data pipelines. Point it at a
pipeline source file and it extracts the pipeline graph and runs a set of
analyzers over it, reporting findings with severities, a health score, and a
rough cost estimate. It is built as a Rust core with Python bindings (PyO3), and
ships both as a `pip install`-able package and as a standalone Rust CLI binary
with no Python runtime.

It works offline, needs no cloud account, and uses no vendor services. The
analysis is regex/line-based over the source — it is a fast heuristic pre-flight
check, not a full AST/type-level compiler front end.

## Features / Highlights

- **10 Apache Beam analyzers**: graph intelligence, hot key detection, shuffle
  analysis, windowing validation, state auditing, cost intelligence, reliability
  analysis, best-practices checks, deployment auditing, and architecture review.
- **First-class Flink analyzers** (`--framework flink`): checkpointing
  (`FlinkCheckpointAnalyzer`), state-backend choice (`FlinkStateAnalyzer`), and
  watermark/windowing correctness (`FlinkWatermarkAnalyzer`).
- **First-class Spark analyzers** (`--framework spark`): shuffle partitioning
  (`SparkShuffleAnalyzer`), join/broadcast strategy (`SparkJoinAnalyzer`), and
  Structured Streaming safety (`SparkStreamingAnalyzer`).
- **Configurable rule engine (YAML)**: override hot-key keyword patterns,
  cardinality/size thresholds, and cost rates via `--rules rules.yaml` (Beam and
  Spark only); any field you omit keeps its built-in default.
- **CI gating**: `--fail-on <severity>` exits `1` when any finding meets or
  exceeds the given severity.
- **Data-profile-aware estimates**: `--data-profile profile.json` replaces some
  flat per-operation guesses with your throughput/state figures.
- **Two report formats**: human-readable text (default) and machine-readable
  JSON.
- **Dual distribution**: a PyPI package (`pip install pybeamguard`) and a
  standalone Rust binary from GitHub Releases.

## Who it's for / Use cases

- **Data engineers** validating a pipeline before it ships: "will this scale,
  and roughly what will it cost?"
- **Platform teams** adding a pre-deployment gate to CI/CD with
  `pybeamguard analyze pipeline.py --fail-on critical`.
- **FinOps teams** attributing spend to specific stages by inspecting the
  `CostAnalyzer` metrics in JSON output.
- **Anyone porting between engines** who wants a comparable set of reliability
  checks across Beam, Flink, and Spark.

## What it is not

- **Not a pipeline runner or deployment tool.** It reads source code; it never
  executes, deploys, or mutates your pipeline.
- **Not a full compiler/AST analyzer.** Analysis is regex/line-based over the
  pipeline source, so it is fast but can miss constructs a real parser would
  understand.
- **Not a validated billing forecast.** Cost figures are rough, pre-deployment
  heuristics from simplified pricing assumptions — treat them as an
  order-of-magnitude planning signal, not a quote.
- **Directory scanning** — `analyze <dir>` recursively analyzes every `.py`
  file (skipping caches/virtualenvs); JSON output is a list of per-file reports.
- **Optional AST inventory** — `analyze --ast` reports actual transforms,
  sources/sinks, and windowing, flags unbounded sources with no window, and
  flags `GroupByKey` without a combiner.
- **No Kafka Streams or Ray Data support** — neither has been started.
- **No LLM features.** All analysis and recommendations are deterministic rules.
- **Not organization governance tooling.** Budgets/SLOs/policy enforcement and
  audit logging were deliberately removed rather than left as untested stubs.

## Project status

**Beta / working proof-of-concept.** The Beam, Flink, and Spark analysis paths,
the CLI, the Python bindings, and the YAML rule engine are implemented and
covered by tests, and CI builds and tests the core crate. See
[docs/internal/ROADMAP_HONEST.md](docs/internal/ROADMAP_HONEST.md) for a blunt, file:line-level accounting of
what is tested, what is not built, and known technical debt.

## What is tested

**Well**: automated tests run the real code, including failures, against the real database or service it needs. **Partly**: only some paths are tested, or a local stand-in replaces the outside service. **No**: no automated test runs it. Try anything not marked **Well** with your own setup before you rely on it.

| Area | Tested | How | Not tested |
|---|---|---|---|
| Beam, Flink and Spark analyzers | **Well** | 101 Rust tests with sample pipelines | Whether the advice holds on a running cluster |
| Reading Python pipelines, whole folders | **Well** | Python tests | Pipelines built while they run |
| Rules from YAML, `--fail-on`, reports | **Well** | Rust and Python tests | No known gap |
| CI exit codes | **Well** | Tests run the command on missing, broken and unreadable input | Windows |
| Cost and data-profile estimates | **Partly** | Rust tests | Real bills or measured runs |

Last checked: 2026-12-29.

## Installation

Requires **Python 3.10+** for the PyPI package.

```bash
pip install pybeamguard
# or, with uv:
uv pip install pybeamguard

pybeamguard --version
```

Standalone Rust binary (no Python required) — download the artifact for your
platform from the [releases page](../PyBeamGuard/releases):

```bash
chmod +x pybeamguard-macos-universal   # or the linux/windows artifact
./pybeamguard-macos-universal --version
```

From source (Rust 1.70+ and Python 3.10+):

```bash
git clone ../PyBeamGuard
cd PyBeamGuard

# Python package via PyO3 bindings, installed into your active venv:
pip install maturin
maturin develop

# OR the standalone Rust CLI binary (no Python involved):
cargo build --release --bin pybeamguard
./target/release/pybeamguard --version
```

## Quick start

```bash
# Text report (default)
pybeamguard analyze pipeline.py

# JSON report
pybeamguard analyze pipeline.py --format json

# Fail CI on any critical finding
pybeamguard analyze pipeline.py --fail-on critical
```

Example output shape:

```
=== PyBeamGuard Analysis Report ===

Pipeline Health Score: 78/100
Total Findings: 5

HIGH PRIORITY ISSUES
• Large shuffle stage in join operation
• Missing dead-letter queue on parse failures

Estimated Cost: $2,300/month → Optimized: $1,350/month
```

## Usage

- **Analyze a Flink job**:
  ```bash
  pybeamguard analyze streaming_job.py --framework flink
  ```

- **Analyze a Spark job**:
  ```bash
  pybeamguard analyze etl.py --framework spark
  ```

- **Override analyzer thresholds/patterns**:
  ```yaml
  # rules.yaml — every section/field is optional; omitted fields keep defaults.
  hotkey:
    high_risk_patterns: ["customer", "tenant", "region"]
    low_cardinality_threshold: 500
  cost:
    worker_machine_cost_per_hour: 0.42
  spark_join:
    broadcast_threshold_high_risk_bytes: 536870912
  state:
    large_measured_state_size_gb: 250.0
  ```
  ```bash
  pybeamguard analyze pipeline.py --rules rules.yaml
  ```

- **Use a data profile**:
  ```bash
  pybeamguard analyze pipeline.py --data-profile profile.json --format json
  ```

- **Scan a directory of pipelines in CI** :
  ```bash
  pybeamguard analyze pipelines/ --fail-on critical
  ```

For all subcommands and flags, run `pybeamguard --help`. The same `analyze`
surface is available from the Python bindings (`analyze`, `analyze_spark`,
`get_json_report`, `get_text_report`, `analyze_structured`, ...), which accept an
optional `rules_yaml` string.

## Findings for the rest of the pipeline (PAIF)

`pybeamguard analyze --paif` writes every finding as a [PAIF 1.0](https://github.com/Mullassery/PyTaskWireCheck/blob/main/schemas/paif-1.0.schema.json)
document, the format the Data Pipeline Reliability & Quality family shares, so
PyTaskWireCheck can merge it with the other tools' findings into one report.

```bash
pybeamguard analyze pipelines/ --paif --output beam.paif.json \
  --resource airflow.task:orders_daily.run_beam   # optional: the Airflow task that launches it
```

* Each analyzer finding becomes one PAIF finding on `beam.pipeline:<file>`
  (`flink.job:` / `spark.app:` with `--framework`), rule `BEAM.<ID>`.
  Windowing and watermark findings are `late_data`; at-least-once delivery is
  `idempotency`.
* Reads and writes named in the code (`WriteToBigQuery("proj:sales.orders")`,
  Pub/Sub, Kafka, files) are attached as upstream/downstream resources, so
  PyBlastRadius and the unified report can connect the pipeline to the
  datasets other tools check.
* A file that cannot be analyzed is reported as `BEAM.ANALYSIS.FAILED`, not
  skipped. The run then exits 2; findings at `--fail-on` (default `high`) exit 1.
* With `PAIF_OUTPUT_DIR` set, a copy goes to that inbox; `TRACEPARENT` joins
  the caller's trace.

## Documentation

- [docs/internal/ROADMAP_HONEST.md](docs/internal/ROADMAP_HONEST.md) — verified status: what's tested, what
  isn't built, known CI gaps, and technical debt with file:line specifics.
- [CONTRIBUTING.md](CONTRIBUTING.md) — project layout, local setup, and the exact
  commands CI runs.
- [SECURITY.md](SECURITY.md) — how to report a vulnerability.
- [CHANGELOG.md](CHANGELOG.md) — notable changes (Keep a Changelog format).
- [docs/archive/BUILD_SUMMARY.md](docs/archive/BUILD_SUMMARY.md) — historical
  phase implementation notes.

## Known issues and deferred work

**Blocked / failed:**
- Native Rust AST rewrite; non-mac wheels.

**Rejected / deferred:**
- Kafka Streams/Ray support.

Full shipped/blocked/rejected detail: [`docs/internal/QUEUE_STATUS.md`](docs/internal/QUEUE_STATUS.md).

## Contributing

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) for layout,
setup, and the exact CI commands. Quick version:

```bash
cargo build --release --bin pybeamguard      # standalone CLI binary
cargo test -p pybeamguard-core               # Rust unit + integration tests
cargo fmt --all -- --check
cargo clippy --workspace -- -D warnings

pip install maturin pytest
maturin develop
pytest tests/                                # Python binding/CLI tests
```

Note: scope plain `cargo build`/`cargo test` to `-p pybeamguard-core`. The
`bindings/python` crate declares `pyo3`'s `extension-module` feature
unconditionally and only links correctly under `maturin`.

## Which family tools are here: `pybeamguard family`

PyBeamGuard is one of the 16 tools of the Data Pipeline Reliability & Quality family, which hand
findings to each other as PAIF 1.0 files ([who owns what](https://github.com/Mullassery/PyTaskWireCheck/blob/main/docs/family/ownership.md)).
`pybeamguard family` shows, from what is on this machine:

- which of the other tools are installed (in this Python environment, or on `PATH`), their
  versions and what each one covers; a tool found on `PATH` that cannot run is reported as
  broken, with the reason;
- which pipeline phases none of the installed tools covers, and which tool would;
- each tool's newest report in the findings inbox (`PAIF_OUTPUT_DIR`, or `--inbox DIR`):
  when it ran, which command, and how many findings of each severity.

```bash
pybeamguard family              # readable report
pybeamguard family --json       # family-report/1 JSON
pybeamguard family --no-probe   # do not run '<tool> --version' on the tools found
```

It exits 0, or 2 when `--inbox` names a directory that does not exist. Every PAIF report PyBeamGuard writes carries the
same view, without running anything, under `provenance.family`; `PAIF_FAMILY=0` leaves it
out.

## License

This project is licensed under the [Apache License 2.0](LICENSE).

# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

This file was introduced during a documentation/maturity pass on
2026-09-19. Versions and changes prior to that date are **not**
retroactively reconstructed here to avoid fabricating history — see
`git log` for the real commit history, and `docs/archive/` for retired
phase/completion reports. The current released version at the time this
file was created is **1.2.0** (published on PyPI and tagged up to
`v1.0.0` in git; `v1.1.x`/`v1.2.0` were version-bumped but not git-tagged
— see `docs/internal/ROADMAP_HONEST.md`).

## [1.5.0] - 2026-10-19

### Added
- AST check for `GroupByKey` without a `CombinePerKey`/`CombineValues`/`CombineGlobally`,
  reported as a medium-severity hot-key risk. Tests cover both the finding and
  the combiner-suppressed case.

## [1.4.0] - 2026-10-19

### Added
- `analyze --ast`: an optional Python AST inventory (transforms, sources,
  sinks, windowing) plus an AST-only finding when an unbounded source
  (`ReadFromPubSub`/`ReadFromKafka`) appears without a windowing transform.
  JSON output nests `analyzers` + `ast_inventory`; text appends the inventory.
  `--fail-on` also considers AST findings. Tests in `tests/test_ast_inventory.py`.

## [1.3.0] - 2026-10-19

### Added
- `pybeamguard analyze <directory>` recursively analyzes every `.py` file
  (skipping `__pycache__`, `.git`, `node_modules`, and virtualenvs). JSON output
  becomes a list of per-file reports; text output prefixes each file. `--fail-on`
  evaluates all files. `tests/test_directory_scan.py` covers discovery.

## [Unreleased]

### Changed
- **Breaking:** exit codes match the other gate tools: `0` pass, `1` policy violation, `2` no
  verdict, `130` interrupted. Errors that used to exit `1` now exit `2`, in both the Python
  command and the Rust binary. So does running without a command.
- **Breaking:** an unknown key in a rules or data-profile file is an error, so a typo no longer
  leaves the default in place.
- In a folder, Python files that import no pipeline framework are skipped with a warning.

### Fixed
- A pipeline with a syntax error exits `2` instead of passing. Reports for the other files are
  still printed.
- An analyzer failure is an error instead of an empty result.
- The Rust binary rejects unknown arguments and formats.

## [1.6.0] - 2026-12-14

### Added
- `pybeamguard family [--json] [--inbox DIR] [--no-probe]`: which tools of the Data Pipeline
  Reliability & Quality family are installed (versions, what each covers, and any found on
  `PATH` that cannot run), which pipeline phases none of them covers, and each tool's newest
  report in the findings inbox. Every PAIF report carries the same view under
  `provenance.family` (`PAIF_FAMILY=0` leaves it out).
- `pybeamguard analyze --paif`: every finding as `BEAM.<ID>` on the pipeline file, with a
  `late_data` check for streaming jobs. Statically named reads and writes (BigQuery, Pub/Sub,
  Kafka, files) are attached as upstream/downstream resources; `--resource` names the pipeline
  as other tools know it. Part of the Data Pipeline Reliability & Quality family: findings are written as PAIF 1.0, the family's shared format, and with `PAIF_OUTPUT_DIR` set a copy goes to the family's inbox, where PyTaskWireCheck merges them.

### Fixed
- A release with no PyPI publishing method configured (no `PYPI_API_TOKEN` secret, no trusted
  publisher) now fails, saying what is missing. Before, it passed green with nothing on PyPI.
- A file that cannot be analyzed is reported as `BEAM.ANALYSIS.FAILED` instead of aborting the
  run; input errors exit 2.
- `crates/core/src/parser.rs`: `beam.WindowInto(GlobalWindows())` was never
  detected as a windowing operation (`windowing_re` matched
  `Windowing`/`FixedWindows`/`SlidingWindows`/`SessionWindows` but not
  `WindowInto`/`GlobalWindows`), which silently disabled
  `WINDOWING_GLOBAL_NO_TRIGGER` — a High-severity finding whose entire
  purpose is to catch a global window with no trigger — for every pipeline
  that actually uses `GlobalWindows()`. Added `WindowInto` to the pattern.
  See `docs/internal/ROADMAP_HONEST.md` for the reproduction and regression test.
- `crates/core/src/analyzers/reliability.rs`: `RELIABILITY_NO_ERROR_HANDLING`
  was gated on a pipeline-wide "does *any* ParDo have side outputs" flag
  instead of the specific ParDo node's own `has_side_outputs`, so a
  parsing/decoding ParDo with no error handling of its own was silently
  never flagged as long as some unrelated ParDo elsewhere in the pipeline
  had side outputs for its own purposes. Fixed to check the node's own
  field.
- `crates/core/src/analyzers/synthesis.rs`: `SynthesisEngine`'s summary
  line and `TextReporter`'s top-of-report aggregate both used the literal
  phrase "Overall Risk Score N/100" for two differently-scaled,
  opposite-polarity metrics (higher = riskier vs. higher = healthier),
  appearing together in the same text report. Renamed the
  `SynthesisEngine` display string to "Pipeline Health Score" (the
  underlying `overall_risk_score` field/metric name is unchanged to avoid
  a breaking API change in the JSON output / Python bindings).

## [1.2.2] - 2026-10-17

### Fixed
- Audit remediation: security hardening, correctness fixes, and lint/CI gates.

## [1.2.1] - 2026-09-22

### Added
- `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, this
  `CHANGELOG.md`, and `docs/internal/ROADMAP_HONEST.md`.
- `.github/dependabot.yml` (cargo, pip, and github-actions ecosystems).
- `.github/ISSUE_TEMPLATE/bug_report.yml` and `feature_request.yml`,
  `.github/pull_request_template.md`.
- A `security-audit` job in CI running `cargo audit` (informational,
  non-blocking — see `docs/internal/ROADMAP_HONEST.md`).

### Fixed
- `.github/workflows/release.yml`: referenced `BUILD_SUMMARY.md` at the
  repo root, which no longer exists there (moved to
  `docs/archive/BUILD_SUMMARY.md` in a prior commit) — the release's
  "Create Release" step would have failed to attach it.
- `.github/workflows/release.yml`: bumped `actions/checkout@v3` →
  `@v4` and `actions/upload-artifact@v3` → `@v4` (v3 of
  `upload-artifact` is deprecated/retired by GitHub); also gave each
  matrix OS's upload a unique artifact name (`${{ matrix.artifact }}`
  instead of a shared `binaries` name), since `upload-artifact@v4` no
  longer allows multiple uploads under the same name across a matrix.
- `.github/workflows/release.yml`: the `test`/`lint` jobs ran
  `cargo test --release` / `cargo fmt -- --check` / `cargo clippy -- -D
  warnings` without scoping to `-p pybeamguard-core`, unlike `ci.yml`
  (which was fixed for exactly this failure mode — see its inline
  comment and `README.md`'s Known Issues). Scoped them to match.
- `.github/workflows/release.yml`: the Windows branch of the "Prepare
  artifacts" step used `copy target\release\pybeamguard.exe ...`, a
  Windows `cmd.exe` builtin, inside a step explicitly declared
  `shell: bash` — `copy` does not exist in bash. Changed to
  `cp target/release/pybeamguard.exe ...`.
- `.github/workflows/release.yml`: `softprops/action-gh-release@v1` →
  `@v2` (actionlint flagged v1's runner as end-of-life).
- `README.md`: version badge said `1.1.2`; actual current version
  (`Cargo.toml`/`pyproject.toml`) is `1.2.0`.
- `.gitignore`: removed a `Cargo.lock` ignore rule that was already
  ineffective (the file is, correctly, tracked in git — this workspace
  produces binaries, so Cargo.lock should be committed) but misleading
  to read.
- `crates/core/src/analyzers/hotkey.rs:165`: replaced a
  `measured_cardinality.unwrap()` inside the `HOTKEY_HIGH_RISK` finding
  description with an explicit `if let Some(cardinality) =
  measured_cardinality.filter(|_| high_cardinality_measured)` match.
  Behavior is unchanged (still only formats the cardinality when the
  same condition that used to gate the unwrap holds), but it no longer
  relies on an invariant between two separate branches to avoid a
  panic — a future refactor of the surrounding code can't silently
  reintroduce one. Verified via `cargo test -p pybeamguard-core` (78
  unit + 13 integration tests, all passing) and `cargo clippy
  --workspace -- -D warnings` (0 warnings).

### Changed
- `.github/workflows/ci.yml`: the `security-audit` job's `cargo audit`
  step was run for real against the live RustSec advisory database in
  this pass (network access available this time) — 77 crate
  dependencies scanned, 0 vulnerabilities found. Promoted the job from
  `continue-on-error: true` to a hard gate now that it's confirmed to
  pass rather than being unverified (see `docs/internal/ROADMAP_HONEST.md`).

"""Command-line entry point for the ``pybeamguard`` console script.

This is what `pip install pybeamguard && pybeamguard ...` actually runs
(wired up via ``[project.scripts]`` in ``pyproject.toml``). It is a thin
Python wrapper around the compiled PyO3 extension module
(:mod:`pybeamguard.pybeamguard`, re-exported as ``pybeamguard.core``).

Note this is a *different* binary from ``crates/core/src/bin/pybeamguard.rs``,
the standalone Rust CLI distributed via GitHub Releases. That Rust binary has
no Python dependency at all; this module exists because the PyPI wheel only
ships the compiled extension module (built by maturin), not the separate
Rust binary, so a pure-Python entry point is required to give `pip install`
users a `pybeamguard` command. The two intentionally mirror each other's
flags and output so behavior is consistent regardless of how the tool was
installed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from . import __version__, _family

# The CI exit-code contract shared by the family's gate tools (see "CI Exit
# Codes & Failure Modes" in the README). 0 and 1 are verdicts; 2 means there is
# none, so an incomplete run exits 2 even when it also found a violation.
EXIT_PASS = 0
EXIT_VIOLATION = 1
EXIT_ERROR = 2
EXIT_INTERRUPTED = 130

# How the native parsers say "this file does not use the framework". Expected
# for a helper module in a scanned directory, unlike every other failure.
_NOT_A_PIPELINE = (
    "No Apache Beam imports detected",
    "No Flink DataStream/Table API constructs",
    "No PySpark constructs",
)

_SEVERITY_ORDER = {
    "info": 1,
    "low": 2,
    "medium": 3,
    "high": 4,
    "critical": 5,
}


def _severity_rank(value: str) -> int:
    return _SEVERITY_ORDER.get(value.lower(), 0)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pybeamguard",
        description="Apache Beam & Dataflow pipeline analysis platform.",
    )
    parser.add_argument(
        "--version",
        action="store_true",
        help="Show the installed pybeamguard version and exit.",
    )

    subparsers = parser.add_subparsers(dest="command")

    analyze_parser = subparsers.add_parser(
        "analyze", help="Analyze a Beam pipeline Python file."
    )
    analyze_parser.add_argument("pipeline", help="Path to a pipeline source .py file.")
    analyze_parser.add_argument(
        "--framework",
        choices=["beam", "flink", "spark"],
        default="beam",
        help="Pipeline framework: beam (default), flink, or spark.",
    )
    analyze_parser.add_argument(
        "--format",
        choices=["text", "json"],
        default="text",
        help="Output format (default: text).",
    )
    analyze_parser.add_argument(
        "--data-profile",
        dest="data_profile",
        default=None,
        metavar="FILE",
        help="Path to a data profile JSON file (optional).",
    )
    analyze_parser.add_argument(
        "--rules",
        dest="rules",
        default=None,
        metavar="FILE",
        help=(
            "Path to a YAML rules file overriding analyzer thresholds/"
            "patterns (optional; beam and spark only)."
        ),
    )
    analyze_parser.add_argument(
        "--ast",
        action="store_true",
        help="Add a Python AST inventory (sources/sinks/windowing) and AST-only findings.",
    )
    analyze_parser.add_argument(
        "--fail-on",
        dest="fail_on",
        default=None,
        metavar="SEVERITY",
        choices=["info", "low", "medium", "high", "critical", "never"],
        help=(
            "Exit 1 if any finding meets or exceeds "
            "this severity (info|low|medium|high|critical). Useful for "
            "gating CI builds. With --paif the default is high; 'never' "
            "turns the gate off."
        ),
    )
    paif = analyze_parser.add_argument_group(
        "PAIF (the Data Pipeline Reliability & Quality family's finding format)"
    )
    paif.add_argument(
        "--paif",
        action="store_true",
        help="Write every finding as a PAIF 1.0 document instead of the report.",
    )
    paif.add_argument(
        "--output",
        default=None,
        metavar="FILE",
        help="With --paif: where to write the document (default: stdout).",
    )
    paif.add_argument(
        "--resource",
        default=None,
        metavar="ID",
        help=(
            "With --paif: the name this pipeline has in other tools, e.g. "
            "airflow.task:orders_daily.run_beam, so their findings line up "
            "with this one's."
        ),
    )

    family_parser = subparsers.add_parser("family", help=_family.HELP)
    _family.configure_parser(family_parser)

    return parser


def _pipeline_files(path: str) -> List[str]:
    """A single `.py` file, or every `.py` under a directory (sorted)."""
    target = Path(path)
    if target.is_file():
        return [str(target)]
    if not target.is_dir():
        return []
    files: List[str] = []
    for root, dirs, names in os.walk(target):
        dirs[:] = sorted(
            d for d in dirs if d not in {"__pycache__", ".git", "node_modules", ".venv", "venv"}
        )
        for name in sorted(names):
            if name.endswith(".py"):
                files.append(str(Path(root) / name))
    return files


def _error(message: str) -> int:
    """Print an error that leaves the run without a verdict."""
    print(message, file=sys.stderr)
    return EXIT_ERROR


def _is_not_a_pipeline(error: str) -> bool:
    return error.startswith(_NOT_A_PIPELINE)


def _syntax_failure(inventory: dict) -> Optional[str]:
    """The native analyzers match text, so they "pass" a file Python cannot parse."""
    error = inventory.get("syntax_error")
    return f"not valid Python: {error}" if error else None


def _finish(failures: Sequence[Tuple[str, str]], code: int) -> int:
    """``code``, or 2 when a pipeline could not be fully analyzed."""
    for path, error in failures:
        print(f"Error: Analysis failed for '{path}': {error}", file=sys.stderr)
    return EXIT_ERROR if failures else code


def _warn_rules_ignored(args: argparse.Namespace) -> None:
    if args.rules and args.framework == "flink":
        print(
            "Warning: --rules has no effect with --framework flink "
            "(Flink's analyzer suite has no rule-driven thresholds).",
            file=sys.stderr,
        )


def _cmd_analyze(args: argparse.Namespace) -> int:
    if args.fail_on == "never" and not args.paif:
        return _error("Error: --fail-on never only applies with --paif.")
    if not args.paif and (args.output or args.resource):
        return _error("Error: --output and --resource only apply with --paif.")
    if args.paif:
        return _cmd_analyze_paif(args)

    from . import core as native  # local import: keeps --help usable even if the native module failed to load

    if native is None:
        return _error("Error: PyBeamGuard native bindings are not available in this install.")
    loaded = _read_inputs(args)
    if isinstance(loaded, str):
        return _error(loaded)
    sources, data_profile_json, rules_yaml = loaded
    _warn_rules_ignored(args)

    json_report, text_report, structured = {
        "beam": (native.get_json_report, native.get_text_report, native.analyze_structured),
        "flink": (
            native.get_flink_json_report,
            native.get_flink_text_report,
            native.analyze_flink_structured,
        ),
        "spark": (
            native.get_spark_json_report,
            native.get_spark_text_report,
            native.analyze_spark_structured,
        ),
    }[args.framework]

    # Flink's report/structured functions don't accept a rules_yaml
    # parameter (no rule-driven analyzers), so it's only passed for beam/spark.
    extra_args = () if args.framework == "flink" else (rules_yaml,)

    from .ast_inventory import inventory_source, render_text as render_ast

    is_directory = Path(args.pipeline).is_dir()
    threshold = _severity_rank(args.fail_on) if args.fail_on else None
    breached = False
    analyzed: List[Tuple[str, str, dict]] = []  # (path, report, AST inventory)
    failures: List[Tuple[str, str]] = []
    for path, code in sources:
        inventory = inventory_source(code)
        try:
            report = (json_report if args.format == "json" else text_report)(
                code, data_profile_json, *extra_args
            )
            results = structured(code, data_profile_json, *extra_args) if threshold else []
        except Exception as e:  # native bindings raise plain Python exceptions
            if is_directory and _is_not_a_pipeline(str(e)):
                print(f"Warning: skipped '{path}': {e}", file=sys.stderr)
            else:
                failures.append((path, str(e)))
            continue
        syntax_error = _syntax_failure(inventory)
        if syntax_error:
            failures.append((path, syntax_error))
        analyzed.append((path, report, inventory))
        if threshold:
            severities = [str(f.severity) for result in results for f in result.findings]
            if args.ast:
                severities += [f["severity"] for f in inventory.get("findings", [])]
            breached = breached or any(_severity_rank(s) >= threshold for s in severities)

    if not analyzed:
        if not failures:
            return _error(f"Error: no {args.framework} pipelines found in '{args.pipeline}'")
        return _finish(failures, EXIT_ERROR)

    if args.format == "json":
        parsed = [json.loads(report) for _path, report, _inventory in analyzed]
        if args.ast:
            if len(sources) == 1:
                parsed = {"analyzers": parsed[0], "ast_inventory": analyzed[0][2]}
            else:
                parsed = [
                    {"file": path, "analyzers": item, "ast_inventory": inventory}
                    for (path, _report, inventory), item in zip(analyzed, parsed)
                ]
        print(json.dumps(parsed, indent=2))
    else:
        outputs: List[str] = []
        for path, report, _inventory in analyzed:
            if len(sources) > 1:
                outputs.append(f"== {path} ==")
            outputs.append(report)
        text = "\n".join(outputs)
        if args.ast:
            text += "\n\n" + "\n\n".join(render_ast(item[2]) for item in analyzed)
        print(text)

    if breached:
        print(
            f"\n--fail-on {args.fail_on}: at least one finding meets or exceeds this severity.",
            file=sys.stderr,
        )
    return _finish(failures, EXIT_VIOLATION if breached else EXIT_PASS)


def _read_inputs(args: argparse.Namespace):
    """(sources, data_profile_json, rules_yaml) or an error message."""
    files = _pipeline_files(args.pipeline)
    if not files:
        return f"Error: no Python pipeline files found at '{args.pipeline}'"
    sources: List[Tuple[str, str]] = []
    for path in files:
        try:
            with open(path, "r", encoding="utf-8") as f:
                sources.append((path, f.read()))
        except (OSError, UnicodeDecodeError) as e:
            return f"Error reading pipeline file '{path}': {e}"
    data_profile_json: Optional[str] = None
    if args.data_profile:
        try:
            with open(args.data_profile, "r", encoding="utf-8") as f:
                data_profile_json = f.read()
            json.loads(data_profile_json)
        except (OSError, UnicodeDecodeError) as e:
            return f"Error reading data profile file '{args.data_profile}': {e}"
        except json.JSONDecodeError as e:
            return f"Error parsing data profile JSON '{args.data_profile}': {e}"
    rules_yaml: Optional[str] = None
    if args.rules and args.framework != "flink":
        try:
            with open(args.rules, "r", encoding="utf-8") as f:
                rules_yaml = f.read()
        except (OSError, UnicodeDecodeError) as e:
            return f"Error reading rules file '{args.rules}': {e}"
    return sources, data_profile_json, rules_yaml


def _cmd_analyze_paif(args: argparse.Namespace) -> int:
    from . import _paif, paif_report
    from . import core as native
    from .ast_inventory import inventory_source

    if native is None:
        return _error("Error: PyBeamGuard native bindings are not available in this install.")
    try:
        same_as = paif_report.check_resource(args.resource)
    except paif_report.PaifInputError as e:
        return _error(f"Error: {e}")
    loaded = _read_inputs(args)
    if isinstance(loaded, str):
        return _error(loaded)
    sources, data_profile_json, rules_yaml = loaded
    _warn_rules_ignored(args)
    report = {
        "beam": native.get_json_report,
        "flink": native.get_flink_json_report,
        "spark": native.get_spark_json_report,
    }[args.framework]
    extra_args = () if args.framework == "flink" else (rules_yaml,)

    inputs = [path for path, _ in sources]
    inputs += [p for p in (args.data_profile, args.rules) if p]
    doc = paif_report.new_document(["pybeamguard", *sys.argv[1:]], inputs, args.pipeline)
    failures: List[Tuple[str, str]] = []
    skipped: List[Tuple[str, str]] = []
    is_directory = Path(args.pipeline).is_dir()
    analyzed = 0
    with _paif.otel_span("pybeamguard.analyze", doc, {"pipeline.framework": args.framework}):
        for path, code in sources:
            inventory = inventory_source(code)
            try:
                analyzers = json.loads(report(code, data_profile_json, *extra_args))
            except Exception as e:  # native bindings raise plain Python exceptions
                expected = is_directory and _is_not_a_pipeline(str(e))
                (skipped if expected else failures).append((path, str(e)))
                paif_report.add_failure(doc, args.framework, path, str(e))
                continue
            analyzed += 1
            syntax_error = _syntax_failure(inventory)
            if syntax_error:
                failures.append((path, syntax_error))
                paif_report.add_failure(doc, args.framework, path, syntax_error)
            paif_report.add_pipeline(
                doc,
                framework=args.framework,
                path=path,
                analyzers=analyzers,
                inventory=inventory,
                include_ast_findings=args.ast,
                same_as=same_as,
            )
    if not analyzed:
        path, error = (failures or skipped)[0]
        return _error(f"Analysis failed for '{path}': {error}")
    try:
        doc.write(args.output)
    except OSError as e:
        return _error(f"Error: {e}")
    for path, error in skipped:
        print(f"Warning: '{path}' was not analyzed ({error}); reported as BEAM.ANALYSIS.FAILED.", file=sys.stderr)
    return _finish(failures, paif_report.exit_code(doc, args.fail_on))


def _dispatch(argv: Optional[Sequence[str]]) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.version:
        print(f"pybeamguard {__version__}")
        return EXIT_PASS

    if args.command == "analyze":
        return _cmd_analyze(args)
    if args.command == "family":
        return _family.run_args(args, "PyBeamGuard")

    # Nothing was checked, e.g. an empty variable in a CI script.
    parser.print_help()
    return EXIT_ERROR


def main(argv: Optional[Sequence[str]] = None) -> int:
    try:
        code = _dispatch(argv)
        sys.stdout.flush()
        return code
    except SystemExit:
        raise  # argparse: 0 for --help, 2 for bad usage
    except KeyboardInterrupt:
        print("Interrupted", file=sys.stderr)
        return EXIT_INTERRUPTED
    except BrokenPipeError:
        # The reader went away; stop Python failing again when it flushes at exit.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return EXIT_ERROR
    except BaseException as e:  # a Rust panic is not an Exception
        # Uncaught, Python would exit 1, which means "a finding reached --fail-on".
        print(f"Error: unexpected {type(e).__name__}: {e}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())

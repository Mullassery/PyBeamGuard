"""Python AST inventory for Beam pipelines.

The native analyzers are intentionally fast regex/line-based scans. This module
adds a small, optional AST pass that can see actual call structure: which
sources/sinks are used, whether any windowing transform appears, and whether an
unbounded source (Pub/Sub, Kafka) is used without a window. It does not try to
replace the native analyzers.
"""

from __future__ import annotations

import ast
from typing import Any, Dict, List

_UNBOUNDED_SOURCES = {
    "ReadFromPubSub",
    "ReadFromKafka",
    "ReadFromPubsub",
}
_WINDOWING = {
    "WindowInto",
    "FixedWindows",
    "SlidingWindows",
    "Sessions",
}
_SINKS = {
    "WriteToPubSub",
    "WriteToKafka",
    "WriteToBigQuery",
    "WriteToText",
    "WriteToParquet",
}

# Every read/write whose target can be named statically, and where the target
# is: (keyword arguments to look in, in order; resource type of the target).
# Positional argument 0 is tried after the keywords.
_IO = {
    "ReadFromBigQuery": ("source", ("table", "query"), "dataset"),
    "WriteToBigQuery": ("sink", ("table",), "dataset"),
    "ReadFromPubSub": ("source", ("subscription", "topic"), "pubsub.topic"),
    "ReadFromPubsub": ("source", ("subscription", "topic"), "pubsub.topic"),
    "WriteToPubSub": ("sink", ("topic",), "pubsub.topic"),
    "ReadFromKafka": ("source", ("topics",), "kafka.topic"),
    "WriteToKafka": ("sink", ("topic",), "kafka.topic"),
    "ReadFromText": ("source", ("file_pattern",), "file"),
    "WriteToText": ("sink", ("file_path_prefix",), "file"),
    "ReadFromParquet": ("source", ("file_pattern",), "file"),
    "WriteToParquet": ("sink", ("file_path_prefix",), "file"),
    "ReadFromAvro": ("source", ("file_pattern",), "file"),
    "WriteToAvro": ("sink", ("file_path_prefix",), "file"),
}


def _literal(node: ast.AST) -> List[str]:
    """String constants in a literal argument (a str, or a list/tuple of them)."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value:
        return [node.value]
    if isinstance(node, (ast.List, ast.Tuple)):
        return [v for item in node.elts for v in _literal(item)]
    return []


def _io_targets(name: str, call: ast.Call) -> List[Dict[str, Any]]:
    """The statically named targets of one read/write call ([] when dynamic)."""
    direction, keywords, resource_type = _IO[name]
    values: List[str] = []
    for keyword in keywords:
        for kw in call.keywords:
            if kw.arg == keyword:
                values = _literal(kw.value)
        if values:
            break
    if not values and call.args:
        values = _literal(call.args[0])
    if name == "ReadFromBigQuery" and values and " " in values[0].strip():
        return []  # a SQL query, not a table name
    return [
        {
            "transform": name,
            "direction": direction,
            "type": resource_type,
            "target": value,
            "line": getattr(call, "lineno", None),
        }
        for value in values
    ]


def _callee(node: ast.AST) -> str:
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Call):
        return _callee(node.func)
    return ""


def inventory_source(source: str) -> Dict[str, Any]:
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        return {
            "parsed": False,
            "syntax_error": f"{exc.msg} (line {exc.lineno})",
            "transforms": [],
            "sources": [],
            "sinks": [],
            "has_windowing": False,
            "io": [],
            "findings": [],
        }

    transforms: List[str] = []
    sources: List[str] = []
    sinks: List[str] = []
    has_windowing = False
    has_group_by_key = False
    has_combine = False
    findings: List[Dict[str, str]] = []
    io: List[Dict[str, Any]] = []

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = _callee(node)
        if not name:
            continue
        transforms.append(name)
        if name in _IO:
            io.extend(_io_targets(name, node))
        if name in _UNBOUNDED_SOURCES:
            sources.append(name)
        if name in _SINKS:
            sinks.append(name)
        if name in _WINDOWING:
            has_windowing = True
        if name == "GroupByKey":
            has_group_by_key = True
        if name in {"CombinePerKey", "CombineGlobally", "CombineValues"}:
            has_combine = True

    if has_group_by_key and not has_combine:
        findings.append(
            {
                "id": "group_by_key_without_combine",
                "severity": "medium",
                "message": "GroupByKey without a CombinePerKey/CombineValues can create a hot-key bottleneck; prefer a combiner when the aggregation is associative.",
            }
        )

    if sources and not has_windowing:
        findings.append(
            {
                "id": "unbounded_source_without_window",
                "severity": "high",
                "message": "Unbounded source (%s) has no WindowInto/FixedWindows/SlidingWindows/Sessions transform in this file."
                % ", ".join(sorted(set(sources))),
            }
        )

    return {
        "parsed": True,
        "syntax_error": None,
        "transforms": sorted(set(transforms)),
        "sources": sorted(set(sources)),
        "sinks": sorted(set(sinks)),
        "has_windowing": has_windowing,
        "io": sorted(io, key=lambda item: (item["line"] or 0, item["target"])),
        "findings": findings,
    }


def render_text(inventory: Dict[str, Any]) -> str:
    if not inventory.get("parsed"):
        return "AST: parse failed: %s" % inventory.get("syntax_error")
    lines = [
        "AST inventory:",
        "  transforms: %s" % (", ".join(inventory["transforms"]) or "(none)"),
        "  sources: %s" % (", ".join(inventory["sources"]) or "(none)"),
        "  sinks: %s" % (", ".join(inventory["sinks"]) or "(none)"),
        "  windowing: %s" % ("yes" if inventory["has_windowing"] else "no"),
    ]
    for item in inventory.get("io", []):
        lines.append(
            "  %s %s: %s" % ("reads" if item["direction"] == "source" else "writes", item["type"], item["target"])
        )
    for finding in inventory["findings"]:
        lines.append("  ! [%s] %s" % (finding["severity"], finding["message"]))
    return "\n".join(lines)

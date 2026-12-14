"""PyBeamGuard results as PAIF 1.0 findings.

One finding per analyzer finding, on the pipeline file it came from:

* ``resource``: ``beam.pipeline:<file>`` (``flink.job:`` / ``spark.app:`` for
  the other frameworks).
* ``rule_id``: ``BEAM.<analyzer finding id>`` with the per-stage index removed
  (``SHUFFLE_GROUPBYKEY_1`` -> ``BEAM.SHUFFLE_GROUPBYKEY``); AST findings are
  ``BEAM.AST.<ID>``.
* ``category``: from the finding type (performance, cost, execution,
  configuration, security), except windowing/watermark findings, which are
  ``late_data``, and at-least-once delivery, which is ``idempotency``.
* ``related_resources``: what the pipeline reads (``upstream``) and writes
  (``downstream``) when the target is a literal in the code, e.g.
  ``WriteToBigQuery("proj:sales.orders")`` -> ``dataset:proj:sales.orders``;
  plus ``--resource`` (``same_as``), the name the pipeline has elsewhere,
  e.g. the Airflow task that launches it.

Nothing is dropped: every analyzer finding, including informational ones,
becomes a PAIF finding.
"""

from __future__ import annotations

import os
import re
from typing import Any, Dict, Iterable, List, Optional, Sequence

from . import _paif
from . import __version__

TOOL = "PyBeamGuard"
_RESOURCE_TYPE = {"beam": "beam.pipeline", "flink": "flink.job", "spark": "spark.app"}
_CATEGORY = {
    "PerformanceRisk": "performance",
    "ScalabilityRisk": "performance",
    "CostRisk": "cost",
    "ReliabilityRisk": "execution",
    "AntiPattern": "performance",
    "ConfigurationIssue": "configuration",
    "SecurityRisk": "security",
}
_LATE_DATA = re.compile(r"WINDOW|WATERMARK|LATENESS|TRIGGER")
_INDEX = re.compile(r"_\d+$")
_RESOURCE_ID = re.compile(r"^[a-z][a-z0-9_.\-]*:.+$")


class PaifInputError(ValueError):
    """A ``--resource`` value that is not a PAIF resource id."""


def new_document(command: Sequence[str], inputs: Sequence[str], path: str) -> _paif.PaifDocument:
    return _paif.PaifDocument(
        TOOL,
        __version__,
        command=command,
        inputs=inputs,
        scope=_paif.scope_from(key="beam.pipelines:" + os.path.abspath(path)),
    )


def pipeline_id(framework: str, path: str) -> str:
    return f"{_RESOURCE_TYPE[framework]}:{os.path.relpath(path)}"


def rule_id(native_id: str) -> str:
    return "BEAM." + _INDEX.sub("", native_id.strip().upper())


def category(native_id: str, finding_type: Optional[str]) -> str:
    upper = native_id.upper()
    if "AT_LEAST_ONCE" in upper:
        return "idempotency"
    if _LATE_DATA.search(upper):
        return "late_data"
    return _CATEGORY.get(str(finding_type or ""), "execution")


def check_resource(value: Optional[str]) -> Optional[str]:
    if value and not _RESOURCE_ID.match(value):
        raise PaifInputError(
            f"--resource {value!r} is not a PAIF resource id; use <type>:<name>, "
            "e.g. airflow.task:orders_daily.transform"
        )
    return value


def io_relations(inventory: Dict[str, Any]) -> List[Dict[str, Any]]:
    related = []
    seen = set()
    for item in inventory.get("io", []):
        rid = f"{item['type']}:{item['target']}"
        relation = "upstream" if item["direction"] == "source" else "downstream"
        if (rid, relation) not in seen:
            seen.add((rid, relation))
            related.append({"id": rid, "relation": relation, "distance": 1})
    return related


def add_pipeline(
    doc: _paif.PaifDocument,
    *,
    framework: str,
    path: str,
    analyzers: Iterable[Dict[str, Any]],
    inventory: Dict[str, Any],
    include_ast_findings: bool,
    same_as: Optional[str] = None,
) -> None:
    """Add every finding of one pipeline file."""
    resource = pipeline_id(framework, path)
    related = io_relations(inventory)
    if same_as:
        related.append({"id": same_as, "relation": "same_as"})
    late_data_findings = 0
    for analyzer in analyzers:
        name = analyzer.get("analyzer_name", "analyzer")
        for item in analyzer.get("findings", []):
            native_id = str(item.get("id") or "UNKNOWN")
            cat = category(native_id, item.get("finding_type"))
            late_data_findings += cat == "late_data"
            nodes = list(item.get("affected_nodes") or [])
            evidence: Dict[str, Any] = {
                "analyzer": name,
                "finding_id": native_id,
                "finding_type": item.get("finding_type"),
                "affected_nodes": nodes,
                "confidence": item.get("confidence"),
                "framework": framework,
            }
            impact = item.get("estimated_impact")
            if impact:
                evidence["estimated_impact"] = {k: v for k, v in impact.items() if v is not None}
            message = str(item.get("title") or native_id)
            if item.get("description"):
                message = f"{message}: {item['description']}"
            doc.add(
                rule_id(native_id),
                str(item.get("severity", "info")).lower(),
                cat,
                resource,
                message,
                evidence=evidence,
                recommendation=item.get("recommendation"),
                related=related,
                discriminator=native_id + "|" + ",".join(nodes),
                path=path,
            )
    if include_ast_findings:
        for item in inventory.get("findings", []):
            cat = category(item["id"], "ReliabilityRisk")
            late_data_findings += cat == "late_data"
            doc.add(
                "BEAM.AST." + item["id"].upper(),
                item["severity"],
                cat,
                resource,
                item["message"],
                evidence={
                    "analyzer": "ast_inventory",
                    "sources": inventory.get("sources", []),
                    "has_windowing": inventory.get("has_windowing", False),
                },
                related=related,
                path=path,
            )
    streaming = bool(inventory.get("sources")) or framework == "flink" or late_data_findings
    if streaming:
        doc.check(
            "late_data",
            resource,
            late_data_findings == 0,
            "windowing, triggers, allowed lateness and watermarks are configured"
            if late_data_findings == 0
            else f"{late_data_findings} windowing/watermark finding(s)",
        )


def add_failure(doc: _paif.PaifDocument, framework: str, path: str, error: str) -> None:
    """A file the analyzers could not read: reported, never skipped."""
    doc.add(
        "BEAM.ANALYSIS.FAILED",
        "low",
        "execution",
        pipeline_id(framework, path),
        f"{_RESOURCE_TYPE[framework]} analysis failed for {path}: {error}",
        evidence={"framework": framework, "error": error},
        recommendation=(
            "Check that the file is a pipeline for this framework (--framework) "
            "and that it parses; findings for it are missing until it does."
        ),
        path=path,
    )


def exit_code(doc: _paif.PaifDocument, fail_on: Optional[str]) -> int:
    threshold = fail_on or "high"
    if threshold == "never" or doc.worst is None:
        return 0
    return int(_paif.SEVERITIES.index(doc.worst) <= _paif.SEVERITIES.index(threshold))

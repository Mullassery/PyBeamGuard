"""PAIF output of ``pybeamguard analyze --paif``: complete, schema-valid, linked."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from pybeamguard import core
from pybeamguard.ast_inventory import inventory_source
from pybeamguard.cli import main

pytestmark = pytest.mark.skipif(core is None, reason="native bindings not built")

ROOT = Path(__file__).resolve().parent.parent
EXAMPLE = str(ROOT / "examples" / "pipeline_simple.py")
SCHEMA = json.loads((Path(__file__).parent / "paif-1.0.schema.json").read_text())

STREAMING = '''
import apache_beam as beam
with beam.Pipeline() as p:
    (p | beam.io.ReadFromPubSub(subscription="projects/p/subscriptions/orders")
       | beam.Map(lambda x: x)
       | beam.io.WriteToBigQuery(table="proj:sales.orders"))
'''


def _validate(doc: dict) -> None:
    jsonschema = pytest.importorskip("jsonschema")
    jsonschema.validate(doc, SCHEMA)


def _run(capsys, *argv: str):
    code = main(list(argv))
    captured = capsys.readouterr()
    return code, (json.loads(captured.out) if captured.out.strip() else {}), captured.err


def test_every_analyzer_finding_is_exported(capsys):
    code, doc, _ = _run(capsys, "analyze", EXAMPLE, "--paif", "--fail-on", "never")
    assert code == 0
    _validate(doc)
    assert doc["tool"]["name"] == "PyBeamGuard"
    assert doc["scope"]["key"].startswith("beam.pipelines:")
    native = json.loads(core.get_json_report(Path(EXAMPLE).read_text(), None, None))
    assert len(doc["findings"]) == sum(len(a["findings"]) for a in native)
    rules = {f["rule_id"]: f for f in doc["findings"]}
    assert rules["BEAM.SHUFFLE_CONSECUTIVE"]["category"] == "cost"
    assert rules["BEAM.SHUFFLE_GROUPBYKEY"]["evidence"]["finding_id"] == "SHUFFLE_GROUPBYKEY_1"
    related = rules["BEAM.SHUFFLE_CONSECUTIVE"]["related_resources"]
    assert {"id": "file:output.txt", "relation": "downstream", "distance": 1} in related
    fingerprints = [f["fingerprint"] for f in doc["findings"]]
    assert len(set(fingerprints)) == len(fingerprints)


def test_streaming_pipeline_links_datasets_and_checks_late_data(capsys, tmp_path):
    path = tmp_path / "stream.py"
    path.write_text(STREAMING)
    out = tmp_path / "out" / "beam.paif.json"
    code, _, _ = _run(
        capsys, "analyze", str(path), "--paif", "--ast", "--output", str(out),
        "--resource", "airflow.task:orders_daily.run_beam",
    )
    doc = json.loads(out.read_text())
    _validate(doc)
    assert code == 1  # the unwindowed unbounded source is high
    ast = [f for f in doc["findings"] if f["rule_id"] == "BEAM.AST.UNBOUNDED_SOURCE_WITHOUT_WINDOW"]
    assert ast and ast[0]["category"] == "late_data"
    related = {(r["id"], r["relation"]) for r in ast[0]["related_resources"]}
    assert ("pubsub.topic:projects/p/subscriptions/orders", "upstream") in related
    assert ("dataset:proj:sales.orders", "downstream") in related
    assert ("airflow.task:orders_daily.run_beam", "same_as") in related
    [check] = doc["checks"]
    assert check["kind"] == "late_data" and check["passed"] is False
    assert check["resource"] == ast[0]["resource"]["id"]


def test_input_errors_exit_2_and_say_what_is_wrong(capsys, tmp_path):
    code, _, err = _run(capsys, "analyze", str(tmp_path / "missing.py"), "--paif")
    assert code == 2 and "missing.py" in err
    code, _, err = _run(capsys, "analyze", EXAMPLE, "--paif", "--resource", "no colon")
    assert code == 2 and "<type>:<name>" in err
    code, _, err = _run(capsys, "analyze", EXAMPLE, "--framework", "flink", "--paif")
    assert code == 2 and "Flink" in err
    # unchanged without --paif
    code, _, err = _run(capsys, "analyze", str(tmp_path / "missing.py"))
    assert code == 1
    code, _, err = _run(capsys, "analyze", EXAMPLE, "--output", "x.json")
    assert code == 1 and "--paif" in err


FLINK = """
from pyflink.datastream import StreamExecutionEnvironment
env = StreamExecutionEnvironment.get_execution_environment()
env.from_collection([1, 2]).key_by(lambda x: x).print()
env.execute("job")
"""


def test_a_file_that_fails_is_reported_not_skipped(capsys, tmp_path):
    (tmp_path / "job.py").write_text(FLINK)
    (tmp_path / "helpers.py").write_text("def helper():\n    return 1\n")
    code, doc, err = _run(
        capsys, "analyze", str(tmp_path), "--framework", "flink", "--paif", "--fail-on", "never"
    )
    assert code == 0
    _validate(doc)
    failed = [f for f in doc["findings"] if f["rule_id"] == "BEAM.ANALYSIS.FAILED"]
    assert [f["resource"]["location"]["path"] for f in failed] == [str(tmp_path / "helpers.py")]
    assert failed[0]["resource"]["id"].startswith("flink.job:")
    assert "helpers.py" in err and "BEAM.ANALYSIS.FAILED" in err
    assert any(f["resource"]["location"]["path"].endswith("job.py") for f in doc["findings"])


def test_inventory_names_static_targets_only():
    inventory = inventory_source(
        'import apache_beam as beam\n'
        'p | beam.io.ReadFromBigQuery(query="SELECT 1 FROM t") | beam.io.WriteToText(prefix)\n'
        'p | beam.io.ReadFromKafka(topics=["a", "b"])\n'
    )
    assert [(i["type"], i["target"]) for i in inventory["io"]] == [
        ("kafka.topic", "a"),
        ("kafka.topic", "b"),
    ]

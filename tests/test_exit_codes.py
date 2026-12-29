"""The CI exit-code contract: 0 pass, 1 policy violation, 2 no verdict.

See "CI Exit Codes & Failure Modes" in the README. A pipeline that is missing or
cannot be read has to be 2; it must never look like a pass.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from pybeamguard import cli, core
from pybeamguard.cli import main

pytestmark = pytest.mark.skipif(core is None, reason="native bindings not built")

EXAMPLE = str(Path(__file__).resolve().parent.parent / "examples" / "pipeline_simple.py")
BEAM = "import apache_beam as beam\nwith beam.Pipeline() as p:\n    p | beam.Create([1]) | beam.io.WriteToText('o')\n"
MODES = [[], ["--fail-on", "critical"], ["--paif", "--fail-on", "never"], ["--paif"]]


def _write(path: Path, text: str) -> str:
    path.write_text(text)
    return str(path)


def test_pass_and_violation():
    for extra in ([], ["--paif"]):
        assert main(["analyze", EXAMPLE, "--fail-on", "critical", *extra]) == 0
        assert main(["analyze", EXAMPLE, "--fail-on", "info", *extra]) == 1


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    "text", ["", "x = 1\n", BEAM + "def broken(:\n"], ids=["empty", "no beam", "syntax error"]
)
def test_a_file_that_cannot_be_analyzed_is_2(tmp_path, mode, text):
    assert main(["analyze", _write(tmp_path / "p.py", text), *mode]) == 2


@pytest.mark.parametrize("mode", MODES)
def test_one_unparseable_pipeline_in_a_directory_is_2(tmp_path, capsys, mode):
    _write(tmp_path / "good.py", BEAM)
    _write(tmp_path / "bad.py", BEAM + "def broken(:\n")
    assert main(["analyze", str(tmp_path), *mode]) == 2
    captured = capsys.readouterr()
    assert "bad.py" in captured.err and "not valid Python" in captured.err
    assert captured.out  # the good file's report is still printed


@pytest.mark.parametrize("mode", MODES)
def test_helper_modules_in_a_directory_are_skipped_aloud(tmp_path, capsys, mode):
    _write(tmp_path / "good.py", BEAM)
    _write(tmp_path / "helpers.py", "def helper():\n    return 1\n")
    assert main(["analyze", str(tmp_path), *mode]) == 0
    assert "helpers.py" in capsys.readouterr().err


@pytest.mark.parametrize("mode", MODES)
def test_a_directory_without_pipelines_is_2(tmp_path, mode):
    assert main(["analyze", str(tmp_path), *mode]) == 2
    _write(tmp_path / "helpers.py", "x = 1\n")
    assert main(["analyze", str(tmp_path), *mode]) == 2


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    "flag,text",
    [
        ("--data-profile", None),
        ("--data-profile", "{oops"),
        ("--data-profile", '{"key_cardinalty": 5}'),
        ("--rules", None),
        ("--rules", "hotkey: ["),
        ("--rules", "hotkye:\n  low_cardinality_threshold: 5\n"),
    ],
)
def test_optional_input_that_is_missing_or_wrong_is_2(tmp_path, mode, flag, text):
    path = tmp_path / "extra"
    if text is not None:
        path.write_text(text)
    assert main(["analyze", EXAMPLE, flag, str(path), *mode]) == 2


def test_incomplete_beats_violation(tmp_path):
    _write(tmp_path / "good.py", Path(EXAMPLE).read_text())
    _write(tmp_path / "bad.py", BEAM + "def broken(:\n")
    assert main(["analyze", str(tmp_path), "--fail-on", "info"]) == 2


def test_syntax_error_is_in_the_paif_document(tmp_path):
    out = tmp_path / "out.json"
    path = _write(tmp_path / "p.py", BEAM + "def broken(:\n")
    assert main(["analyze", path, "--paif", "--output", str(out)]) == 2
    rules = [f["rule_id"] for f in json.loads(out.read_text())["findings"]]
    assert "BEAM.ANALYSIS.FAILED" in rules


def test_non_utf8_source_is_2(tmp_path):
    path = tmp_path / "p.py"
    path.write_bytes(BEAM.encode("utf-16"))
    assert main(["analyze", str(path)]) == 2


def test_no_command_is_2():
    assert main([]) == 2


class _Panic(BaseException):
    """Like pyo3's PanicException, which is not an Exception."""


@pytest.mark.parametrize(
    "error,expected", [(RuntimeError("x"), 2), (_Panic("x"), 2), (KeyboardInterrupt(), 130)]
)
def test_crash_is_2_and_interrupt_is_130(monkeypatch, error, expected):
    def boom(args):
        raise error

    monkeypatch.setattr(cli, "_cmd_analyze", boom)
    assert main(["analyze", EXAMPLE]) == expected


@pytest.mark.skipif(os.name == "nt", reason="POSIX pipes")
def test_closed_pipe_is_not_a_pass():
    read_end, write_end = os.pipe()
    os.close(read_end)
    try:
        done = subprocess.run(
            [sys.executable, "-m", "pybeamguard.cli", "analyze", EXAMPLE],
            stdout=write_end,
            stderr=subprocess.PIPE,
            timeout=60,
        )
    finally:
        os.close(write_end)
    assert done.returncode == 2, done.stderr

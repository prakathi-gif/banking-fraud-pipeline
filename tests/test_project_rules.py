"""Checks on the code itself. These need no Spark."""
import ast
from pathlib import Path

import pytest

NOTEBOOKS = Path(__file__).parent.parent / "notebooks"


def code_only(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    return "\n".join(l for l in lines if not l.lstrip().startswith("#"))


@pytest.mark.parametrize("name", ["07_gold.py", "11_streaming_alerts.py"])
def test_alert_code_never_uses_the_answers(name):
    code = code_only(NOTEBOOKS / name)
    assert "is_fraud" not in code
    assert "fraud_labels" not in code


@pytest.mark.parametrize("path", sorted(NOTEBOOKS.glob("*.py")), ids=lambda p: p.name)
def test_notebook_is_valid_python(path):
    ast.parse(path.read_text(encoding="utf-8"))

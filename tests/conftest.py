"""Loads functions straight from the notebooks, so the tests check the code that really runs."""
import ast
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

NOTEBOOKS = Path(__file__).parent.parent / "notebooks"


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder.master("local[2]")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false").getOrCreate())
    # Databricks has a built-in secret() function. Here a fake one returns a test salt.
    session.sql("CREATE TEMPORARY FUNCTION secret(scope STRING, name STRING) RETURNS STRING RETURN 'test-salt'")
    yield session
    session.stop()


def load_functions(notebook, names, **extra):
    """Return the named functions from a notebook without running the rest of it."""
    tree = ast.parse((NOTEBOOKS / notebook).read_text(encoding="utf-8"))
    keep = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    assert len(keep) == len(names), f"Missing functions in {notebook}"
    scope = {"F": F, "Window": Window, **extra}
    exec(compile(ast.Module(body=keep, type_ignores=[]), notebook, "exec"), scope)
    return scope

"""Snowflake cannot run here, so check that every statement parses and has no placeholder left."""
from pathlib import Path

import pytest

sqlglot = pytest.importorskip("sqlglot")
HERE = Path(__file__).resolve().parent.parent / "snowflake"


@pytest.mark.parametrize("file", sorted(HERE.glob("*.sql")), ids=lambda f: f.name)
def test_statements_parse(file):
    sql = file.read_text()
    for key, value in {"account_id": "123456789012", "bucket": "b", "day": "2026-12-01", "user": "ME"}.items():
        sql = sql.replace("{" + key + "}", value)
    assert "{" not in sql
    assert len(sqlglot.parse(sql, dialect="snowflake")) >= 1

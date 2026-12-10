"""The committed schema.graphql is the published contract: it must match the code."""

from __future__ import annotations

from pathlib import Path

from app.graphql.schema import build_schema
from tests.conftest import SettingsFactory

SCHEMA_FILE = Path(__file__).resolve().parents[2] / "schema.graphql"


def test_committed_schema_matches_the_code(make_settings: SettingsFactory) -> None:
    current = build_schema(make_settings()).as_str() + "\n"
    assert SCHEMA_FILE.read_text() == current, (
        "schema.graphql is out of date: regenerate it with `make schema`"
    )


def test_schema_has_no_mutations_and_no_user_arguments(make_settings: SettingsFactory) -> None:
    schema = build_schema(make_settings())
    assert schema.as_str().count("type Mutation") == 0
    assert "user" not in schema.as_str().lower().split("type query", 1)[1].split("}")[0]

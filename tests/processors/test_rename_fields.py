import pytest
import os
from dataflows import Flow, set_type
from decimal import Decimal

from bcodmo_frictionless.bcodmo_pipeline_processors import *


TEST_DEV = os.environ.get("TEST_DEV", False) == "true"

data = [
    {"col1": "hello", "col2": "world"},
]


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_rename_fields():
    flows = [
        data,
        rename_fields({"fields": [{"old_field": "col1", "new_field": "test1",}]}),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    f = datapackage.resources[0].schema.fields
    assert f[0].name == "test1"
    assert f[1].name == "col2"


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_rename_fields_nonexistent_field():
    flows = [
        data,
        rename_fields({"fields": [{"old_field": "nonexistent", "new_field": "test1"}]}),
    ]
    with pytest.raises(Exception, match="not found"):
        Flow(*flows).results()


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_rename_fields_identity_is_noop():
    flows = [
        data,
        rename_fields(
            {
                "fields": [
                    {"old_field": "col1", "new_field": "col1"},
                    {"old_field": "col2", "new_field": "test2"},
                ]
            }
        ),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    assert [f.name for f in datapackage.resources[0].schema.fields] == ["col1", "test2"]
    assert rows[0] == [{"col1": "hello", "test2": "world"}]

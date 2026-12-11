import pytest
import os
from dataflows import Flow
from decimal import Decimal
import dateutil.parser

from bcodmo_frictionless.bcodmo_pipeline_processors import *


TEST_DEV = os.environ.get("TEST_DEV", False) == "true"

data = [
    {"col1": "abc", "col2": "2012-05-23T16:24:09Z"},
    {"col1": "heresabc", "col2": "2012-05-24T16:24:09Z"},
    {"col1": "nothere", "col2": "2012-05-25T16:24:09Z"},
]


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_boolean_add_computed_field():
    flows = [
        data,
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "new_col1",
                        "type": "string",
                        "functions": [
                            {"boolean": "{col1} == 'heresabc'", "value": "{col1}"}
                        ],
                    }
                ]
            }
        ),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    assert rows[0][0]["new_col1"] == None
    assert rows[0][1]["new_col1"] == "heresabc"
    assert rows[0][2]["new_col1"] == None


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_boolean_add_computed_field_datetime():
    flows = [
        data,
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "new_col2",
                        "type": "datetime",
                        "functions": [
                            {"boolean": "{col1} == 'heresabc'", "value": "{col2}"}
                        ],
                    }
                ]
            }
        ),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    assert rows[0][0]["new_col2"] == None
    assert rows[0][1]["new_col2"] == dateutil.parser.parse("2012-05-24T16:24:09Z")
    assert rows[0][2]["new_col2"] == None


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_boolean_add_computed_field_always_run():
    flows = [
        data,
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "new_col1",
                        "type": "string",
                        "functions": [{"always_run": True, "value": "{col1}"}],
                    }
                ]
            }
        ),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    assert rows[0][0]["new_col1"] == "abc"
    assert rows[0][1]["new_col1"] == "heresabc"
    assert rows[0][2]["new_col1"] == "nothere"


@pytest.mark.parametrize(
    "value", ["ROW_NUMBER * 2", "{col1} + ROW_NUMBER", "LINE_NUMBER"]
)
def test_boolean_add_computed_field_row_number_in_math(value):
    # ROW_NUMBER is only a boolean term; "{x} + ROW_NUMBER" used to parse as
    # just {x} and silently drop the row number.
    flows = [
        [{"col1": 1}],
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "n",
                        "type": "number",
                        "functions": [
                            {"always_run": True, "value": value, "math_operation": True}
                        ],
                    }
                ]
            }
        ),
    ]
    with pytest.raises(Exception, match="only supported in boolean statements"):
        Flow(*flows).results()


def test_boolean_add_computed_field_row_number_in_boolean_still_works():
    flows = [
        [{"col1": 1}, {"col1": 2}],
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "n",
                        "type": "number",
                        "functions": [
                            {
                                "boolean": "ROW_NUMBER > 1",
                                "value": "{col1} * 10",
                                "math_operation": True,
                            }
                        ],
                    }
                ]
            }
        ),
    ]
    rows, _, _ = Flow(*flows).results()
    assert [r["n"] for r in rows[0]] == [None, Decimal(20)]


def test_math_row_number_inside_braces_or_quotes_is_a_field():
    from bcodmo_frictionless.bcodmo_pipeline_processors.boolean_processor_helper import (
        get_expression,
        math_expr,
    )

    # A field literally named ROW_NUMBER is a field reference, not the term.
    assert get_expression("{ROW_NUMBER} + 1", math_expr) is not None

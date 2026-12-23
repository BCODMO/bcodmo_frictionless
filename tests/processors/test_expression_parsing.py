"""
Boolean statements and math expressions are parsed strictly: the whole string
must be one expression. Trailing text used to be dropped silently, so e.g.
"{a} == 1 & {b} == 2" (a single & is not an operator) evaluated as just
"{a} == 1".
"""

import pytest
from dataflows import Flow
from decimal import Decimal

from bcodmo_frictionless.bcodmo_pipeline_processors import *
from bcodmo_frictionless.bcodmo_pipeline_processors.boolean_processor_helper import (
    ExpressionParseError,
    boolean_expr,
    get_expression,
    math_expr,
)


def _error(function, expr_parser=boolean_expr, **kwargs):
    with pytest.raises(ExpressionParseError) as info:
        get_expression(function, expr_parser, **kwargs)
    return info.value


# Trailing text after a complete expression -------------------------------


@pytest.mark.parametrize(
    "function, loc",
    [
        ("{a} == 1 & {b} == 2", 9),  # single & is not an operator
        ("{a} == 1  {b} < 3", 10),  # missing AND/OR
        ("{a} == {b} == {c}", 11),  # chained comparison
        ("{a} == 1 AND", 9),  # dangling operator
        ("{a} == 'x' OR {b| == 'y'", 11),  # mistyped brace
        ("{a} == 'L'Isle'", 10),  # unescaped quote inside a string
        ("{a} > 0 || {a} = 0", 8),  # = is not a comparison operator
        ("{d} <= 2000-12-31T23:59Z", 17),  # date terms have no time part
    ],
)
def test_boolean_trailing_text_errors(function, loc):
    error = _error(function)
    assert error.trailing
    assert error.loc == loc
    assert error.param == "boolean_statement"
    assert error.expression == function
    message = str(error)
    assert "Could not parse boolean_statement (boolean statement)" in message
    assert "unexpected text after a complete expression" in message
    # The expression is shown with a caret under where parsing stopped.
    lines = message.splitlines()
    shown = lines.index("    " + function)
    assert lines[shown + 1] == "    " + " " * loc + "^"


@pytest.mark.parametrize(
    "function, loc",
    [
        ("{a} + 2 foo", 8),
        ("{a} + 2 {b}", 8),
        ("{a} +", 4),
        ("({a} + 1) 2", 10),
    ],
)
def test_math_trailing_text_errors(function, loc):
    error = _error(function, math_expr)
    assert error.trailing
    assert error.loc == loc
    assert error.param == "value"
    assert "Could not parse value (math expression)" in str(error)
    assert "    " + " " * loc + "^" in str(error).splitlines()


def test_trailing_error_says_what_was_complete():
    message = str(_error("{a} == 1 & {b} == 2"))
    assert "'{a} == 1' is a complete expression but '& {b} == 2'" in message


def test_malformed_expression_points_at_failure():
    error = _error("bacterial column != NULL")
    assert not error.trailing
    assert error.loc == 0
    assert (
        "Could not parse boolean_statement (boolean statement) at character 1"
        in str(error)
    )
    assert "surrounded by ' '" in str(error)


def test_param_name_is_used():
    error = _error("{a} == 1 & {b}", param="fields[0].functions[2].boolean")
    assert str(error).startswith("Could not parse fields[0].functions[2].boolean ")


def test_row_number_math_check_still_wins():
    with pytest.raises(Exception, match="ROW_NUMBER is not supported in math"):
        get_expression("{x} + ROW_NUMBER", math_expr)


# Valid forms still parse --------------------------------------------------


@pytest.mark.parametrize(
    "function",
    [
        "{a} == 1",
        "{a} == 1   ",  # trailing whitespace is fine
        "  {a} == 1",
        "{lat} > 50 && {depth} != NULL",
        "{species} == 's. pecies' OR {species} == NULL",
        "{value} == re'^[A-Z]+'",
        "LINE_NUMBER > 10",
        "ROW_NUMBER > 770 AND ROW_NUMBER < 807",
        "({a} == 1 OR {b} == 2) AND {c} == 3",
        "{Date} >= 2020-11-03",
        "{d} == 2020/01/15",
        "{a} == None or {a} == NONE or {a} == null",
        # Real saved pipelines (laminar history audit)
        "{Start_Time (Time inoculated)}==NULL AND {Experiment}=='exp_4'",
        "{Date_Time_Dead} != re'.*(AM|PM)'",
        "LINE_NUMBER != 70259 AND LINE_NUMBER !=138180",
        "{Cruise_2}=='423'||{Cruise_2}=='424'||{Cruise_2}=='425'",
        "{Retreival_Date _(yyyymmdd)}=='20220717'",
        "{Start_Date_UTC} < 2018-10-27",
    ],
)
def test_valid_boolean_statements(function):
    assert get_expression(function) is not None


@pytest.mark.parametrize(
    "function",
    [
        "{a} + {b} * 2",
        "({a} + 1) * 2",
        "{a} ^ 2",
        "-1 * {a}",
        # Real saved pipelines (laminar history audit)
        "0 - {site_lon}",
        "{LONGITUDE}-360",
        "{lat_value}*-1",
        "{z_m} - {Depth_incub}",
        "{Skeletonema_spp}/1000",
        "{ROW_NUMBER} + 1",
    ],
)
def test_valid_math_expressions(function):
    assert get_expression(function, math_expr) is not None


# Through the processors ---------------------------------------------------

data = [{"a": 1, "b": 2}, {"a": 1, "b": 3}, {"a": 2, "b": 2}]


def _flow_error(*steps):
    with pytest.raises(Exception) as info:
        Flow(data, *steps).results()
    return str(info.value)


def test_boolean_filter_rows_rejects_trailing_text():
    message = _flow_error(
        boolean_filter_rows({"boolean_statement": "{a} == 1 & {b} == 2"})
    )
    assert "Could not parse boolean_statement" in message
    assert "unexpected text after a complete expression" in message


def test_boolean_filter_rows_valid_still_filters():
    rows, _, _ = Flow(
        data, boolean_filter_rows({"boolean_statement": "{a} == 1 && {b} == 2"})
    ).results()
    assert rows[0] == [{"a": 1, "b": 2}]


def test_find_replace_rejects_trailing_text():
    message = _flow_error(
        find_replace(
            {
                "fields": [{"name": "a", "patterns": [{"find": "1", "replace": "x"}]}],
                "boolean_statement": "{a} == 1 {b} == 2",
            }
        )
    )
    assert "Could not parse boolean_statement" in message


def test_computed_field_names_function_boolean():
    message = _flow_error(
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "c",
                        "type": "string",
                        "functions": [
                            {"boolean": "{a} == 1", "value": "x"},
                            {"boolean": "{a} == 2 & {b} == 2", "value": "y"},
                        ],
                    }
                ]
            }
        )
    )
    assert (
        "Could not parse fields[0].functions[1].boolean (boolean statement)" in message
    )


def test_computed_field_names_function_math_value():
    message = _flow_error(
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "c",
                        "type": "number",
                        "functions": [
                            {"always_run": True, "value": "{a}", "math_operation": True}
                        ],
                    },
                    {
                        "target": "d",
                        "type": "number",
                        "functions": [
                            {
                                "always_run": True,
                                "value": "{a} + 2 foo",
                                "math_operation": True,
                            }
                        ],
                    },
                ]
            }
        )
    )
    assert "Could not parse fields[1].functions[0].value (math expression)" in message


def test_computed_field_valid_math_still_works():
    rows, _, _ = Flow(
        data,
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "c",
                        "type": "number",
                        "functions": [
                            {
                                "always_run": True,
                                "value": "({a} + {b}) * 2",
                                "math_operation": True,
                            }
                        ],
                    }
                ]
            }
        ),
    ).results()
    assert [r["c"] for r in rows[0]] == [Decimal(6), Decimal(8), Decimal(8)]

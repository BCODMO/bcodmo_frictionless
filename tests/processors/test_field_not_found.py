"""
The shared field-not-found error (helper.field_not_found_message) and every
processor that looks a field up by name: the message names the missing field,
the resource, the nearest match and the available fields, and shows names with
invisible characters repr-escaped.
"""

import pytest
from dataflows import Flow

from bcodmo_frictionless.bcodmo_pipeline_processors import *
from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    check_fields_exist,
    field_not_found_message,
    format_field_name,
    nearest_field_name,
)


data = [
    {"Depth\xa0m": 1.5, "station": "A", "temp": 10},
    {"Depth\xa0m": 2.5, "station": "B", "temp": 11},
]


def _error(flows):
    with pytest.raises(Exception) as info:
        Flow(*flows).results()
    return str(info.value)


class TestHelper:
    def test_format_plain_name_in_double_quotes(self):
        assert format_field_name("depth") == '"depth"'

    def test_format_escapes_nbsp_and_trailing_space(self):
        assert format_field_name("Depth\xa0m") == "'Depth\\xa0m'"
        assert format_field_name("depth ") == "'depth '"
        assert format_field_name("a\tb") == "'a\\tb'"

    def test_nearest_prefers_whitespace_only_difference(self):
        assert nearest_field_name("Depth m", ["Depth\xa0m", "Depth_m2"]) == "Depth\xa0m"
        assert nearest_field_name("depth", ["Depth ", "dept"]) == "Depth "

    def test_nearest_difflib_and_none(self):
        assert nearest_field_name("tmep", ["temp", "station"]) == "temp"
        assert nearest_field_name("zzz", ["temp", "station"]) is None
        assert nearest_field_name("x", []) is None

    def test_message_contents(self):
        msg = field_not_found_message("Depth m", ["Depth\xa0m", "temp"], "res_1")
        assert msg.startswith('Field "Depth m" not found in resource "res_1".')
        assert "Did you mean 'Depth\\xa0m'?" in msg
        assert "differ only in case, whitespace or invisible characters" in msg
        assert "Available fields: ['Depth\\xa0m', 'temp']" in msg

    def test_message_without_resource_or_match(self):
        msg = field_not_found_message("zzz", ["temp"])
        assert msg == "Field \"zzz\" not found. Available fields: ['temp']"

    def test_message_label(self):
        msg = field_not_found_message("x", ["y"], "r", label="Sort key field")
        assert msg.startswith('Sort key field "x" not found in resource "r".')

    def test_check_fields_exist_keeps_exception_type(self):
        check_fields_exist(["a"], ["a", "b"])
        with pytest.raises(KeyError):
            check_fields_exist(["a", "c"], ["a", "b"], exc=KeyError)


def test_rename_fields_nbsp_mismatch():
    msg = _error(
        [data, rename_fields({"fields": [{"old_field": "Depth m", "new_field": "depth"}]})]
    )
    assert 'Field "Depth m" not found in resource "res_1"' in msg
    assert "Did you mean 'Depth\\xa0m'?" in msg


def test_update_fields_not_found():
    msg = _error(
        [
            data,
            update_fields(
                {"fields": {"tmp": {"description": "x"}}, "resources": ["res_1"]}
            ),
        ]
    )
    assert 'Field "tmp" not found in resource "res_1"' in msg
    assert 'Did you mean "temp"?' in msg
    assert "Available fields: ['Depth\\xa0m', 'station', 'temp']" in msg


def test_reorder_fields_not_found():
    msg = _error([data, reorder_fields({"fields": ["temp", "statoin", "Depth\xa0m"]})])
    assert 'Field "statoin" not found in resource "res_1"' in msg
    assert 'Did you mean "station"?' in msg


def test_set_types_literal_not_found():
    msg = _error([data, set_types({"types": {"tempp": {"type": "number"}}})])
    assert 'Field "tempp" not found in resource "res_1"' in msg
    assert 'Did you mean "temp"?' in msg


def test_set_types_regex_not_found_keeps_pattern_wording():
    msg = _error(
        [data, set_types({"regex": True, "types": {"^x.*": {"type": "number"}}})]
    )
    assert "did not match any fields" in msg


def test_sort_key_not_found():
    msg = _error([data, sort({"sort-by": "{tmp}", "resources": ["res_1"]})])
    assert 'Sort key field "tmp" not found in resource "res_1"' in msg
    assert 'Did you mean "temp"?' in msg


def test_sort_key_list_not_found():
    msg = _error([data, sort({"sort-by": ["station", "Depth m"]})])
    assert "Sort key field \"Depth m\" not found" in msg
    assert "Did you mean 'Depth\\xa0m'?" in msg


def test_sort_valid_keys_still_sort():
    rows, _, _ = Flow(
        data, sort({"sort-by": "{station}", "reverse": True})
    ).results()
    assert [r["station"] for r in rows[0]] == ["B", "A"]


source = [{"sk": 1, "val": "a"}, {"sk": 2, "val": "b"}]
target = [{"tk": 1}, {"tk": 2}]


def _join(source_key, target_key, fields):
    return join(
        {
            "source": {"name": "res_1", "key": source_key, "delete": True},
            "target": {"name": "res_2", "key": target_key},
            "fields": fields,
            "mode": "half-outer",
        }
    )


def test_join_source_key_not_found():
    msg = _error([source, target, _join(["skk"], ["tk"], {"val": {"name": "val"}})])
    assert 'Join source key field "skk" not found in resource "res_1"' in msg
    assert 'Did you mean "sk"?' in msg


def test_join_target_key_not_found():
    msg = _error([source, target, _join("{sk}", "{tkk}", {"val": {"name": "val"}})])
    assert 'Join target key field "tkk" not found in resource "res_2"' in msg


def test_join_field_not_found():
    msg = _error([source, target, _join(["sk"], ["tk"], {"v": {"name": "vall"}})])
    assert 'Join field "vall" not found in resource "res_1"' in msg
    assert 'Did you mean "val"?' in msg


def test_join_row_number_key_is_not_a_field():
    rows, _, _ = Flow(
        source, target, _join("{#}", "{#}", {"val": {"name": "val"}})
    ).results()
    assert [r["val"] for r in rows[0]] == ["a", "b"]


def test_concatenate_source_field_nearest_match():
    msg = _error(
        [
            data,
            concatenate(
                {
                    "sources": ["res_1"],
                    "target": {"name": "out"},
                    "fields": {"depth": ["Depth m"]},
                }
            ),
        ]
    )
    assert "explicitly listed but do not exist" in msg
    assert "\"Depth m\" (did you mean 'Depth\\xa0m'?)" in msg


def test_boolean_filter_rows_field_not_found_before_rows():
    msg = _error([data, boolean_filter_rows({"boolean_statement": "{tmp} > 10"})])
    assert 'Field "tmp" not found in resource "res_1"' in msg
    assert 'Did you mean "temp"?' in msg
    # Checked against the schema, not on a row.
    assert "at row" not in msg


def test_boolean_filter_rows_quoted_braces_are_not_fields():
    rows, _, _ = Flow(
        data, boolean_filter_rows({"boolean_statement": "{station} != '{x}'"})
    ).results()
    assert len(rows[0]) == 2


def test_boolean_add_computed_field_boolean_ref_not_found():
    msg = _error(
        [
            data,
            boolean_add_computed_field(
                {
                    "fields": [
                        {
                            "target": "flag",
                            "functions": [{"boolean": "{statoin} == 'A'", "value": "x"}],
                        }
                    ]
                }
            ),
        ]
    )
    assert 'Field "statoin" not found in resource "res_1"' in msg
    assert 'Did you mean "station"?' in msg


def test_boolean_add_computed_field_math_ref_not_found():
    msg = _error(
        [
            data,
            boolean_add_computed_field(
                {
                    "fields": [
                        {
                            "target": "t2",
                            "type": "number",
                            "functions": [
                                {
                                    "always_run": True,
                                    "value": "{tmp} * 2",
                                    "math_operation": True,
                                }
                            ],
                        }
                    ]
                }
            ),
        ]
    )
    assert 'Field "tmp" not found in resource "res_1"' in msg


def test_boolean_add_computed_field_may_reference_its_own_targets():
    rows, _, _ = Flow(
        data,
        boolean_add_computed_field(
            {
                "fields": [
                    {
                        "target": "flag",
                        "functions": [{"boolean": "{station} == 'A'", "value": "yes"}],
                    },
                    {
                        "target": "flag2",
                        "functions": [{"boolean": "{flag} == 'yes'", "value": "y2"}],
                    },
                ]
            }
        ),
    ).results()
    assert [r["flag2"] for r in rows[0]] == ["y2", None]


def test_boolean_add_computed_field_value_template_not_found():
    with pytest.raises(Exception) as info:
        Flow(
            data,
            boolean_add_computed_field(
                {
                    "fields": [
                        {
                            "target": "label",
                            "functions": [{"always_run": True, "value": "{statoin}-x"}],
                        }
                    ]
                }
            ),
        ).results()
    msg = str(info.value)
    assert 'Field "statoin" not found' in msg
    assert 'Did you mean "station"?' in msg


def test_boolean_statement_row_level_lookup_message():
    # Processors with a boolean_statement look the field up per row; the row
    # keys are the available fields there.
    msg = _error(
        [
            data,
            round_fields(
                {
                    "fields": [{"name": "Depth\xa0m", "digits": 0}],
                    "boolean_statement": "{tmp} > 1",
                }
            ),
        ]
    )
    assert 'Field "tmp" not found.' in msg
    assert 'Did you mean "temp"?' in msg
    assert "at row 1" in msg


def test_keyerror_sites_keep_type_and_print_cleanly():
    with pytest.raises(Exception) as info:
        Flow(data, sort({"sort-by": ["Depth m"]})).results()
    cause = info.value.__cause__ or info.value.__context__
    assert isinstance(cause, KeyError)
    # No repr-of-repr: the escaped name appears once-escaped.
    assert str(cause).startswith('Sort key field "Depth m" not found')
    assert "'Depth\\xa0m'" in str(cause)

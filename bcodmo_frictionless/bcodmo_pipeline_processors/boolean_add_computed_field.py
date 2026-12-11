import sys
import functools
import collections
import logging
import time
import dateutil.parser
import datetime

from dataflows import Flow
from dataflows.helpers.resource_matcher import ResourceMatcher


from bcodmo_frictionless.bcodmo_pipeline_processors.boolean_processor_helper import (
    NULL_VALUES,
    compile_boolean,
    compile_math,
    expression_field_refs,
    get_expression,
    math_expr,
)
from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    FieldKeyError,
    check_fields_exist,
    field_not_found_message,
    get_missing_values,
)


def _compile_field_plan(field, field_index=0):
    """
    Compile a field's functions once, up front, into a list of
    ``(predicate, apply_value)`` pairs.

    - ``predicate`` is either the literal ``True`` (an ``always_run`` function)
      or a callable ``(row_counter, new_row, missing_values) -> truthy``.
    - ``apply_value`` is a callable ``(row_counter, row, new_row, missing_values)
      -> new column value`` that resolves the function's ``value`` (a math
      expression or a str.format template) and applies the field's temporal type.

    The plan is returned in reverse function order so the row loop can stop at
    the first matching function. Because the original processor evaluated every
    function and let the last matching one win ("last match wins"), taking the
    first match while iterating in reverse produces the identical result while
    skipping the remaining branches.
    """
    field_type = field.get("type", None)

    def make_apply(function, param):
        value_string = function.get("value", "")
        if function.get("math_operation", False):
            value_expression = get_expression(
                value_string, math_expr, param=f"{param}.value"
            )
            math_fn = compile_math(value_expression)

            def apply_value(row_counter, row, new_row, missing_values):
                new_col = math_fn(row_counter, new_row, missing_values)
                return _apply_field_type(new_col, field_type)

            return apply_value

        def apply_value(row_counter, row, new_row, missing_values):
            try:
                new_val = value_string.format(**row)
            except KeyError as e:
                raise FieldKeyError(
                    field_not_found_message(e.args[0], list(row.keys()))
                ) from e
            if new_val in NULL_VALUES:
                new_val = None
            return _apply_field_type(new_val, field_type)

        return apply_value

    plan = []
    for function_index, function in enumerate(field.get("functions", [])):
        param = _function_param(field_index, function_index)
        if function.get("always_run", False):
            predicate = True
        else:
            boolean_string = function.get("boolean", "")
            if not boolean_string:
                raise Exception(
                    f"Missing boolean string for function in boolean_add_computed_fields"
                )
            predicate = compile_boolean(
                get_expression(boolean_string, param=f"{param}.boolean")
            )
        plan.append((predicate, make_apply(function, param)))

    # Reversed so the row loop can break on the first (i.e. last-defined) match.
    plan.reverse()
    return plan


def _function_param(field_index, function_index):
    """How a function's parameters are named in expression parse errors."""
    return f"fields[{field_index}].functions[{function_index}]"


def _field_refs(fields):
    refs = []
    for field_index, field in enumerate(fields):
        for function_index, function in enumerate(field.get("functions", [])):
            param = _function_param(field_index, function_index)
            expressions = []
            if not function.get("always_run", False):
                expressions.append(
                    get_expression(
                        function.get("boolean", ""), param=f"{param}.boolean"
                    )
                )
            if function.get("math_operation", False):
                expressions.append(
                    get_expression(
                        function.get("value", ""), math_expr, param=f"{param}.value"
                    )
                )
            for expression in expressions:
                for ref in expression_field_refs(expression):
                    if ref not in refs:
                        refs.append(ref)
    return refs


def _apply_field_type(new_col, field_type):
    if field_type in ["datetime", "date", "time"]:
        new_col = dateutil.parser.parse(new_col)
        if field_type == "date":
            new_col = new_col.date()
        if field_type == "time":
            new_col = new_col.strftime("%H:%M:%S")
    return new_col


def process_resource(rows, fields, missing_values):
    # Compile every field's functions once, before touching any rows.
    field_plans = [
        (field["target"], _compile_field_plan(field, field_index))
        for field_index, field in enumerate(fields)
    ]

    row_counter = 0
    for row in rows:
        row_counter += 1
        try:
            new_row = dict((k, v) for k, v in row.items())
            for target, plan in field_plans:
                for predicate, apply_value in plan:
                    if predicate is True or predicate(
                        row_counter, new_row, missing_values
                    ):
                        new_row[target] = apply_value(
                            row_counter, row, new_row, missing_values
                        )
                        break
                else:
                    # No function matched; only default to None if the target
                    # isn't already present (matching the original behaviour of
                    # leaving an existing value untouched).
                    if target not in new_row:
                        new_row[target] = None

            yield new_row
        except Exception as e:
            raise type(e)(str(e) + f" at row {row_counter}").with_traceback(
                sys.exc_info()[2]
            )


def boolean_add_computed_field(fields, resources=None):
    def func(package):
        matcher = ResourceMatcher(resources, package.pkg)
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                # Get the old fields
                package_fields = resource["schema"]["fields"]

                # Check every {field} the boolean and math expressions reference
                # before reading a row. A function may test a target computed
                # by this step, so the targets count as available too.
                available = [f["name"] for f in package_fields] + [
                    f["target"] for f in fields
                ]
                check_fields_exist(_field_refs(fields), available, resource["name"])

                # Create a list of names and a lookup dict for the new fields
                new_field_names = [f["target"] for f in fields]
                new_fields_dict = {
                    f["target"]: {
                        "name": f["target"],
                        "type": f.get("type", "string"),
                    }
                    for f in fields
                }

                # Iterate through the old fields, updating where necessary to maintain order
                processed_fields = []
                for f in package_fields:
                    if f["name"] in new_field_names:
                        processed_fields.append(new_fields_dict[f["name"]])
                        new_field_names.remove(f["name"])
                    else:
                        processed_fields.append(f)
                # Add new fields that were not added through the update
                for fname in new_field_names:
                    processed_fields.append(new_fields_dict[fname])

                # Add back to the datapackage
                resource["schema"]["fields"] = processed_fields

        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                missing_values = get_missing_values(rows.res)
                yield process_resource(
                    rows,
                    fields,
                    missing_values,
                )
            else:
                yield rows

    return func


def flow(parameters):
    return Flow(
        boolean_add_computed_field(
            parameters.get("fields", []),
            resources=parameters.get("resources"),
        )
    )

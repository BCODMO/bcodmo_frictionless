import sys
import logging
from decimal import Decimal

from dataflows import Flow
from dataflows.helpers.resource_matcher import ResourceMatcher

from bcodmo_frictionless.bcodmo_pipeline_processors.boolean_processor_helper import (
    get_compiled_boolean,
    check_line_compiled,
)
from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    field_not_found_message,
    format_field_name,
    get_missing_values,
)


def _not_a_number_message(field_name, field_type):
    return (
        f"round_fields can only round number fields, but field "
        f"{format_field_name(field_name)} has type {field_type!r}. "
        f'Add a set_types step before round_fields that sets it to "number".'
    )


def remove_trailing_zeros(f):
    d = Decimal(str(f))
    return d.quantize(Decimal(1)) if d == d.to_integral() else d.normalize()


def process_resource(rows, fields, missing_values, boolean_statement=None):
    compiled_expression = get_compiled_boolean(boolean_statement)
    schema = rows.res.descriptor["schema"]
    # Resolve each field name to its schema field once, rather than scanning the
    # full schema field list for every field on every row.
    schema_lookup = {f["name"]: f for f in schema.get("fields", [])}

    row_counter = 0
    for row in rows:
        row_counter += 1

        line_passed = check_line_compiled(
            compiled_expression, row_counter, row, missing_values
        )
        if line_passed:
            try:
                for field in fields:
                    cur_schema_field = schema_lookup.get(field["name"], {})
                    # Check if the type in the datapackage is a number
                    if cur_schema_field.get("type") == "number" or (
                        cur_schema_field.get("type") == "integer"
                        and field["digits"] == 0
                        and field.get("convert_to_integer", False)
                    ):
                        orig_val = row[field["name"]]
                        if orig_val in missing_values or orig_val is None:
                            row[field["name"]] = orig_val
                            continue
                        orig_type = type(orig_val)
                        if orig_type is not Decimal:
                            orig_val = Decimal(str(orig_val))
                        digits = int(field.get("digits"))

                        if field.get("maximum_precision", False):
                            # Find the current precision and ignore this row if it's lower than digits
                            current_precision = orig_val.as_tuple().exponent * -1
                            if current_precision < digits:
                                continue

                        rounded_val = round(orig_val, digits)

                        if not field.get("preserve_trailing_zeros", False):
                            rounded_val = remove_trailing_zeros(rounded_val)

                        if (
                            field.get("convert_to_integer", False)
                            and field["digits"] == 0
                        ):
                            rounded_val = int(rounded_val)

                        row[field["name"]] = rounded_val
                    else:
                        raise Exception(
                            _not_a_number_message(
                                field["name"], cur_schema_field.get("type")
                            )
                        )
                yield row
            except Exception as e:
                raise type(e)(str(e) + f" at row {row_counter}").with_traceback(
                    sys.exc_info()[2]
                )
        else:
            yield row


def round_fields(fields, resources=None, boolean_statement=None):
    def func(package):
        matcher = ResourceMatcher(resources, package.pkg)
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                package_fields = resource["schema"]["fields"]
                package_field_names = {f["name"] for f in package_fields}
                for field in fields:
                    if field["name"] not in package_field_names:
                        raise Exception(
                            field_not_found_message(
                                field["name"],
                                [f["name"] for f in resource["schema"]["fields"]],
                                resource["name"],
                            )
                        )
                package_fields_lookup = {f["name"]: f for f in package_fields}
                for field in fields:
                    if field.get("digits") is None:
                        raise Exception(
                            f'round_fields field {format_field_name(field["name"])} is missing "digits" '
                            f"(the number of decimal places to round to)"
                        )
                    convert_to_integer = field.get("convert_to_integer", False)
                    package_field = package_fields_lookup[field["name"]]
                    field_type = package_field.get("type")
                    # An integer can only be "rounded" to 0 digits as part of
                    # convert_to_integer (a no-op); everything else must be a
                    # number. Checked here, before any row, so the error names
                    # the field and its type instead of failing mid-stream.
                    if field_type != "number" and not (
                        field_type == "integer"
                        and convert_to_integer
                        and field["digits"] == 0
                    ):
                        raise Exception(
                            _not_a_number_message(field["name"], field_type)
                        )
                    if convert_to_integer and field["digits"] == 0:
                        package_field["type"] = "integer"

                resource["schema"]["fields"] = package_fields
        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                missing_values = get_missing_values(rows.res)
                yield process_resource(
                    rows, fields, missing_values, boolean_statement=boolean_statement
                )
            else:
                yield rows

    return func


def flow(parameters):
    return Flow(
        round_fields(
            parameters.get("fields", []),
            resources=parameters.get("resources"),
            boolean_statement=parameters.get("boolean_statement"),
        )
    )

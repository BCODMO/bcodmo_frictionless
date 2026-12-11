import sys
import functools
import collections
import logging
import time

from dataflows import Flow
from dataflows.helpers.resource_matcher import ResourceMatcher


from bcodmo_frictionless.bcodmo_pipeline_processors.boolean_processor_helper import (
    get_compiled_boolean,
    check_line_compiled,
    expression_field_refs,
    get_expression,
)

from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    check_fields_exist,
    get_missing_values,
)


def _boolean_filter_rows(rows, missing_values, boolean_statement):
    compiled_expression = get_compiled_boolean(boolean_statement)
    row_counter = 0
    for row in rows:
        row_counter += 1
        line_passed = check_line_compiled(
            compiled_expression, row_counter, row, missing_values
        )
        if line_passed:
            yield row


def boolean_filter_rows(resources=None, boolean_statement=None):
    def func(package):
        matcher = ResourceMatcher(resources, package.pkg)
        # Check every {field} the statement references before reading a row,
        # so a typo fails with the resource and its fields named.
        refs = expression_field_refs(get_expression(boolean_statement))
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                check_fields_exist(
                    refs,
                    [f["name"] for f in resource.get("schema", {}).get("fields", [])],
                    resource["name"],
                )
        yield package.pkg

        for rows in package:
            if matcher.match(rows.res.name):
                missing_values = get_missing_values(rows.res)
                yield _boolean_filter_rows(rows, missing_values, boolean_statement)

            else:
                yield rows

    return func


def flow(parameters):
    return Flow(
        boolean_filter_rows(
            resources=parameters.get("resources"),
            boolean_statement=parameters.get("boolean_statement"),
        )
    )

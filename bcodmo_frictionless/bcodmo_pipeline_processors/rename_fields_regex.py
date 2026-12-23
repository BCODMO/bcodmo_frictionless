import re
import sys

from dataflows.helpers.resource_matcher import ResourceMatcher
from dataflows import Flow

from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    field_not_found_message,
)


def process_resource(rows, fields, pattern):
    # The old field name -> new field name mapping is constant for the whole
    # resource, so compute the regex substitution once per field instead of
    # re-running re.sub for every field on every row.
    rename_map = {
        field: re.sub(
            str(pattern["find"]),
            str(pattern["replace"]),
            str(field),
        )
        for field in fields
    }

    row_counter = 0
    for row in rows:
        row_counter += 1
        try:
            new_row = dict((k, v) for k, v in row.items())
            for field in fields:
                if field not in new_row:
                    continue
                new_field_name = rename_map[field]
                if new_field_name is not field and new_field_name in new_row:
                    raise Exception(
                        f"New field name {new_field_name} already exists in row {list(new_row.keys())}"
                    )
                new_row[new_field_name] = new_row.pop(field, None)
            yield new_row
        except Exception as e:
            raise type(e)(str(e) + f" at row {row_counter}").with_traceback(
                sys.exc_info()[2]
            )


def rename_fields_regex(fields, pattern, resources=None):
    def func(package):
        if not pattern:
            raise Exception('The "pattern" parameter is required')

        matcher = ResourceMatcher(resources, package.pkg)
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                package_fields = resource["schema"]["fields"]
                package_field_names = {f["name"] for f in package_fields}
                for field in fields:
                    if field not in package_field_names:
                        raise Exception(
                            field_not_found_message(
                                field,
                                [f["name"] for f in resource["schema"]["fields"]],
                                resource["name"],
                            )
                        )
                    new_field_name = re.sub(
                        str(pattern["find"]),
                        str(pattern["replace"]),
                        str(field),
                    )
                    for package_field in package_fields:
                        if package_field["name"] == field:
                            package_field["name"] = new_field_name
                    resource["schema"]["fields"] = package_fields

        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                yield process_resource(
                    rows,
                    fields,
                    pattern,
                )
            else:
                yield rows

    return func


def flow(parameters):
    return Flow(
        rename_fields_regex(
            parameters.get("fields", []),
            parameters.get("pattern"),
            resources=parameters.get("resources"),
        )
    )

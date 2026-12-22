from dataflows import Flow, PackageWrapper, schema_validator
from dataflows.helpers.resource_matcher import ResourceMatcher
import re

from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    field_not_found_message,
)


def set_types(parameters, resources=None, regex=None, types={}):
    def func(package: PackageWrapper):
        matcher = ResourceMatcher(resources, package.pkg)
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                fields = resource["schema"]["fields"]
                field_names = [f["name"] for f in fields]
                for name, options in types.items():
                    if not regex:
                        pattern = re.compile(f"^{re.escape(name)}$")
                    else:
                        pattern = re.compile(f"^{name}$")
                    if not any(pattern.match(f) for f in field_names):
                        if not regex:
                            raise Exception(
                                field_not_found_message(
                                    name, field_names, resource["name"]
                                )
                            )
                        raise Exception(
                            f'Type pattern "{name}" did not match any fields in resource "{resource["name"]}". '
                            f'Available fields: {sorted(field_names)}'
                        )
                    for field in fields:
                        if pattern.match(field["name"]):
                            # An outputFormat parameter is ignored: the UI has
                            # no input for it, so one in a step is left over
                            # (from the LLM builder or an old UI) and goes
                            # stale when format is edited (laminar_web#1293).
                            # To reformat a value, use convert_date.
                            field.update(
                                {
                                    k: v
                                    for k, v in options.items()
                                    if k != "outputFormat"
                                }
                            )
                            # For temporal fields, keep the output format equal
                            # to the input format so the written data matches
                            # the input.
                            if (
                                field.get("type") in ["datetime", "date", "time"]
                                and field.get("format")
                            ):
                                field["outputFormat"] = field["format"]

        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                yield schema_validator(rows.res, rows)
            else:
                yield rows
        yield from package

    return func


def flow(parameters):
    resources = parameters.get("resources", None)
    regex = parameters.get("regex", False)
    types = parameters.get("types", {})
    return Flow(set_types(parameters, resources=resources, regex=regex, types=types))

import functools
from dataflows import Flow, PackageWrapper
from dataflows.helpers.resource_matcher import ResourceMatcher

from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    field_not_found_message,
)


def update_fields(fields, resources=None):
    def func(package: PackageWrapper):
        matcher = ResourceMatcher(resources, package.pkg)
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                for field_name, props in fields.items():
                    fields_metadata = resource.get("schema", {}).get("fields", [])
                    field_metadata = None
                    for field in fields_metadata:
                        if field["name"] == field_name:
                            field_metadata = field
                            break
                    if not field_metadata:
                        raise Exception(
                            field_not_found_message(
                                field_name,
                                [f["name"] for f in fields_metadata],
                                resource["name"],
                            )
                        )
                    field_metadata.update(props)

        yield package.pkg
        yield from package

    return func


def flow(parameters):
    fields = parameters.pop("fields", {})
    resources = parameters.get("resources", None)
    return Flow(update_fields(fields, resources=resources))

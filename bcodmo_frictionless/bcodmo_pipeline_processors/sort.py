import re
import os
import decimal

from kvfile import KVFile
from bitstring import BitArray

from dataflows import Flow
from dataflows.helpers.resource_matcher import ResourceMatcher

from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    BlockingStepProgress,
    check_fields_exist,
)


# Number of entries the sort's in-memory KVFile cache holds before it starts
# spilling to (and re-reading from) the on-disk SQLite/LevelDB store. The kvfile
# default is only 10,240, which is tiny: sort drains *every* row of the resource
# into the KVFile, so any resource with more rows than this falls off a cliff
# into per-row SQLite queries + pickle (de)serialization, pegging a core while
# the pipeline appears stalled. Each cached entry is on the order of ~1KB, so the
# default below trades ~1GB of RAM (only if actually reached) for keeping the
# whole sort buffer in memory. Tune with the KVFILE_CACHE_SIZE env var.
KVFILE_CACHE_SIZE = int(os.environ.get("KVFILE_CACHE_SIZE", 1_000_000))


FIELDS_RE = re.compile(r'(\{[^\}]+\})')
KEY_RE = re.compile(r'[^!:\}]+')


class KeyCalc(object):
    def __init__(self, key_spec):
        self.calculator = self.__calculator(key_spec)

    def __calculator(self, key_spec):
        if callable(key_spec):
            return key_spec
        formatters = None
        if isinstance(key_spec, str):
            formatters = FIELDS_RE.findall(key_spec)
            key_spec = [KEY_RE.findall(fmt[1:])[0] for fmt in formatters]
        if isinstance(key_spec, (list, tuple)):
            def func(row):
                ret = ''
                for i, key in enumerate(key_spec):
                    value = row[key]
                    # numbers
                    # https://www.h-schmidt.net/FloatConverter/IEEE754.html
                    raw = not formatters or formatters[i] == '{' + key + '}'
                    if raw and isinstance(value, (int, float, decimal.Decimal)):
                        bits = BitArray(float=value, length=64)
                        # invert the sign bit
                        bits.invert(0)
                        # invert negative numbers
                        if value < 0:
                            bits.invert(range(1, 64))
                        value = bits.hex
                    if formatters:
                        ret += formatters[i].format(**{key: value})
                    else:
                        ret += str(value)
                return ret
            return func
        assert False, 'key should be either a format string or a row->string callable'

    def __call__(self, row):
        return self.calculator(row)


def _key_field_names(key_spec):
    # The field names a sort-by spec reads: "{a}{b:>10}" or ["a", "b"].
    if isinstance(key_spec, str):
        return [KEY_RE.findall(fmt[1:])[0] for fmt in FIELDS_RE.findall(key_spec)]
    if isinstance(key_spec, (list, tuple)):
        return list(key_spec)
    return []


def _sorter(rows, key_calc, reverse, batch_size, cache_id=None, resource_name=None):
    db = KVFile(size=KVFILE_CACHE_SIZE)

    # Buffering every row into the KVFile is a blocking step; publish the number
    # of rows buffered so far so the frontend can see it building up (and that
    # it's alive vs stalled).
    progress = BlockingStepProgress(cache_id, resource_name, "sort")

    def process(rows):
        for row_num, row in enumerate(rows):
            key = key_calc(row) + '{:08x}'.format(row_num)
            progress.update(row_num + 1)
            yield (key, row)

    try:
        db.insert(process(rows), batch_size=batch_size)
        # Buffering is only half the work: reading the rows back out in key order
        # makes the store do the actual sort, and nothing downstream sees a row
        # until it starts producing them. Finishing here (as this used to) made
        # the badge disappear while the dump's row counter was still frozen -
        # a completely blank gap on exactly the largest sorts. Keep reporting.
        progress.start_draining()
        emitted = 0
        for _, value in db.items(reverse=reverse):
            emitted += 1
            progress.update(emitted)
            yield value
    finally:
        progress.finish()
    db.close()


def sort_rows(key, resources=None, reverse=False, batch_size=1000, cache_id=None):
    key_calc = KeyCalc(key)

    def func(package):
        matcher = ResourceMatcher(resources, package.pkg)
        # Check the sort keys against each matched resource before buffering
        # any row; otherwise a typo surfaces as a bare KeyError mid-sort.
        key_names = _key_field_names(key)
        for resource in package.pkg.descriptor["resources"]:
            if matcher.match(resource["name"]):
                check_fields_exist(
                    key_names,
                    [f["name"] for f in resource.get("schema", {}).get("fields", [])],
                    resource["name"],
                    label="Sort key field",
                    exc=KeyError,
                )
        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                yield _sorter(
                    rows,
                    key_calc,
                    reverse,
                    batch_size,
                    cache_id=cache_id,
                    resource_name=rows.res.name,
                )
            else:
                yield rows

    return func


def load_lazy_json(resources):
    # Source rows loaded from a checkpoint arrive as lazily-parsed json wrappers.
    # Unwrap them to their evaluated dicts as they stream, matching the behaviour
    # of the standard dataflows sort wrapper.
    def func(package):
        matcher = ResourceMatcher(resources, package.pkg)
        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                yield (
                    row.inner if hasattr(row, "inner") else row for row in rows
                )
            else:
                yield rows

    return func


def flow(parameters):
    return Flow(
        load_lazy_json(parameters.get("resources")),
        sort_rows(
            parameters["sort-by"],
            resources=parameters.get("resources"),
            reverse=parameters.get("reverse"),
            cache_id=parameters.get("cache_id"),
        ),
    )
